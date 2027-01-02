# Architecture

## Overview

Nerve is a single-process Python application that serves as a personal AI assistant. All components run within one process using async Python (asyncio).

```
┌──────────────────────────────────────────────────────────┐
│                      nerve (Python)                       │
│                                                           │
│  ┌─────────┐  ┌──────────┐  ┌────────┐  ┌────────┐      │
│  │ Gateway  │  │  Agent   │  │Sources │  │  Cron  │      │
│  │ (FastAPI)│──│  Engine  │  │ Layer  │  │ Service│      │
│  │ WS + HTTP│  │ (Claude) │  │(cursor)│  │        │      │
│  └────┬─────┘  └────┬─────┘  └────┬───┘  └───┬────┘      │
│       │              │             │           │          │
│  ┌────┴──────────────┴─────────────┴───────────┴──┐      │
│  │              SQLite + File Store                │      │
│  │  sessions, tasks, sync state │ markdown memory  │      │
│  └────────────────────────────────────────────────┘      │
│                                                           │
│  Interfaces:  Telegram Bot  │  React Web UI              │
│                                                           │
│  Optional:  CLIProxyAPI (OAuth proxy, no API key needed) │
└──────────────────────────────────────────────────────────┘
```

## Modes

Nerve supports two modes, chosen once — on the Mode step of the browser setup, in `nerve init --terminal`, or by `NERVE_MODE` for an unattended install. The mode is not a config key: it is read back from the workspace templates (`SOUL.md`'s first line, then the other files), and until it is chosen the gateway runs with no templates and the setup page asks for it.

**Personal** — a full-featured assistant for one human. Ships with sync sources (Telegram, Gmail, GitHub), life-oriented memory categories, identity files (`IDENTITY.md`, `USER.md`), and the inbox-processor cron. The agent develops personality over time.

**Worker** — a task-focused autonomous agent. Ships with operational memory categories, a `TASK.md` mission brief, no sync sources, and a self-configuring onboarding flow. Operates in a plan-approve-execute loop.

Mode affects which workspace templates are generated, which cron jobs are enabled, and which memory categories are seeded — but the underlying engine is identical. Both modes run the same agent, tools, and infrastructure.

How to operate each mode well is covered in [Personal Best Practices](personal-best-practices.md) (brain files, memory tiers, approval classes) and [Worker Best Practices](worker-best-practices.md) (`TASK.md` anatomy, plan-approve-execute, the task state machine).

## Deployment

Two deployment options:

**Server (bare metal)** — Nerve runs directly as a Python process. Uses `nerve start` for daemon management, `nerve stop` / `nerve restart` for lifecycle.

**Docker** — `nerve init` generates `Dockerfile`, `docker-compose.yml`, and `docker-entrypoint.sh`, carrying the chosen port and bind address. The code is bind-mounted (editable), and the state directory and workspace are bind-mounted from the host. CLI commands (`nerve start`, `nerve logs`, etc.) automatically proxy to `docker compose` when `deployment: docker` is set in config. A Claude Code credential found on the host (macOS Keychain, env vars, credential files) is forwarded into `config.local.yaml` for the container — `~/.claude` is NOT mounted. A restart asked for from the browser makes the container exit; Compose (`restart: unless-stopped`) brings it back.

## Components

### Gateway (`nerve/gateway/`)
FastAPI application serving:
- REST API for sessions, tasks, memory files, diagnostics
- The setup API (`/api/setup/*`): the first-account claim (local mode, guarded by the setup token) and the setup checklist, whose step status is derived from configuration, workspace files and the database (`nerve/setup_checklist.py`) and whose writes go through the same writer as `nerve init` (`nerve/setup_writer.py`); plus `POST /api/system/restart`, which shares its detached restart helper with `nerve restart` (`nerve/daemon.py`)
- WebSocket endpoint for real-time chat streaming
- Static file serving for the built React web UI — or, when `web/dist` is missing, a plain page at `/` and `/setup` saying how to build it
- `GET /health` with a per-process boot `generation`, so a client can tell the new process from the one shutting down
- JWT authentication

### Agent Engine (`nerve/agent/`)
Claude Agent SDK wrapper providing:
- Agent configuration (model, tools, system prompt)
- Agentic loop execution (tool calls → results → continuation)
- **Interactive tool handler** — `can_use_tool` callback replaces `bypassPermissions`; pauses the agent mid-turn for tools that need user input (`AskUserQuestion`, `ExitPlanMode`; `EnterPlanMode` is allowed without a pause), auto-approves everything else. Answers routed via WebSocket `answer_interaction` messages. See `interactive.py`.
- **File snapshot hooks** — `PreToolUse` hook on `Edit|Write|NotebookEdit` captures original file content to `session_file_snapshots` table before the tool executes. Enables session-scoped unified diffs without git. See `engine.py::_build_snapshot_hooks()`.
- **Diff computation** — `gateway/diff.py` computes structured unified diffs (hunks with line numbers) using `difflib.unified_diff` from stored snapshots vs current file on disk.
- Streaming bridge to broadcast events to all interfaces (bounded buffers, max 10k events)
- **Session lifecycle management** — explicit states (created → active → idle → stopped → archived → error) with transitions logged to `session_events` table
- **Session resume** via SDK `--resume` flag (survives server restarts; `sdk_session_id` stored as a first-class DB column)
- **Session forking** — branch conversations via SDK `fork_session=True`, exposed through REST API and WebSocket
- **Session stop** — scoped: Stop interrupts only the orchestrator's turn (the task that holds the session's run lock) and spares background agents; one agent stops through the runtime's per-task stop; stop-all and force are separate actions. A turn is cancelled only when no agent would die with it, or by force
- **Turn queue** — runs that wait for a session's run lock are listed (`queue_update`) and can be cancelled by their sender; `client_msg_id` makes a resend run once
- **Persistent channel mappings** — channel-to-session mapping stored in `channel_sessions` table (survives restarts)
- **Orphan recovery** — on startup, sessions marked `active` in DB but with no live client are transitioned to `idle` (resumable) or `stopped`
- **Automatic cleanup** — periodic task (every 6h) archives stale sessions (default 30 days) and enforces max session count (default 500)
- **Per-run cron sessions**: each cron run gets a unique session ID (`cron:{job_id}:{run_id}`, the start time and a random suffix) to prevent unbounded message accumulation
- AI-generated session titles via lightweight Haiku API call
- **Written summaries of chats** (`session_summaries.py`, while `ui.experimental` is on): after a turn, one model call without tools turns the old summary and the new events into the new summary. `summary_log.py` renders the stored messages as numbered events, `summary_answer.py` checks the answer in code and repairs it, so the parts of the summary always cover the chat without a gap. An answer that does not pass goes back with the reason at most two times
- Custom MCP tools (tasks, memory recall, conversation history, sync status, skills CRUD, notifications)
- API calls routed through configurable base URL (direct Anthropic API or local CLIProxyAPI proxy)

**Sub-agents and background tasks** (`nerve/agent/agents/`). The runtime
streams a sub-agent's work in the parent's stream, tagged with
`parent_tool_use_id`. The engine routes every such event (and every
sub-agent model call's usage) to the **agent registry** instead of the
current turn, so a sub-agent's work never opens, extends or persists into an
orchestrator turn, and background agents alone never make a session look
running. The registry also takes the spawning tool calls (`Agent`, `Task`,
`Workflow`, `Monitor`, background `Bash`) and the CLI's `task_*` and
`background_tasks_changed` frames, and keeps one record per agent: status,
brief, progress, deduplicated usage and an estimated cost, and a per-agent
transcript with a gap-free `seq`. Records and transcript items are written
behind to `session_agents` / `session_agent_events` (batched in one
transaction per session about once a second; status changes are written at
once) and broadcast through a single pump task
(`agent_update` to the session, `agent_event` only to sockets that follow
that agent), so ingestion never waits on the database or a socket while it
holds the run lock. Every teardown of a session's runtime goes through
`SessionManager.remove_client(reason=)`, which marks its live agents
`interrupted` with the reason; shutdown and boot reconcile what bypasses it.
See [agents.md](agents.md).

### Channels (`nerve/channels/`)
Abstract communication layer with three components:
- **BaseChannel** — abstract interface with capability declarations (`ChannelCapability` flags: `SEND_TEXT`, `STREAMING`, `MARKDOWN`, `INTERACTIVE`, `TYPING_INDICATOR`) and streaming protocol (`send_placeholder`, `edit_message`). Channels declare capabilities; the router checks them before calling optional methods.
- **ChannelRouter** — centralized session resolution, streaming adapter lifecycle, interactive tool routing, and cron output delivery. Replaces per-channel session management.
- **StreamAdapter** — translates `StreamBroadcaster` events into channel-appropriate output (edit-in-place for Telegram, accumulated send for simple channels). Created per inbound message. A turn without text posts nothing. A turn in which no message is written to the agent, such as a Slack thread reply without a mention (`InboundMessage.written_to_agent` is false), gets no placeholder, and the router adds a note about the `no_reply` tool to the model's input of the turn. That tool marks the turn of the run that holds the session's run lock (`AgentEngine.mark_no_reply`): its adapter then posts nothing for the turn, and deletes the placeholder. See [config.md](config.md#turns-that-need-no-reply).

- **Access matching** (`access.py`) — transport-neutral identity aliases and fail-closed allow/deny pattern matching. Channels compose these primitives into their own policy before creating an `InboundMessage`.
- **Archives** (`archives.py`) — bounded one-level ZIP unpacking shared by Telegram and Slack. The download cap is on compressed bytes, so entry count, per-entry and aggregate uncompressed size, and compression ratio are all checked against the archive directory before an entry is read.

Implementations:
- **Telegram** — python-telegram-bot v21+ with partial message streaming (edit-in-place, 1.5s rate limit), inline keyboard buttons for notification questions, `/reply` command for free-text answers; a reply to a question card answers it too. With `telegram.reply_routes_to_origin_session`, a reply routes to the session that produced the replied-to message; the message→session map is the `channel_reply_routes` table (recorded whether or not the flag is on, pruned after 90 days by the maintenance tick), so it survives restarts. Inbound files and media (photos, documents, voice, audio, video, video notes, GIFs, every part of an album) are saved under `<workspace>/.uploads/<session id>/` and recorded in `uploaded_files`, as web uploads are, so deleting the session deletes them; the turn names the path. `telegram.save_attachments: false` turns saving off. When the bot starts it installs, in the background, the local Whisper model recommended for the host (`nerve.transcription`: its own virtual environment under `NERVE_HOME/transcription/`, one child process per file; skipped when none fits or with `transcription.enabled: false`); voice messages and video notes are then transcribed, and one sent alone is answered with its transcript by the channel and the transcript is the turn's message
- **Slack** — slack_sdk Socket Mode (outbound WebSocket, no public URL) with partial streaming via `chat.update`, Block Kit buttons, `/nerve` slash command, and per-thread sessions. `SlackAccessPolicy` (`slack_access.py`) composes user, channel, and DM guardrails; in channels the bot answers only on mention or in a thread it already owns. A reply in the thread under a notification card goes to the session that raised the notification, under the session key of that thread.
- **Hosted** (`hosted/`): provider traffic that a shared channel gateway holds (`slack.mode: hosted`). Nerve has no provider tokens. Each gateway replica opens a WebSocket to `/_internal/channel/v1/stream`, authenticated with a token that the gateway signs (ES256, issuer `nerve-gateway`, audience `nerve-channel`, subject naming this exact tenant and agent, at most 300 seconds of lifetime). One inbox reader pulls admitted events over the preferred stream: read, process, acknowledge, and read again until a page is empty. The runtime builds one `HostedChannel` for each provider in the table of hosted chat providers (`hosted/providers.py`), which gives each provider its hosted mode, its switch, and its channel settings, with defaults for a provider whose config has none. The entries are Slack and email: usable `channels.hosted` settings give the email channel, `email.enabled` switches it per event, and the subscriptions frame names `email` while it is on, because the gateway takes member mail only for a subscribed agent. `HostedChannel` registers under the provider's name, so the router and tools see `slack` as with Socket Mode. It uses the session keys that Socket Mode has for a channel, `slack:<conversation>:<thread>`, where a top-level message roots its own thread, and it uses them for a direct message of Slack too: each top-level message of it roots its own thread and session, and the answer goes into that thread (`direct_threads` of the provider's entry; a direct conversation of another provider is one target with the key `<provider>:<conversation>`). A turn in a thread, for a message or a reaction, continues the last session of the thread however long it was idle, until that session is archived or deleted. When the gateway names the provider in a connection's capabilities, a channel uses only the connections of its own provider. The connection's behaviour can tell the router to post nothing for a turn (`InboundMessage.post_answer`), so that the agent answers only with a tool, and can keep a conversation that is one target in its last session past the sticky period. The gateway decides which events invoke the agent: a direct message, a mention of the agent, a thread reply, a reaction, an interaction, or a command. A mention of the agent carries the `self` flag, so intake needs no capabilities. Other mentions of users and channels reach the prompt in Slack's form, `<@U…|name>` or `<#C…|name>`, with the name that the gateway gives, and the gateway posts that form in an answer as a mention. Each invoke event names the person that the gateway resolved from the provider user; in external mode, the router resolves it to a human actor (`ChannelRouter.actor_for_principal`), and the turn runs as that person. An observe event can name the person that the gateway linked to its author; the inbox record shows that person for attribution only, and no actor comes from it. Outbound messages are contract operations: `OperationRunner` (`hosted/operations.py`) sends each on a stream that advertised it for the connection, within the stream and connection in-flight limits, and never sends a side-effecting operation again after its result is lost. A connection that advertises `conversation_list` lists the channels that the agent can name, and `conversation_lookup` finds them by name, so the router resolves an addressed target `#name` to one conversation ID before the channel authorizes it (`BaseChannel.resolve_target`). A connection that advertises `history_read` reads the messages of a conversation or of one of its threads, one page for each read (`HostedChannel.read_messages`): the gateway decides what the agent may read, the `read_channel_messages` tool shows a page to the agent as the words of other people and programs, and a turn that starts a session with a reply or a reaction in the middle of a thread names the tool call that reads the thread. Any other turn of a thread that got messages which its session was not given starts with one line that names their number and the same tool call: the gateway counts the messages of bots and of people who cannot address the agent (`undelivered_thread_messages` of the event's delivery), and the router counts the posts that other sessions of the agent make in the thread (`ChannelRouter.deliver_addressed`, table `channel_unseen_posts`). Each history page lists file IDs and metadata. The hosted channel caches recent file references by connection, conversation, message and file ID. `read_channel_file` uses the same target and connection selection as `read_channel_messages`. The gateway checks the file record, conversation policy and message author on each range. Without cached metadata Nerve identifies the file from its bytes. It saves the file in the calling session and returns the path with a warning about untrusted content. File uploads and attachment reads use transfers on the stream of their operation; a read is sent only while its length fits Nerve's stream memory limit. An attachment is read after the acknowledgement of its event, in ranges of at most one transfer (16 MiB), up to 20 MB, and saved under `<workspace>/.uploads/<session id>/` and in `uploaded_files`, as a Telegram file is, for the one session that also takes the turn; the turn names the saved path, and the Socket Mode rules decide what goes into the prompt, at most 16 MiB from the files of one message. Notification cards carry buttons, and a press arrives as an `interaction` event that answers the notification. A card goes with `notify`, and the gateway posts it in the notification channel that the control plane set for the agent; the config does not choose this conversation. A message that replies to a card, in the card's thread or with a `reply_to` that names the card, goes to the session that raised the notification, with the session key and the target of its own thread. In external mode the platform delivers Web Push: the notification fan-out hands each notification over with `platform_notify`, on a connection of the provider `platform` that the gateway advertises (`nerve/notifications/platform_push.py`). `hosted/contract/` holds the version 1 channel contract frames that Nerve reads and sends. The gateway checks the contract; Nerve checks only the members and values that its code uses, and its size limits.
- **Web** — Passive channel using gateway WebSocket

Hosted Slack exposes `delete_channel_message` alongside `read_channel_messages`.
The agent identifies one post by its conversation and message ID. For each
successful send, `HostedChannel.send` records the post IDs in
`OutboundMessage.sent_ids`. The router copies them into the delivery decision
for `send_channel_message` and keeps the thread target separate. History
marks the connection's bot user with `author.self`, shown as `(you)`.
Slack checks ownership using the agent's bot token. The marker grants no
permission, and the shared app does not advertise `delete`.
`HostedChannel.remove_message` reports refusals and transport failures to
the tool. `delete_message` logs either failure during placeholder cleanup.

Adding a new channel (Discord, WhatsApp, etc.) requires implementing ~5 methods and zero session/routing logic.

### Notifications (`nerve/notifications/`)
Async notification system for agent→user communication:
- **`notify` tool** — fire-and-forget notifications (status updates, alerts, reminders)
- **`ask_user` tool**: questions with predefined options (rendered as buttons) + free-text input. Supports blocking mode (`wait=true`) and async mode (answer injected as session message). `options` is an array of strings; a JSON array as text or a comma-separated string is also accepted. An option that ends in "(recommended)" shows first
- **NotificationService** — centralized fanout to configurable channels (web + Telegram by default), answer routing, periodic expiry
- **Multi-channel delivery** — web UI via `__global__` WebSocket broadcast channel, Telegram via direct bot API with inline keyboard buttons, Slack via Block Kit action buttons
- **Answer routing**: answers from any channel (web UI, Telegram inline button or a reply to the card, Slack button, `/reply` command) are persisted and either unblock a waiting tool or injected as a user message into the originating session. A web answer records the person in `answered_by_actor_id`, and the relayed message is written by that person; the agent's work in that turn has the session's cause. A channel answer keeps the provider user ID in metadata. A hosted channel answer in external mode records the person that the channel gateway resolved, as a web answer does; another channel answer records no actor. An approval dispatcher (`nerve/notifications/handlers.py`) receives the person who answered as its `actor` keyword argument, `None` for a channel answer with no actor
  A dispatcher whose action failed can return an `error`, a sentence for the person: the service stores it on the row (`metadata.dispatch_error`), and every answered card shows it
  A dispatcher that asks for a snooze can return an `after_snooze` callback; the service awaits it with the result of its snooze write (False when the card was no longer pending)
- **Expiry**: a question or an approval expires after `notifications.default_expiry_hours`. An approval that is sent with `propose_action(expires=False)` waits until a person answers or dismisses it, as an offer to install a library skill does (`nerve/skills/install_offers.py`). At start, `release_unexpiring_claims` makes such a row answerable again when the process ended during its action
- **Dismissal**: a dismissed question or approval ends without an answer, as at expiry: a `notification_dismissed` broadcast, edited Telegram and Slack cards, an internal note to the session that asked a question, and an `approval-dismissed` audit record for an approval
- **Web UI**: `/notifications` page with status/type filters, inline answer options, dismiss (also for questions and approvals), dismiss-all (`notify` rows only); real-time toast overlay for new notifications; NavRail badge for pending count. The page, the toast and the `ask_user` card in the chat show the same option list (see [web-ui.md](web-ui.md#tool-call-rendering))

### Cron Service (`nerve/cron/`)
APScheduler-based job scheduler:
- Crontab and interval triggers
- Isolated sessions per job
- Persistent logging

### Sources (`nerve/sources/`)
Cursor-based data ingestion with agent processing:
- Pull-based source adapters (Telegram/Telethon, Gmail/gog CLI, GitHub/gh CLI)
- Records routed through processors: `agent` (LLM review), `memorize` (direct memU), `notify` (channel forward)
- Opaque cursor per source in SQLite — advances only after successful processing
- Auto-registered as APScheduler jobs alongside cron jobs
- See [sources.md](sources.md) for details

### Memory (`nerve/memory/`)
Dual-layer memory:
- **File-based** — MEMORY.md, identity files (curated source of truth, loaded into system prompt)
- **memU** — Semantic index over conversations and files (SQLite-persisted at `~/.nerve/memu.sqlite`); with `memory.backend: loom`, a Loom memory service reached through the MCP gateway instead ([memory.md](memory.md#loom-backend))
- **Knowledge quality filtering** — Custom extraction prompt + post-extraction Haiku filter + semantic deduplication prevent generic CS/DevOps facts from polluting memory
- **Session rotation** — Main session rotates daily; conversations are indexed into memU on close
- **Session resume** — SDK session IDs stored as dedicated DB columns; sessions resume with full context via `--resume` flag
- **Session forking** — Fork conversations from any point; new session branches via SDK `fork_session=True`
- **Crash recovery** — On startup, sessions marked `active` in DB with no live client are recovered: those with `sdk_session_id` become `idle` (resumable), others become `stopped`

### Skills (`nerve/skills/`)
Filesystem-based skill system (Claude SDK compatible):
- Skills stored as `workspace/skills/<name>/SKILL.md` with YAML frontmatter
- Optional `references/`, `scripts/`, `assets/` subdirectories
- SQLite index for metadata + usage statistics (`skills`, `skill_usage` tables)
- Progressive disclosure: name+description in system prompt, full content loaded on demand via `skill_get` tool. The
  prompt shows at most 500 characters of a description, and so does `skill_list`
- A sub-agent of a Claude session gets the same list in its context when it starts (a `SubagentStart` hook), because the
  runtime gives it a system prompt of its own. A long list goes through several hooks of at most 9,000 characters,
  because Claude Code gives an agent only a preview of a hook text of more than 10,000. A fork has the session's prompt,
  so it gets no second list
- A new description has at most 500 characters: `skill_create`, `POST /api/skills`, a `skill_update` or
  `PUT /api/skills/{id}` that changes the description, and a proposal to the skills library (500 bytes) refuse a longer
  one. A skill that has a longer one keeps it until the description changes
- Agent can create/update skills dynamically via `skill_create`/`skill_update` MCP tools
- Automated extraction: `skill-extractor` cron identifies repeated workflows and proposes at most one new skill per run via task+plan system; the plan states the evidence and the direction, and the session that implements the approved plan writes the skill. The job does not run while three or more of its proposals wait for review. With a hosted skills library, it offers a library skill that does the work and proposes no new one
- Automated revision: `skill-reviser` cron reviews existing skills for accuracy, completeness, and quality. With a hosted skills library, it also proposes to replace a copy of a library skill, to share a skill that is used often, and to update a library skill. It only proposes plans; the session that implements an approved plan does the steps (see [cron.md](cron.md#built-in-system-crons))
- An approved skill plan (`skill-create` / `skill-update`) is implemented by an `impl-<id>` session, like any plan, which creates or updates the skill with `skill_create`/`skill_update`
- `skill_create` and `POST /api/skills` refuse an id that already has a folder in
  `workspace/skills/`, also a folder with no `SKILL.md`. They never write into
  an existing folder. The tool answers "A skill with the id <id> exists. Use
  skill_update to change it, or choose another name", and the API answers
  HTTP 409.
- `skill_update` and `PUT /api/skills/{id}` check the frontmatter before
  they write. A block with no closing `---`, YAML that does not load or is
  not a mapping, a `name` or `description` that is not text, or an empty
  name refuses the change, and the file stays as it is. The tool answers
  "The skill was not updated." with the problem, and the API answers HTTP
  400. A byte-order mark at the start of a SKILL.md is skipped.

#### Sources and ids

The skills come from sources (`nerve/skills/sources.py`). A source has a name,
a read-only flag, a list of its skills, and a way to find the folder of one id.

| Source | Folder | Ids | Changes |
|---|---|---|---|
| `workspace` | `workspace/skills/<id>/` | bare | `skill_create`, `skill_update`, the Skills page |
| `platform` | `skills/<id>/` in the config directory ([platform skills](#platform-skills)) | bare | none: read only |
| `library` | `<NERVE_HOME>/library/cache/<digest>/` ([library skills](#library-skills)) | qualified | none: read only |

- A skill id is bare (`deploy`: letters, digits, `.`, `_`, `+` and `-`, not
  starting with a dot) or qualified (`@<scope>/<slug>`: a scope of lowercase
  letters, digits and `-`, and a bare slug). Every tool, API route and manager
  method checks the shape and refuses another string (HTTP 400 in the API).
- Only a source that is not `workspace` can give a qualified id. The
  `library` source gives qualified ids. The `workspace` source refuses a
  qualified id, and `skill_create` refuses a name in the shape of one.
- A read-only source's skill is in effect for an id that is also in the
  workspace. A change to an id of a read-only source is refused with "This
  skill is provided by <source> and cannot be changed here." (HTTP 403).
- The API marks each skill with `source`, the name of its source. `skill_list`
  marks a skill of a read-only source `[<source>, read only]`, and `skill_get`
  shows `Source: <source> (read only)`.

#### The skill set of a session

When the engine builds a session's system prompt, it also takes the session's
skill set: for each skill of a read-only source, the id, the source, the
folder, the version, and the digest when the source gives one. The set comes
from the same scan as the prompt's skill index. The engine keeps it in memory
and gives it to the session's tools (`ToolContext.skill_set`), also to the
tools that a backend-managed agent calls through the MCP endpoint.

- `skill_get`, `skill_read_reference` and `skill_run_script` resolve a
  read-only skill through the set: they use the folder that the set names. A
  read-only skill that is not in the set is refused with "Skill <id> is not
  available in this session." For library skills the reply suggests trying the
  next turn; for other sources it suggests a new session.
- Workspace skills are not in the set. The tools read them live, so a skill
  that the session creates or changes works at once.
- `skill_list` and the skills part of `session_context` list the session's
  skills: the read-only skills of the set and the live workspace skills, the
  ones that are on.
- The on or off check stays live (see [on and off](#on-and-off)).
- A skill of the set whose source is not read now is left out, as a live
  lookup leaves it out. A reload that turns lockdown on thus removes the
  platform skills from running sessions too.
- A tool context that no session prompt made (an HTTP route, an external MCP
  client) has no set: the tools read every skill live.
- The set is not stored. After a restart, a resumed session gets a new set
  when its prompt is built again.
- Each client build takes a new set. A library change does not interrupt the
  current turn; the next turn rebuilds the client with the updated prompt and
  tools as soon as the conversation can safely resume. Discarding the client
  releases the set, even if the conversation continues later.

#### Usage records

Each row of `skill_usage` records the skill id, the session, the source, the
version and the digest (NULL when the source gives none), and an `action`:
`get` for `skill_get`, `create` for `skill_create`, `update` for
`skill_update`. `invoked_by` is `model` for a tool call, and `user` for a
skill that a person starts from the web chat (`/<skill>`). The statistics in the API (`total_invocations`,
`success_count`, `avg_duration_ms`, `last_used`) count only `get`.

#### On and off

A person turns a skill on or off on the Skills page
(`PATCH /api/skills/{id}/toggle`). A skill is on until a person turns it off.

- The choice is kept in the `skill_preferences` table, apart from the `skills`
  index. A scan (startup, reload, `POST /api/skills/sync`) removes the index row
  of a skill that it does not find, but not the preference and not the
  `skill_usage` rows. Thus a skill that is missing for one scan (for example a
  platform skill while the instance is locked, or a folder that Nerve cannot
  read) is still off when it comes back, and keeps its usage history.
  `skills.enabled` is a copy of the preference.
- `DELETE /api/skills/{id}` removes the index row, the preference and the usage
  rows. A new skill that `skill_create` makes is on.
- A skill that is off is not in the system prompt's skill index and not in
  `skill_list`. `skill_get`, `skill_read_reference` and `skill_run_script`
  refuse it with "Skill <id> is turned off. A person can turn it on in the
  Skills page." They read the choice from the database at each call, so a
  change applies at once, also to a running session.
- The API routes do not refuse a skill that is off: the Skills page shows it
  and can change it.
- A source can mark a skill required (the `library` source, for an item with
  `installedBy: required`, also while its current content is not in the
  cache). A required skill is on, and its `skills.enabled` is 1. `PATCH /api/skills/{id}/toggle` refuses it with HTTP 409 "Required by
  your organization" and does not change the preference, which applies again
  when the source does not mark the skill required.

#### Platform skills

The operator or the hosting platform can give the agent skills that the person
who uses the instance cannot change. They go in `skills/` in the config
directory, next to `config.yaml` and `platform.md`, with the same layout as
workspace skills. Nerve never writes this directory, and a missing directory
is not an error. When Nerve cannot read the directory or a skill in it, it logs
an error and leaves those skills out. The workspace skills still load.

- Nerve reads them at startup, on a reload and on `POST /api/skills/sync`,
  together with `workspace/skills/`.
- The `platform` source gives them, with bare ids. They are marked
  `source: "platform"` in the API, and workspace skills are marked
  `source: "workspace"`. `skill_list` marks them `[platform, read only]`, and
  `skill_get` shows `Source: platform (read only)`. The Skills page shows a
  **Platform** badge and no edit or delete controls.
- They are read only. `skill_update`, `PUT /api/skills/{id}` and
  `DELETE /api/skills/{id}` refuse them with "This skill is provided by the
  platform and cannot be changed here." (HTTP 403). `skill_create` and
  `POST /api/skills` refuse a name whose id the platform provides. A person can
  still enable and disable them.
- `skill_read_reference` and `skill_run_script` read from the platform's
  directory, with the same path checks as for workspace skills.
- When both directories have a skill with the same id, the platform skill is
  the one in effect, and Nerve logs a warning.
- A locked instance does not read them (see
  [lockdown](config.md#when-locked)).

#### Library skills

In external mode with `mcp_gateway_url` set, the `library` source
(`nerve/skills/library.py`) gives the skills of the organization's library.
`GatewayLibrary` reads `GET <mcp_gateway_url>/library` at startup, before each
client build, and in the 30-second loop of the MCP
catalog. It keeps the last good document in `<NERVE_HOME>/library/catalog.json`
(a process does not replace it with a document of a lower generation),
and the content of each version, checked against its SHA-256, in a read-only
folder `<NERVE_HOME>/library/cache/<digest>/`.

- `nerve/skills/library_files.py` holds the file rule of a version: the
  paths, the kind of each file from its path (text: `SKILL.md`, `.md`,
  `.svg`; image: `.png`, `.jpg`, `.jpeg`, `.gif`, `.webp`), the content
  rule of each kind, and the JSON form of the content (base64 for an
  image). The archive check, the reads of the cache and the proposals use
  it.
- The name, the description and the version of a library skill come from the
  document. `SkillEntry` carries them from the source to the scan. The
  source does not read frontmatter (`SkillSource.reads_frontmatter`): Nerve
  does not parse the frontmatter of a library `SKILL.md`, uses none of its
  keys, and takes the text after the frontmatter block as the content.
- The control plane keeps the installs and the pins of the agent, and the
  MCP gateway gives its document. Nerve stores no library state except the
  on or off choice of each skill (`skill_preferences`). Each document has a
  `generation` that only goes up: Nerve sends the generation that it holds
  in `min`, and keeps the document that it holds when a read or a write
  answer gives a lower generation (another replica of the gateway can hold
  an older document).
- An add in the Skills library (the library browser), or a remove there of an
  install from the console or from this agent when changes are allowed
  (`nerve/gateway/routes/skills_library.py`), calls
  `AgentEngine.install_library_item` or `remove_library_item`, which
  send `PUT` or `DELETE <mcp_gateway_url>/library/installs/<id>` through
  `GatewayLibrary.install` or `remove`, in the name of the person of the
  request (`X-Nerve-Library-Principal`, the actor ID). The answer is the new
  document. `GatewayLibrary` takes it under the lock of its reads, with the
  steps of a read: the checks, the generation rule, the archives, the scan
  and `catalog.json`. An add then turns the skill on (`SkillManager.turn_on`);
  a remove keeps the choice. A refusal of the gateway is a
  `LibraryWriteError` with a bounded reason, which the route maps to an
  error of Nerve. A locked instance refuses both routes; the installs of the
  control plane apply while it is locked.
- Pin and Update on the detail page call `AgentEngine.pin_library_item`,
  which sends the release that the page showed through the MCP gateway
  (`GatewayLibrary.pin`), in the same way; Follow
  (`AgentEngine.follow_library_item`, `GatewayLibrary.follow`) removes the
  pin. The control plane
  keeps each pin and decides at each read whether it is in effect, so the
  document already names the release that Nerve serves (the pinned one
  while the pin is in effect), and the current release that a pinned item
  offers (`latest`). Nerve reads library skills like other skills; the
  checks of the archive and of the unpack decide what is in the cache. A
  route that answers with the text and the fields of a library skill takes
  `GatewayLibrary.catalog` once (an immutable value), so one answer is of
  one release.
- The tools of the library for the model (`nerve/agent/tools/handlers/library.py`)
  exist only while `GatewayLibrary.catalog` is not `None`.
  `library_search` uses the browse route (`LibraryBrowser`).
  `library_propose_change` (`nerve/skills/library_proposals.py`) sends the
  candidate in `POST <mcp_gateway_url>/library/proposals` with the HTTP
  client of `GatewayLibrary`, and keeps the proposal id with the session.
  The decisions come back in the library document.
  `library_offer_install` sends each skill as an approval notification
  (`nerve/skills/install_offers.py`) in a turn that a schedule or a hook
  started (`AgentEngine.runs_unattended`) and where no card can show. Else it
  pauses through the session's interaction hub
  (interaction type `library_install`) and, on Install, calls
  `AgentEngine.install_library_item` with the actor of the WebSocket
  connection that answered (`InteractionOutcome.answered_by`). Then
  `AgentEngine.add_session_skills` adds each skill that is on, from the last
  scan, to the skills of the session, so that `skill_get` gives it in the same
  turn. A skill that the session has keeps its release, and the next turn
  builds the client again as after each change of the library.
- **Make own copy** (`SkillManager.make_own_copy`) is local: it writes the
  files of the served release into a hidden folder beside `skills/`, with a
  frontmatter that Nerve builds from the document, renames it to
  `skills/<slug>`, and turns the library skill off. When the off step fails,
  it removes the copy. The install in the control plane stays.
- A change of the items or newly available files runs `discover()`. The
  engine builds live clients again (at the next safe turn) only when the
  library skills of the scan changed: an item that comes or goes, a new id,
  version, digest, name or description, or a change of whether the skill is
  on, which decides whether the prompt lists it. One method
  (`AgentEngine._library_prompt_check`) compares and stores it. It runs at
  the end of every skill scan, whoever starts it (`SkillManager(on_scan=...)`:
  a read, a write, Skills Sync, a configuration reload), and after
  a person's on or off choice of a library skill. A change of tags, of
  `installedBy`, of the generation or of the revision alone builds nothing
  again. The next
  safe turn uses the applied release, even when it reuses the same files.
- `LibraryBrowser` (`nerve/skills/library_browse.py`) sends the search of the
  **Browse library** page to `GET <mcp_gateway_url>/library/browse`, checks
  the answer, and maps each failure to an error of Nerve: no body of the
  gateway reaches the browser. It keeps no item between requests: the
  detail of an item that is not in the set asks `browse?id=` each time, so
  an item shows only while the organization offers it. Its files come from
  its archive, fetched by digest with the checks of an item of the document
  (`GatewayLibrary.fetch_content`), into the same cache, which holds bytes
  and no offer. Without a current or last good document the library routes
  answer `no_library` and change nothing.
- Each read marks (sets the modification time of) the cache folders that the
  document, the session skill sets and the last scan of its process name,
  and removes each cache entry that no process marked for 24 hours. Thus a
  one-shot command beside the gateway keeps the folders of its sessions.
- A locked instance reads the library skills.
- `LibraryReporter` (`nerve/skills/library_report.py`) runs in the gateway
  process only. It sends `POST <mcp_gateway_url>/library/applied` when the
  applied set changes (the engine wakes it after each read and each on or off
  choice, through `SkillManager(on_toggle=...)`), and every 15 minutes. The
  versions in use come from live clients; a discarded client holds none. Each send counts library reads
  from the local usage records for today and the six preceding UTC dates. The
  console replaces its previous usage snapshot on receipt.

The protocol, the limits and the behaviour are in
[config.md](config.md#skills-from-the-mcp-gateway).

### House of Agents (retired)
Agent sessions (`nerve/agent/spawned_sessions.py`, the `session_*` tools):
an agent session starts other sessions on any backend and model, sends them
follow-ups in the same native conversation, and reads the answer of each turn.
The turn delivery core (`nerve/agent/turn_delivery.py`) is shared with the
hand-off tools of a person's MCP client. See
[agent-sessions.md](agent-sessions.md).

The houseofagents multi-agent runtime was retired in favor of **workflow runs** (`nerve/workflows/`, the `workflow_run_*` tools) — budget-capped multi-agent runs with journals, live spend tracking, and run-scoped kill. See [workflow-runs.md](workflow-runs.md). The `hoa_*` tool names remain registered as deprecation stubs (gated by `houseofagents.enabled`) that point callers at `workflow_run_start`.

### Proxy (`nerve/proxy/`)
Optional local HTTP proxy that routes Anthropic API calls through Claude Code's OAuth authentication:
- Eliminates the need for a direct Anthropic API key
- Uses [CLIProxyAPI](https://github.com/router-for-me/CLIProxyAPI) binary (auto-downloaded on first start)
- OAuth tokens refreshed automatically
- Configured via `proxy.*` settings in config — see [config.md](config.md#proxy-cliproxyapi)

### Platform activity (`nerve/platform/`)
For a machine that a platform parks while it is idle. When the platform's
local activity socket (a Unix socket, `platform.activity_socket`) exists at
startup, `ActivityReporter` keeps it current: running turns, open web client
connections, and the next scheduled task the cron service forecasts. These go
out on every change (at most one post every 250 ms) and on a fixed interval.
Background work that is not a turn (memorization, workspace sync,
backups, background agents) holds keep-awake leases through `keep_awake()`.
Without the socket nothing is sent. See
[platform-activity.md](platform-activity.md).

### Tasks (`nerve/tasks/`)
Markdown + SQLite task system:
- Task files in `workspace/memory/tasks/`
- SQLite index for queries
- Escalation reminders (soft → medium → urgent)

### Agent Backends

The engine is backend-agnostic: per-session clients implement the
`AgentBackend`/`AgentClient` protocols (`nerve/agent/backends/`) and
translate their native streams into normalized events
(`backends/events.py`) — the only vocabulary the engine consumes.
`backends/claude.py` wraps the Claude Agent SDK (options, hooks,
`can_use_tool`, idle-stream drains, hardened disconnect);
`backends/codex/` speaks JSON-RPC to a per-session `codex app-server`
subprocess (threads/turns, approval server-requests routed to the
interaction hub, per-turn pricing). Backend choice is sticky per session
(`sessions.backend`); capabilities (cumulative vs per-turn cost,
idle-stream support, cache-TTL policy) gate engine behavior — never
`isinstance`. Details: `docs/plans/codex-backend.md`.

## Data Flow

### User Message (Telegram)
1. User sends message via Telegram
2. `TelegramChannel` receives it and resolves the session: a reply goes to the session that produced the replied-to message, `/new [message]` to a fresh one, anything else to the chat's active session
3. `AgentEngine.run()` is called with the message
4. System prompt is built (SOUL.md + IDENTITY.md + MEMORY.md — identical across sessions); the session id and pre-recalled memories are prepended to the first message
5. Claude Agent SDK processes the message with tools
6. Streaming events broadcast to Telegram (edit-in-place) and any WebSocket clients
7. Final response stored in SQLite

The system prompt in step 4 also takes `platform.md` from the config directory
(next to `config.yaml`) when that file exists and is not empty. In it, whoever
runs the instance, an operator or a hosting platform, tells the agent about the
instance. Nerve never writes the file. Its content goes in after `TOOLS.md`
and before `MEMORY.md`, in a block that starts with the note
`[nerve:KEY written by the platform]` and ends with `[nerve:KEY end]`
([notes.md](notes.md)): the agent can tell this text from its own files, and
only this text can name kinds of notes beyond Nerve's own. At most 16 KiB of
the file is used: a longer file is cut there and ends with
`[platform notes truncated at 16 KiB]`. The file is read whenever a session's
prompt is built, so a change applies to new sessions.

A second file of the same kind can be kept outside the config directory: the
environment variable `NERVE_PLATFORM_NOTES_FILE` names it by its path (a
leading `~` is the home directory). It is for a text that does not belong to
one instance, for example what a hosting platform tells every instance that it
runs, which it keeps in one file of its own and not in each config directory.
The file goes in after `platform.md`, as its own section and under the same
rules: in a block of its own after the same note, at most 16 KiB, read
whenever a session's prompt is built.
Neither file needs the other. When the variable is unset or blank, or the file
it names is missing, empty or unreadable, the prompt is what it is without the
variable. Nerve never writes the file.

A session that a person chats in (web, Telegram, Slack, Discord, WhatsApp) also
gets an "Offer to automate" section. It tells the agent to offer a cron job
when the person asks for work that they will probably want again and no job
does it yet: one yes/no question at the end of the reply, at most once in a
conversation, and the job is created only after a yes. Cron, hook and workflow
sessions do not get the section. The text is `AUTOMATION_OFFER_SECTION` in
`nerve/agent/prompts.py`. It also tells the agent that the job prompt must
send the result with `notify` (the reply of a cron run goes only to the cron
log) and that a direct edit of the job file needs `nerve reload`. A person who
does not want these offers can say so in the chat. The agent then writes that
in `USER.md`, or in `MEMORY.md` when `USER.md` is read-only, so that every
later session sees it.

### User Message (Web UI)
1. User sends message via WebSocket
2. Gateway's WebSocket handler receives it — the connection's actor was resolved once, at accept
3. `AgentEngine.run()` called in background task, carrying that actor
4. The user message is stored under it; the assistant's reply is stored unattributed
5. Streaming events sent back via WebSocket
6. Client renders tokens in real-time

### Cron Job
1. APScheduler triggers at schedule
2. Isolated per-run session created (`cron:{job_id}:{run_id}`)
3. Agent runs with job prompt and cron model, acting as the system principal — the session and the prompt are attributed to it, not to whoever wrote the schedule
4. Agent uses `notify`/`ask_user` tools to communicate with user
5. Run logged in `cron_logs` table

## Database

### Package Structure

The database layer lives in `nerve/db/` as a Python package with domain-specific modules:

```
nerve/db/
├── __init__.py        # Re-exports Database, init_db, close_db, SCHEMA_VERSION
├── base.py            # Database class (connection, _atomic, _read, FTS check)
├── connections.py     # Read-only connections for long reads; the slow-statement log
├── migrations/        # File-based migration system
│   ├── runner.py      # Discovers and applies vNNN_*.py files in order
│   ├── v001_initial.py
│   ├── ...
│   ├── v016_mcp_servers.py
│   └── fork/          # A fork's own migrations; empty upstream (see Migrations)
├── sessions.py        # SessionStore mixin
├── messages.py        # MessageStore mixin
├── tasks.py           # TaskStore mixin
├── plans.py           # PlanStore mixin
├── notifications.py   # NotificationStore mixin
├── sources.py         # SourceStore mixin (inbox, sync cursors, consumer cursors)
├── cron.py            # CronStore mixin
├── skills.py          # SkillStore mixin
├── mcp.py             # McpStore mixin
├── agents.py          # AgentStore mixin (session_agents, session_agent_events)
└── audit.py           # AuditStore mixin
```

**Which call a store method uses.** A write is `self._write(...)` (one statement) or `async with self._atomic():` (a transaction). A lookup by key, and any read inside a transaction, is `self.db.execute(...)` on the main connection. A read that can cover a large part of a table (a list, a statistic, a scan) is `async with self._read(...) as cursor:`. It runs on a read-only connection of its own, sees what was committed when it started, and holds up neither the main connection nor a write. See [Database](config.md#database) for the two settings.

The `Database` class in `base.py` inherits all domain mixins, preserving a single `Database` interface. All existing imports (`from nerve.db import Database`) work unchanged via `__init__.py` re-exports.

### Migrations

Migrations are individual Python files named `vNNN_description.py`. Each exports an `async def up(db)` function. They come in two tracks. Each track is numbered on its own and recorded in its own version table:

| Track | Files | Version table | Highest shipped |
|---|---|---|---|
| upstream | `nerve/db/migrations/vNNN_*.py` | `schema_version` | `SCHEMA_VERSION` |
| fork | `nerve/db/migrations/fork/vNNN_*.py` | `fork_schema_version`, created when the first fork migration runs | `FORK_SCHEMA_VERSION` (0 upstream) |

Every database open runs the runner: the gateway's start and every CLI command that uses the database. The runner applies the pending upstream migrations in version order, then the pending fork migrations. A migration is recorded in its track's table once `up()` returns. Nothing wraps a migration in a transaction (`executescript()` commits as it goes), so a migration that is interrupted runs again from the start on the next open. Write migrations to be idempotent (`CREATE TABLE IF NOT EXISTS`, check a column before adding it).

**Numbering.** Within a track, the runner skips every version at or below the database's current one. To add a migration upstream, create `nerve/db/migrations/vNNN_your_feature.py` numbered above the highest version on `main`. CI (`scripts/check_migration_numbers.py`) fails a PR whose new migration is not numbered that way, or that gives two migrations the same number. Upstream never ships a fork migration: `fork/` holds only its package files, and the same check fails on any migration there. A fork of Nerve adds its own migrations only under `fork/`, numbered from `v001` on their own (`nerve/db/migrations/fork/README.md`). A fork's number therefore never shadows an upstream migration that ships later, and the fork runs the check with `--fork`.

**Newer-schema guard.** Before anything is applied, each track's version in the database is compared with the highest migration this code ships for that track. If the database is ahead on either track, a newer Nerve or a fork migrated it, and the database is refused untouched. The gateway process (`nerve start --foreground`, which a supervisor runs) and every CLI command that opens the database print one line that names the track and both versions, then exit with status 65 (`NEWER_SCHEMA_EXIT_CODE` in `nerve/db/migrations/runner.py`). That status differs from any other failure, so a supervisor can stop restarting on it (systemd: `RestartPreventExitStatus=65`). The daemonizing `nerve start` does not pass it on: it checks the process it started once, a second later, and exits with status 1 if that process has exited by then. `NERVE_ALLOW_NEWER_SCHEMA=1` starts anyway, with a warning. See [Going back to an older Nerve](setup.md#going-back-to-an-older-nerve).

### Schema

SQLite with WAL mode (schema version 16):
- `sessions` — Session metadata with lifecycle columns (`status`, `sdk_session_id`, `connected_at`, `parent_session_id`, `forked_from_message`, `fork_source_native_id`, `fork_source_turn_id`, `last_activity_at`, `archived_at`, `message_count`, `total_cost_usd`) and `created_by_actor_id` → `actor_refs`: who caused the session to exist
- `messages` — Conversation messages with tool call data and ordered `blocks` JSON column (preserves interleaving of text/thinking/tool_call blocks across page reloads), plus `actor_id` → `actor_refs`: whose input the row records. NULL means attribution was not recorded (legacy history, unidentified external people, and assistant/tool output). Nothing is backfilled — see [Accounts and identity](accounts.md)
- `session_events`: append-only lifecycle audit log (created, started, idle, stopped, archived, error, and the changes listed in [Session changes](accounts.md#session-changes)), with `actor_id` and `caused_by_actor_id` → `actor_refs`
- `session_summaries`: the written summary of a chat (JSON), the last place that it covers, the name of the work, the number of open points, and the error of the last run. Goes with its session
- `session_deletions`: one row for each deleted session: last title, time, `actor_id` and `caused_by_actor_id`. Written in the transaction of the delete, which removes the session's events
- `channel_sessions` — Persistent channel-to-session mapping (survives restarts)
- `session_file_snapshots` — Pre-modification file content captured via `PreToolUse` hook for session-scoped diff computation. Keyed by `(session_id, file_path)`, first-touch only. Cleaned up on session delete.
- `session_agents` — One row per sub-agent or background task of a session: kind, status and end reason, brief, progress, usage and estimated cost, stop attribution (`stopped_by_actor_id`, `stopped_caused_by_actor_id` → `actor_refs`). Deleted with the session (see [agents.md](agents.md))
- `session_agent_events` — Each agent's transcript items (`agent_id`, gap-free `seq`, `kind`, JSON `payload`), capped per item; follows telemetry retention when it is enabled
- `tasks` — Task index (mirrors markdown files)
- `tasks_fts` — FTS5 full-text search index for tasks
- `sync_cursors` — Opaque cursor positions per source
- `source_run_log` — Per-source run diagnostics (records fetched/processed, errors)
- `source_messages` — Source inbox with TTL-based expiry
- `consumer_cursors` — Kafka-like consumer positions per source
- `cron_logs` — Job execution history (includes source runs as `source:<name>`)
- `memu_audit_log` — memU operation audit trail
- `plans` — Plans proposed by planner agent for async human review
- `skills` — Skill registry (id, name, description, version, enabled, metadata)
- `skill_preferences`: a person's on or off choice for each skill (skill_id, enabled, updated_at). It is not removed when a skill is missing from a scan
- `skill_usage`: skill invocation tracking (skill_id, session_id, invoked_by, duration, success/error, source, version, digest, action)
- `notifications` — Async notifications and questions (id, session_id, type, title, body, priority, status, options, answer, delivery tracking, expiry)
- `mcp_servers` — MCP server registry (config is source of truth, DB tracks metadata)
- `mcp_tool_usage` — MCP tool invocation tracking
- `actor_refs`: attribution identity: stable id, `kind` (`human`/`system`), display name (see [Accounts and identity](accounts.md))
- `accounts`: local login state, one per human actor: username, `credential_source` (`config`/`local`/`none`), credential, enabled
- `instance_secrets`: machine-local secrets that are state, not configuration (the generated JWT signing secret)

memU SQLite (`~/.nerve/memu.sqlite`):
- `memu_resources` — Indexed source files/conversations
- `memu_memory_items` — Extracted facts with embeddings
- `memu_memory_categories` — Topic categories with rolling summaries
- `memu_category_items` — Category-item links

## Startup Sequence

1. Load config (`settings.yaml` + `config.yaml` + `config.local.yaml` deep merge). The loaded object is remembered as the *startup configuration*: the setup page later compares it with what is on disk to say whether a restart is pending. The previous process's setup notes (restart debts, start-up errors) are retired
2. Run database migrations (the upstream track, then the fork track; see [Migrations](#migrations)). A database newer than the code stops the start before uvicorn runs, with exit status 65. Bootstrap the owner account and the setup token (local mode) or delete a leftover token (external mode)
3. Initialize memory system (memU SQLite, load categories). With no model credential yet the warm-up is skipped and recall answers empty; nothing calls out
4. Start CLIProxyAPI proxy if enabled (download binary if missing, authenticate, start subprocess)
5. Recover orphan sessions (active in DB but no live client → idle or stopped)
6. Start cron service (load system.yaml + jobs.yaml, register source runners, catch up missed jobs). Sources the installer left `enabled: false` are not scheduled. Then the activity reporter, which does nothing unless the platform's local activity socket exists ([platform-activity.md](platform-activity.md))
7. Start gateway (FastAPI + uvicorn, WebSocket, static files or the "web UI not built" page)
8. Start Telegram bot if configured. A token Telegram rejects does not stop the boot: the failure is logged with the token scrubbed, recorded for the setup page and `nerve doctor`, and the gateway runs without the bot
9. **Onboarding**: the gateway opens the onboarding when the `onboarding` row asks for it, and only with a model credential: the conversation, when setup finished before a restart, or the autonomous session of a worker that `nerve init` set up with a task description (`nerve/onboarding.py`; the setup page's Finish opens the conversation when no restart is needed). One-shot CLI commands never open it

The gateway boots and serves `/setup` with nothing configured — no mode, no provider — and stays idle rather than failing, so the browser setup can do its work against a running instance.

## Shutdown Sequence

The first SIGTERM or SIGINT starts a drain:

1. The engine stops accepting new turns. A turn that starts after this is refused, also one that was queued behind a running turn: a queued message leaves the queue with the reason `refused`, the web UI shows an error, REST routes that wait for the turn return 503, and Telegram and Slack reply with the error. The user message is not stored. Hosted channels stop reading their inbox, so the channel gateway keeps those events and the next start reads them. An answer to a question, a plan approval and a plan revision request are refused before they are stored, because the turn that delivers them would be refused: the question or plan stays pending. An answer that was stored before the drain and waits behind a running turn is still refused when that turn ends. A side question (`/btw`) that runs ends with a 503.
2. Cron jobs, session wakeups, queued workflow runs and the notification expiry sweep do not start. After the restart, the cron catch-up runs each missed job that has `catchup` on, the wakeup sweep fires the due wakeups, and the expiry sweep expires the stale questions. Queued workflow runs stay pending, and the recovery pass at the next start marks them failed (see [Workflow runs](workflow-runs.md)).
3. The gateway waits up to `gateway.drain_timeout_seconds` for running turns to end. It continues to serve during the wait, so clients still get the stream of a running turn. A background task that finishes during the wait can start a continuation turn, and the wait includes that turn.
4. The usual shutdown follows: uvicorn closes connections, then the lifespan stops the services and the engine. Turns that are still running end when the engine disconnects their clients.

A second signal skips the rest of the wait. `drain_timeout_seconds` is 0 by default, which skips step 3. Under Kubernetes, set it below `terminationGracePeriodSeconds` so step 4 can finish before the SIGKILL. `nerve stop`, `nerve restart` and the setup page's restart wait `drain_timeout_seconds` plus 15 seconds before they send SIGKILL. Under systemd or Docker, set `TimeoutStopSec` or `stop_grace_period` to cover the same time.

## Security

- JWT authentication for all API/WebSocket access. The signing secret is `auth.jwt_secret` or, when unset, one generated on first start and kept in `nerve.db`. There is no unauthenticated mode. The one unauthenticated write — the first-account claim — requires the setup token, which never appears in a URL, response, log, state file or browser storage; every other setup endpoint needs a signed-in person, and system or MCP tokens cannot drive setup
- Channel gateway streams (`/_internal/channel/v1/stream`) have their own authentication: a gateway-signed token in the `Authorization` header, verified against the public keys in a local key file (`channels.hosted.gateway_jwks_file`). Nerve fetches no keys over the network. The web session token never opens a stream, a stream token never reaches the web UI or the API, and an upgrade with an `Origin` header (every browser sends one) is refused
- bcrypt password hashing
- Path traversal prevention on file operations
- Self-signed HTTPS (mkcert)
- Local accounts with a stable actor identity per account (one owner account, created at first start; see [Accounts and identity](accounts.md)). No multi-tenancy

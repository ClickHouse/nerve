# Cron

## Overview

Nerve uses APScheduler for in-process async job scheduling. Jobs can run in isolated sessions (fresh each time) or persistent sessions (context preserved across runs) and deliver output to configured channels.

You do not have to write jobs yourself. When you ask the agent in a chat for work that you will probably want again, it offers to do it on a schedule, and it adds the job after you say yes (see [the system prompt](architecture.md#user-message-telegram)).

## Two-File Layout

Cron jobs live in two YAML files under `<workspace>/config/cron/` (the
git-syncable workspace subtree):

| File | Purpose | Managed by |
|------|---------|------------|
| `system.yaml` | Built-in crons (core + productivity) | The Mode step of setup writes it (or `nerve init --terminal`); the Automation step flips its `enabled` flags; after a Nerve update the scheduler writes the new schedule, description or prompt of a built-in job into it (see [After a Nerve update](#after-a-nerve-update)) — safe to regenerate with `nerve init --terminal` |
| `jobs.yaml` | Your custom crons | You. Nerve changes only the `enabled` flag of a job, when you switch it on the Cron page (see [Switching a job on and off](#switching-a-job-on-and-off)) |

> **Location & migration.** New installs write cron config to
> `<workspace>/config/cron/`. Installs that still have the legacy
> `~/.nerve/cron/` keep working: if the workspace location doesn't exist yet,
> Nerve reads from `~/.nerve/cron/` automatically. You can also pin the paths
> explicitly with `cron.jobs_file` / `cron.system_file` / `cron.gate_plugins_dir`
> — except under [lockdown](config.md#lockdown-remote-only-read-only), where all
> three must resolve inside `<workspace>/config/`. An escaping path is ignored in
> favour of the in-workspace default; if the default is what escapes (a symlinked
> `config/cron` or `config/cron/gates`) the instance refuses to start.

Both files use the same format. On startup, CronService loads and merges both:
- If a job ID appears in both files, the **user version wins** (with a warning in the log).
- Old installs with everything in `jobs.yaml` still work — if `system.yaml` doesn't exist, all jobs load from `jobs.yaml`.

Running `nerve init --terminal` on an existing install regenerates `system.yaml` without touching `jobs.yaml`. The default `nerve init` leaves it alone, and the setup page's Automation step only changes which optional jobs are enabled. A Nerve update that changes the schedule, the description or the prompt of a built-in job needs none of them: the scheduler writes the new value into `system.yaml` when it starts and when it reloads, and never changes `jobs.yaml` (see [After a Nerve update](#after-a-nerve-update)).

### Hot-reload (no restart)

`POST /api/cron/reload` re-reads `jobs.yaml` and `system.yaml` and applies them
to the running daemon, so a job you add, remove, reschedule, enable or disable
takes effect **without a restart**. The same call re-reads the gate-plugins
directory, so an added, edited or deleted plugin file lands with it. A
`prompt_file` needs no reload: its contents are read on every run.

A reload rebuilds every enabled job from the file, and leaves source runners and
internal cleanup/wakeup jobs alone.

Notes:
- Rebuilding a job normally leaves its next fire time alone: a crontab is
  absolute, and an interval is measured from the job's last successful run. An
  interval job that has never succeeded has no such anchor, so each reload
  restarts its countdown. On a fresh install, where nothing has run yet, editing
  the file repeatedly keeps every interval job's wait starting over — they
  settle once each has run for the first time.
- A **malformed** `jobs.yaml`/`system.yaml` (bad YAML, or a job that doesn't
  parse) is refused: reload returns `400` and the running schedule is left
  untouched, so a typo can't wipe your crons.
- A reload is **all-or-nothing**. The whole change set is computed (files parsed,
  every trigger built) before the scheduler is touched, so a reload that fails
  for any reason leaves every job on its existing schedule instead of applying
  half the change. Gate plugins are covered too: a refused reload leaves the
  registered gates as they were, so a deleted plugin file only takes its gate
  away once a reload succeeds.
- A job holding a [reserved id](#job-fields) is **skipped**, at reload and at
  startup alike. The reload itself still succeeds; only that job is dropped, and
  its id comes back in the reload's `rejected` list, so a job that never runs is
  visible from the API and not only in the log.
- An **invalid schedule** (a crontab whose fields the scheduler rejects, e.g.
  `99 * * * *`) is refused the same way at reload: `400`, nothing applied.
  Startup is the one case that differs — the daemon logs an error naming the job
  and comes up without it, rather than taking every other cron down over one
  typo. `GET /api/cron/jobs` still lists the job, with a null `next_run`.
- `show_session_label` is **restart-only**: changing it and reloading has no
  effect until the daemon restarts.
- Once a reload is applied, Nerve writes this release's values into a
  `system.yaml` that still holds what an earlier release wrote for a built-in
  job (see [After a Nerve update](#after-a-nerve-update)). A reload that is
  refused changes no file.

## Job Definition

```yaml
# <workspace>/config/cron/jobs.yaml (or system.yaml — same format)
jobs:
  - id: morning-briefing
    schedule: "30 11 * * *"        # 11:30 AM daily
    prompt: "Give me a morning briefing..."
    description: "Daily morning summary"
    model: claude-sonnet-5-6       # Optional model override
    target: telegram               # Delivery channel
    session_mode: isolated         # "isolated", "persistent", or "main"
    enabled: true

  - id: system-monitor
    schedule: "30m"                  # Every 30 minutes
    prompt: "Check system health and report changes since your last check."
    session_mode: persistent         # Keeps context across runs
    context_rotate_hours: 48         # Fresh context every 48h
    enabled: true

  - id: task-reminder
    schedule: "0 */2 * * *"        # Every 2 hours
    prompt: "Check for overdue tasks..."
    target: telegram
    enabled: true

  - id: repo-watch-nerve
    schedule: "1h"
    prompt_file: prompts/repo-watch.md   # Relative to this YAML's directory
    enabled: true

  - id: repo-watch-other
    schedule: "1h"
    prompt_file: prompts/repo-watch.md   # Same prompt, shared between jobs
    enabled: true

  - id: second-opinion
    schedule: "0 6 * * *"
    prompt: "Review the changes merged yesterday..."
    backend: codex                   # This job's sessions run on Codex
    model: gpt-5.6-sol               # Optional: a model of that backend
    enabled: true
```

### Prompt Files

Instead of an inline `prompt`, a job can point at a file with `prompt_file`.
This keeps long prompts out of the YAML and lets multiple jobs share one
prompt definition.

- Relative paths resolve against the directory of the YAML file the job was
  loaded from (e.g. `prompts/repo-watch.md` next to `jobs.yaml` →
  `<workspace>/config/cron/prompts/repo-watch.md`). Absolute paths and `~` work too.
- The file is read fresh on **every run** — edits take effect on the next
  trigger without a restart.
- If both `prompt` and `prompt_file` are set, the file wins; the inline
  prompt is used as a fallback when the file can't be read.
- A job must define at least one of `prompt` / `prompt_file` / `workflow`.

### Backend of a job

A job runs on the cron backend of the config: `agent.cron_backend`, else
`agent.backend` (see [Agent Backends](config.md#agent-backends-claude--codex--antigravity)).
`backend` puts one job on another backend, so that one instance can run some
jobs on Claude and others on Codex or Antigravity.

- Values: `claude`, `codex`, `antigravity`. A job with another value is
  refused at load, and `nerve config validate` reports it. YAML reads `no`
  and `off` as false, which is refused too.
- `model` is then a model of that backend. Without `model`, the job runs that
  backend's cron model (`agent.cron_model`; `codex.cron_model`, else
  `codex.model`; `antigravity.cron_model`, else `antigravity.model`).
- On an instance whose cron backend is Codex or Antigravity,
  `agent.cron_model` is a model of that backend. A job there that names
  `claude` needs its own `model`.
- The backend must work on the instance (for Codex, `nerve codex doctor`
  shows it). At load, Nerve checks a backend's settings only when the config
  selects that backend. A job that names another backend finds a fault in its
  settings at its first run, which fails with the backend's error.
- A session never changes its backend. A persistent job whose backend
  changes starts a new chat at its next run. That is its `backend`, or
  `agent.cron_backend` for a job without one, so removing `backend` also
  starts a new chat unless it named the cron backend. The old chat stays as
  it is, as after a context rotation.
- A workflow job takes no `backend`: its `engine` selects the backend.

### MCP servers of a job

A job's sessions get every enabled MCP server, unless the job has one of two
keys:

```yaml
jobs:
  - id: inbox-digest
    schedule: "0 9 * * *"
    prompt: "Summarize my inbox."
    mcp_exclude: [chrome]     # all except these, also the servers added later

  - id: notion-report
    schedule: "0 18 * * 5"
    prompt: "Write the weekly report."
    mcp_only: [notion]        # these and no other; [] is none
```

- The names are those of `mcp_servers` in the config, or of the MCP gateway's
  catalog in external mode. A name that is no server has no effect in
  `mcp_exclude`, and gives nothing in `mcp_only`.
- Nerve's own server, `nerve`, always stays. `mcp_exclude` cannot name it.
- A job with both keys, or with a value that is not a list of names (also a
  bare `mcp_only:`), is refused at load: it must not run with the servers that
  the file wants to keep from it. When such an entry of `jobs.yaml` has the id
  of a built-in job of `system.yaml`, the built-in job does not run either.
- The choice holds for the whole session: also when a person continues the
  chat of a run, in a fork of it, and in the sessions that the run starts with
  `session_create`. A [workflow run](workflow-runs.md) or review loop that the
  run starts gets every server.
- A persistent job's session follows a changed choice from its next run.
- The servers of Claude Code plugins can be chosen too (`plugin_<plugin>_<server>`).
  The model still sees their tools, and Nerve refuses the calls.
- On Codex the choice also covers the servers of Codex's own `config.toml`, and
  `mcp_only` turns off the connectors of the ChatGPT account and the plugins
  (with Ultracode on, plugins stay). Ultracode workers get the same: a worker
  of a limited session does not start while Nerve does not know which servers
  of `config.toml` to turn off for it.
- Run gates do not follow the choice: a `clickhouse_query` gate reads its server
  itself.
- A workflow job takes neither key, nor `tools_only` or `mcp_tools_exclude`.

The choice limits the tools that the agent is offered. It is no sandbox: a job
that can run shell commands can still reach a server that listens on the
network. `tools_only` takes the shell away.

The [Cron page](#the-mcp-servers-of-a-job-on-the-cron-page) has a switch for each
server.

### Turning off single tools of a server

A server that a job needs can have a tool that the job must not have: a browser
server's tool that runs code on the machine of the browser, a mail server's tool
that sends mail. `mcp_tools_exclude` names such tools, by server:

```yaml
jobs:
  - id: flat-search
    schedule: "0 * * * *"
    prompt_file: prompts/flat-search.md
    mcp_only: [chrome]
    mcp_tools_exclude:
      chrome: [browser_run_code_unsafe, browser_file_upload]
```

- The names are the server's own (`browser_click`), not the runtime's
  (`mcp__chrome__browser_click`). A name that the server does not have does
  nothing.
- The model is not offered these tools, and a call of one is refused. On
  Claude they are disallowed and the PreToolUse hook refuses them; Codex and
  Antigravity get them as the server's `disabled_tools`, and Antigravity's
  pre-tool hook refuses them too. Ultracode workers get the same entries.
- A server that the job does not get has nothing to turn off: an entry for
  it does nothing.
- It cannot name `nerve`: `tools_only` limits Nerve's own tools.
- On Codex it covers the servers of Nerve's config, not those of Codex's own
  `config.toml`: keep such a server from the job with `mcp_only` or
  `mcp_exclude`.
- A value that is not a map of server names to lists of tool names is refused
  at load, as for the other keys, and so is a key that names `nerve`.
- It holds as long as the choice of servers does: in the continued chat, in a
  fork, in sessions that the run starts. A chat with a person can get the same:
  see [Tools of a chat](web-ui.md#tools-of-a-chat).

On the Cron page, a server whose switch is on has a list of the tools that are
off, and a field that searches the server's tools and turns the one you pick off
(`GET /api/cron/mcp-servers/{name}/tools`). Nerve asks the server for its tools
when the field opens: a `stdio` server's command runs for the time of the
request. When the server cannot be reached, a name can still be typed in.

### Limiting a job to a few tools

`mcp_only` says nothing about the terminal, files, the web and Nerve's own
tools. `tools_only` names the ones of these that the job gets, and no other:

```yaml
jobs:
  - id: mail-check
    schedule: "0 9 * * *"
    prompt: "Read the new mail and send me a short summary with notify."
    mcp_only: [mail]
    tools_only: [notify]
```

- Use it for a job that reads text from strangers, such as mail: an instruction
  hidden in a message then finds no shell, file or web tool to use.
- A name is a built-in tool of Claude Code (`Read`, `WebFetch`, ...) or a tool
  of Nerve (`notify`, `task_create`, ...). `[]` is none. Name `notify`, or the
  job cannot send its result. A name that is no tool has no effect.
- It does not limit the MCP servers: use `mcp_only` for them, and give a server
  no more rights than the job needs. A mail server that can send mail can carry
  data out.
- Such a session gets no Claude Code plugins and no skills. Its system prompt
  still holds the identity and memory files of the workspace.
- It works on every backend, with the names of Claude Code. Antigravity has
  `Bash`, `Read`, `Write`, `Edit`, `WebFetch` and `WebSearch`. Codex has `Bash`
  and `WebSearch`: it reads and edits files through its shell, so `Read` or
  `Edit` alone gives nothing there, and `Bash` gives them all.
- Without `Bash`, a Codex session has no environment to run anything in, and
  Codex itself refuses commands, patches and local images. The model can still
  be offered tools that reach nothing outside the session, such as its
  sub-agents, which have the same limits.
- It holds as long as the choice of MCP servers does: also in the continued
  chat, in a fork of it, and in sessions that the run starts. A bare
  `tools_only:` is refused.
- A chat with a person can get the same limits: see
  [Tools of a chat](web-ui.md#tools-of-a-chat).

On the Cron page, **Strict: no other tools** writes `tools_only: [notify]`.
Under the switch, the tools of the list are chips: the × of one takes it off,
and **Add a tool** searches the tools that `tools_only` can name, by name and
by what they do (`GET /api/cron/tools`), and adds the one you pick. Each line
shows when the pointer is on the tool. Each change rewrites `tools_only` and
holds from the next run. Without `notify`, the sheet says that the job cannot
send its result. A name in the file that the field does not offer shows as
**not listed**: the job still gets a tool of the runtime by that name (on
Claude, `Monitor` for example, which runs shell commands), and a name that is
no tool does nothing.

The field offers the built-in tools that make sense in a limited session
(`Bash`, `Read`, `Write`, `Edit`, `NotebookEdit`, `WebFetch`, `WebSearch`,
`Agent`, `ToolSearch`), with the backends that have each, and the tools of
Nerve that the configuration serves. A name typed into the file by hand
can be any other tool of the runtime.

## Job Fields

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `id` | string | yes | Unique job identifier. `cleanup`, `wakeup_sweep` and anything starting with `source:` are **reserved by the daemon** — a job using one is skipped (with a warning naming it in the daemon log) and never scheduled, so rename it |
| `schedule` | string | yes | Crontab expression or interval (`2h`, `30m`, `1h30m`, `0.5h`) — see [Interval syntax](#interval-syntax). A 5-field crontab with an out-of-range field (`99 * * * *`) is **rejected**, never reinterpreted as an interval — reload returns `400` and startup skips that one job with an error in the daemon log. Anything that names no usable interval (`hourly`, `@daily`, `1h junk`, or a zero like `0h`) silently becomes a 2-hour interval at run time; `nerve config validate` fails on both, which is the only warning you get about the second |
| `prompt` | string | yes* | Message sent to the agent |
| `prompt_file` | string | yes* | Path to a file containing the prompt (relative to the YAML's directory). Read fresh each run; shareable between jobs. *One of `prompt`/`prompt_file` is required |
| `description` | string | no | Human-readable description |
| `model` | string | no | Override model (default: `agent.cron_model`; for a job with `backend`, that backend's cron model) |
| `backend` | string | no | Agent backend of the job's sessions: `claude`, `codex` or `antigravity` (default: `agent.cron_backend`). See [Backend of a job](#backend-of-a-job) |
| `cache_ttl` | string | no | Prompt-cache TTL override for this job's sessions: `5m`, `1h`, or `auto` (default: `agent.cache_ttl`). Sparse-schedule persistent jobs benefit from `1h` — see `nerve/agent/cache_policy.py` |
| `context_window` | string or int | no | Context window of this job's Claude sessions: how full the context gets before the CLI compacts the conversation, as `400k`, `1M` or a number of tokens from `100000` (default: `agent.context_window`, else the CLI's own choice). It comes before a size picked in the session's chat. The session of a persistent job follows a changed value from its next run. `nerve config validate` reports a value that is no size; a run logs it and uses the default |
| `mcp_only` | list | no | The MCP servers the job's sessions get, and no other; `[]` is none. See [MCP servers of a job](#mcp-servers-of-a-job) |
| `mcp_exclude` | list | no | The MCP servers the job's sessions do not get. Not together with `mcp_only` |
| `tools_only` | list | no | The built-in tools and the tools of Nerve that the job's sessions get, and no other. See [Limiting a job to a few tools](#limiting-a-job-to-a-few-tools) |
| `mcp_tools_exclude` | map | no | Single tools of MCP servers that the job's sessions do not get, by server: `{chrome: [browser_run_code_unsafe]}`. See [Turning off single tools of a server](#turning-off-single-tools-of-a-server) |
| `target` | string | no | Delivery channel (default: `telegram`) |
| `session_mode` | string | no | `isolated` (new session per run), `persistent` (reuse context), or `main` |
| `context_rotate_hours` | int | no | Hours before a persistent job rotates to a fresh chat (default: 24, 0 = never). The old chat is preserved |
| `context_rotate_at` | string | no | Time of day to rotate (e.g. `"04:00"`, in the configured timezone). Overrides the hours-based rotation |
| `reminder_mode` | bool | no | Persistent only: send short reminder instead of full prompt on subsequent runs (default: false) |
| `catchup` | bool | no | Fire once if the job missed a run while the server was down (on startup) or while the machine was paused (on resume — see [After a pause](#after-a-pause-sleep-suspend-snapshot-restore)) (default: true) |
| `enabled` | bool | no | Whether the job is active (default: true) |
| `lock` | bool | no | Serialize this job's runs inside the daemon: a web-triggered run waits for the previous one to finish, and so does a scheduled fire that comes while a run for delivered source records goes on (see [Runs on delivery](#runs-on-delivery)). Any other overlapping scheduled fire or catch-up run is skipped either way, and `nerve cron <id>` runs outside the lock (default: false) |
| `run_if` | list | no | Run gates — preconditions that must all hold for the job to fire. See [Run Gates](#run-gates) |
| `workflow` | map | yes* | Launch a budget-capped [workflow run](workflow-runs.md) instead of a prompt: `{engine, prompt, budget_usd[, title, model, effort, cwd]}`. Takes precedence over `prompt`/`prompt_file`; the cron job only launches the run (fire-and-forget) — the run notifies on its own |

### Interval syntax

A `schedule` that isn't a 5-field crontab is read as an interval: a run of
`<number><unit>` tokens, where the unit is `h`, `m` or `s`. Tokens add up, and
fractions are allowed.

| Schedule | Interval |
|----------|----------|
| `4h` | 4 hours |
| `30m` | 30 minutes |
| `90s` | 90 seconds |
| `1h30m` | 90 minutes (`1h 30m` works too) |
| `0.5h` | 30 minutes |
| `10.5m` | 10 minutes 30 seconds |

A fractional interval is rounded to the nearest whole second (`1.333m` → 80s).

Anything that isn't a whole string of such tokens is **not an interval** and
silently falls back to **every 2 hours** — `hourly`, `@daily`, `4x`, `1h junk`,
and a zero interval (`0h`, or a fraction that rounds down to zero seconds), which
would otherwise mean "fire as fast as you can". The daemon keeps running on a
conservative cadence rather than refusing to start over one mistyped field, so a
job firing every 2 hours when you asked for something else means the schedule
string didn't parse.

## Run Gates

A **run gate** is a precondition evaluated right before a job fires. It answers
one question: *should this cron run right now?* Gates let a job stay idle until
there is actually something to do — no agent session is spawned (and nothing is
logged beyond a skip line) when a gate is unsatisfied.

Declare gates with the `run_if` key — a list of gate specs. **All gates must be
satisfied (logical AND)** for the job to run:

```yaml
jobs:
  - id: task-planner
    schedule: "0 */4 * * *"
    prompt: "Review open tasks and propose plans..."
    run_if:
      - type: tasks            # only when there's something to plan
        status: pending
```

When multiple gates are listed, the job runs only if every one passes:

```yaml
  - id: triage
    schedule: "30m"
    prompt: "Triage incoming work..."
    run_if:
      - type: tasks            # there is an open task AND
        status: pending
      - type: messages         # a source has unread mail
        sources: [gmail, github]
```

Gates are **fail-open while checking**: if a gate raises during evaluation (e.g.
a transient DB issue), the run proceeds rather than being skipped — an occasional
wasted run beats a cron that silently never fires. `clickhouse_query` is the
exception: a failed check skips the run, and a series of them is reported (see
[`clickhouse_query`](#clickhouse_query)).

A run that a person starts (**Run now**, `nerve cron <id>`, the trigger API) is
checked like a scheduled one, with two exceptions: an
[`agent_activity`](#agent_activity) gate and a
[`plans_in_review`](#plans_in_review) gate are not checked for it.

A gate that can't be *built* is a different matter and is **refused**. If a
`run_if` entry names a type nothing provides — a typo, or a gate plugin that was
deleted or fails to import — the job does not load: reload returns `400` naming
it, and at startup the daemon logs an error and comes up without that job. The
alternative would be to drop the gate and run the job anyway, which turns "only
when this holds" into "every time" — a precondition removed by accident is not a
precondition.

### Gate types

#### `tasks`

Satisfied when enough tasks match a status/tag filter. The canonical use is
"only run the planner when there is something to plan."

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `status` | string \| list \| `"all"` | omitted = any **open** (non-done) task | Status name(s) to count. A list counts across all of them; `"all"` counts every task regardless of status |
| `tag` | string | — | Optional tag filter |
| `min_count` | int | 1 | Minimum number of matching tasks required to run |

```yaml
run_if:
  - type: tasks
    status: [pending, in_progress]   # any of these statuses
    tag: backend                     # ...tagged "backend"
    min_count: 3                     # ...and at least 3 of them
```

#### `messages`

Satisfied when the sync sources feeding a consumer have unread messages
(compares each source's max ingested rowid against the consumer cursor; never
advances it).

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `sources` | list | *(any source)* | Source names to check (e.g. `gmail`, `github`). **Omit** to fire when *any* source the consumer already tracks has unread messages — handy for a shared/default inbox job that shouldn't hard-code the connected sources. |
| `consumer` | string | `inbox` | Consumer cursor name used for the unread check |

```yaml
run_if:
  - type: messages
    sources: [gmail, github]   # omit `sources` entirely for "any source"
    consumer: inbox
```

A job that should run when a branch has new commits needs nothing more than
this gate. Let the [repository watch](sources.md#new-commits-on-a-branch)
report the branch's commits, and gate the job on that source's unread records:

```yaml
# config.yaml
sync:
  github_repos:
    enabled: true
    repos: [acme/widgets]
    types: [commit]
    branches:
      acme/widgets: [main]
```

```yaml
jobs:
  - id: on-new-commits
    schedule: "*/10 * * * *"
    prompt: >
      Read the new records with poll_source(source="github_repos",
      consumer="on-new-commits"). Each one lists the new commits of a branch.
      Then ...
    run_if:
      - type: messages
        sources: [github_repos]
        consumer: on-new-commits
```

The job stays idle while the branch does not move. The watch reports one
record per branch however many commits arrive, so one push starts one run,
and reading the records with `poll_source` under the gate's `consumer` marks
them read. The gate looks at the source as a whole: when the watch also
reports pull requests or issues, those records satisfy it too.

Without `sources`, the gate checks the sources on which the consumer has a
cursor. A consumer that reads every source with `poll_all_sources` gets a cursor
on a new source before the source's first run, so the gate sees the first records
of the new source (see [sources.md](sources.md)). A consumer that reads only some
sources with `poll_source` does not get one. For such a job, name its sources in
`sources`.

Checking the gate keeps the consumer's cursors from expiring: each check renews
the TTL (`sync.consumer_cursor_ttl_days`) of the live cursors it reads. A cursor
expires when nothing reads it for that long, and an expired cursor starts again at
the source's newest message. So without the renewal, a source that stayed quiet
for a few days would lose its first new message to the restart. A cursor that has
already expired still starts again at the newest message, as a new one does.

For a job on the schedule whose gate names its sources, that start does not
cost the next record. Before a source stores records, Nerve makes the job's
cursor on it live: it starts a missing or expired cursor at the source's
newest message, and it renews a live one. So a record is unread for a job that
was on the schedule when the record was stored. That holds for the first record
after the job was added or switched on, and for the first one after a quiet
spell in which the cursor expired: on a platform that parks an idle machine,
nothing checks the gate in such a spell. Otherwise the check of the run that
the record's delivery starts would start the cursor past the record (see
[Runs on delivery](#runs-on-delivery)). What a source stored before stays read.
`nerve sync` on the command line runs a source outside the gateway and does not
do this: for its records, the gate's own checks decide as before.

> **Legacy shorthand.** The older `skip_when_idle: [<sources>]` /
> `idle_consumer: <name>` fields still work — they are translated into an
> equivalent `messages` gate at load time. Prefer `run_if` for new jobs.

#### `agent_activity`

Satisfied when the agent has worked since the job last ran. It is for a job
that looks after the agent's own work, such as a memory check or a search for
repeated workflows: while the agent has done nothing, the job has nothing to do.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `ignore_jobs` | list | — | Ids of cron jobs whose runs do not count as work. A single id may be written as a string. A bare `ignore_jobs:` means unset; any other value is refused |
| `overlap_hours` | number | 0 | Also count the work of this many hours before the job's last run (see below). From 0 to 8784 |

```yaml
run_if:
  - type: agent_activity
    ignore_jobs: [weekly-cleanup]
```

The agent has worked when one of these happened since the job's last
successful run started:

- A turn ended and reported its usage, whatever started it: a chat, a message
  from a channel, a wakeup, a hook, another cron job, a workflow run.
- A message was stored in a session. A turn that somebody asked for stores
  what it was asked when it starts, so it counts from then on, also when it is
  stopped or fails. So does a conversation that Nerve takes in from an external
  agent. A turn that the agent starts for itself (a wakeup, a continuation
  after background work) stores its messages without moving the session's
  time, so it counts when it ends and reports its usage. If it fails before
  that, it can leave no record.

A job that has not succeeded yet runs as soon as there is any work at all. A
run that failed does not move the start of the window, so the job runs again
at its next time. After a catch-up, the window starts at the moment that the
catch-up asked about (see below), not when it started: what was recorded in
between did not start it, and counts for the next run.

Not counted:

- The job's own runs, so a run is never the reason for the next one. The
  sessions of a job are `cron:<job>`, `cron:<job>:<run id>`, and the sessions
  of the workflow runs that the job or one of those sessions started, the legs
  of a review loop included. What a person writes in the job's own chat is in
  such a session too.
- The runs of the jobs in `ignore_jobs`.
- The runs of every other job that has this gate. Such a job runs only because
  the agent worked, so its run is not work of its own. Two jobs with the gate
  therefore never start each other, and need not name each other.
- Work that leaves neither a turn nor a message: a memory written through the
  MCP endpoint or on the Memory page, for example.
- Work in a session that was deleted since: its records go with it.
- For a catch-up, what was recorded after the moment it asks about:
  [after a pause](#after-a-pause-sleep-suspend-snapshot-restore), the time the
  run came due; at startup, the start of the catch-up. The message that wakes a
  parked machine is work for the job's next scheduled time. It does not start a
  run that came due while nothing had happened.

`overlap_hours` is for a job that looks at a fixed period before its run, and
not at everything since its last run. `memory-maintenance` under memU reviews
the records of the day before the run, so what the agent did in the hours
before a run is not in that run's day yet. With `overlap_hours: 24` that work
counts again for the next run: a daily job runs at its next two scheduled times
after the agent's last work, and then waits.

The gate estimates whether a run is worth it. It does not say whether the job
has anything to act on, as `tasks` and `messages` do. So a run that a person
starts (**Run now**, `nerve cron <id>`, `POST /api/cron/jobs/{job_id}/trigger`)
is not checked by this gate: the person may know of work that it cannot see.
The other gates of the job are checked as usual, except
[`plans_in_review`](#plans_in_review), which estimates in the same way.

#### `plans_in_review`

Satisfied while fewer than a number of the job's own proposals wait for review.
It is for a job that proposes a plan on each run, for a person who decides on
each one. While that person does not get to them, another proposal only adds to
the pile, so the job waits until some are decided.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `below` | int | 3 | The job runs only while fewer than this many of its proposals wait for review. A whole number, 1 or more. A bare `below:` means unset; any other value is refused |

```yaml
run_if:
  - type: plans_in_review
    below: 3      # the job does not run while 3 or more wait
```

A proposal is a task with a plan in review: a plan that was proposed and is
neither approved nor declined yet (the status `pending`). A plan that the
reviewer sent back for a revision still waits, and so does the revision.

Only the job's own proposals count:

- A plan is the job's when one of the job's sessions proposed it. The sessions
  of a job are the ones [`agent_activity`](#agent_activity) leaves out for it:
  `cron:<job>`, `cron:<job>:<run id>`, and the sessions of the workflow runs
  that the job or one of those sessions started, the legs of a review loop
  included. A plan keeps the id of its session, so it stays the job's after
  that session is deleted.
- A revision counts with the plan it replaces, whichever session wrote it: the
  job's own, the planner session that takes the revision when the job's
  session was deleted, or a chat.
- A plan that a chat or another job proposed does not count, so the plans of
  other work never stop the job. Neither does a plan that somebody else
  proposes for a task after the job's proposal for it was decided.

A proposal leaves review when its plan is approved or declined, or when its task
is closed: the plan is then closed with the task, undecided, and is in review
again if a person reopens the task (see [Closing the task](plans.md#closing-the-task)).
Time does not take it out. So the gate counts what the Plans page shows a person
to decide. A job whose proposals nobody looks at stops at `below` of them, and
runs again once enough have left review.

While the job waits, the Cron page shows its next run as "Will skip". The reason
it gives is the first gate of the job that is not satisfied, so list this gate
first to have it named. The Plans page lists the newest 100 plans in review; an
older one is on the page of its task.

Like `agent_activity`, the gate estimates whether a run is worth it. So a run
that a person starts is not checked by it.

#### `github_pr_activity`

Satisfied when something actionable changed on an author's open PRs: a merge or
close (`state`), a new commit (`headRefOid`), a review verdict
(`reviewDecision`), a CI transition (`statusCheckRollup`), or a human
comment/review. Those fields are fingerprinted via `gh` and the job fires only
when the fingerprint moves, so an expensive PR-monitor job can stay idle for the
whole life of an open PR while nothing actually happens on it.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `author` | string | — (required) | GitHub login whose open PRs to watch. Also ignored as a comment/review actor, so the job's own replies don't wake it |
| `force_run_after_hours` | number | 8 | Fire regardless if this long has elapsed since the last run; `0` disables the safety net |
| `ignore_actors` | list | — | Logins whose comments/reviews don't count as activity, for chatty bots that would otherwise wake the job on every push. Matching is case-insensitive and a trailing `[bot]` is ignored, so `codecov` also covers `codecov[bot]`. A bare `ignore_actors:` means unset; any other non-list value, or an empty login, is refused rather than read as an empty list |

```yaml
run_if:
  - type: tasks                  # cheap DB check first...
    status: in_progress
    tag: pr-open
  - type: github_pr_activity     # ...then the network check
    author: my-bot
    force_run_after_hours: 8
    ignore_actors: [codecov, sonarqubecloud]
```

Two behaviours worth knowing. Any `gh` failure fails **open** — the job fires —
so a transient error can never strand a PR. And `ignore_actors` is a denylist
rather than bot autodetection, because bots are not reliably identifiable here:
`author.is_bot` is `null` inside `gh`'s comment payloads and GraphQL strips the
`[bot]` login suffix, while `authorAssociation` reports real maintainers as
`CONTRIBUTOR` — the same value as some review bots. A denylist fails in the safe
direction: an unlisted bot costs one extra wake, whereas a wrong autodetect
would silently drop human feedback.

With `sync.github.mode: hosted` the gate always passes and runs no `gh`: the
channel gateway watches the agent's own open pull requests (`sync.github.pr_watch`)
and delivers a `github_pr_activity` record for each change. A record does not
start a job by itself. It starts a job gated on `messages` with
`sources: [github]`, as [Runs on delivery](#runs-on-delivery) describes, so gate
pull request monitors that way. A job gated on `github_pr_activity` alone is
never started by a delivery, and since the gate always passes, it runs, in full,
on every scheduled tick; `nerve doctor` names the jobs that still use this gate.

#### `clickhouse_query`

Satisfied when a ClickHouse query gives a true first value. The gate calls a
query tool of an MCP server, by default `run_select_query` of the
[ClickHouse Cloud remote MCP server](https://clickhouse.com/docs/products/cloud/features/ai-ml/mcp/remote-mcp).
The SQL holds the condition. The gate reads only the first value of the first
row, and the run's prompt gets all rows, so put the condition in the first
column and the data the agent needs in the next columns.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `server` | string | (required) | The MCP server, by name. Local mode: an `http` entry of `mcp_servers`. External mode: a server of the MCP gateway's catalog |
| `query` | string | (required) | The SQL. The ClickHouse Cloud server runs SELECT queries only |
| `service_id` | string | none | Sent as the `serviceId` argument. The ClickHouse Cloud server needs it; the open-source `mcp-clickhouse` server takes no such argument |
| `tool` | string | `run_select_query` | The tool to call. It gets the arguments `query` and, when `service_id` is set, `serviceId`. The open-source `mcp-clickhouse` server (0.7) names its query tool `run_query` |
| `cooldown_minutes` | number | 360 | While the value stays true, the time from one run to the next. `0` runs on each check with a true value |
| `max_rows` | int | 50 | Rows that the run's prompt gets, at most 500. `0` gives the prompt nothing |
| `timeout_seconds` | number | 30 | Time limit for the whole call, at most 120 |
| `notify_after_failures` | int | 3 | The failed check in a row that sends the "run gate check failed" notice. `0` sends no notice |

```yaml
run_if:
  - type: clickhouse_query
    server: clickhouse
    service_id: 00000000-0000-0000-0000-000000000000
    query: >
      SELECT count() > 100 AS spike, count() AS errors, max(ts) AS last_error
      FROM logs.errors WHERE ts > now() - INTERVAL 10 MINUTE
    cooldown_minutes: 120
```

**The first value.** True: `true`, a number other than 0, `"true"`, and a
numeric string other than 0 (ClickHouse writes 64-bit integers in JSON as
strings). False: no rows, `NULL`, `false`, 0, `""` and `"false"`. Any other
value, for example text, is an error.

**Cooldown.** The gate passes when the value is true and either the check
before found it false, or the last run that the gate let through started
`cooldown_minutes` ago or more. Thus a run starts as soon as the value becomes
true, and while the value stays true, once for each cooldown. The gate keeps
its state in `~/.nerve/cache`, one file for each job and query. It records a
run only when the run starts: if a later gate in `run_if` skips the run, or
`lock` skips the launch of a workflow run, the next check passes again. Put
this gate last in `run_if`, after the cheap gates, so that the query runs only
when the other gates pass.

**A failed check skips the run.** This gate is not fail-open. An unknown or
disabled server, a call that fails or times out, a tool that refuses the query,
a result that the gate cannot read, or a first value that is not true or false:
the gate logs a warning and the run is skipped. A ClickHouse Cloud service that
sleeps, or an API key that expired, does not start a session on each tick. The
ClickHouse Cloud server gives a failed query as a normal result,
`{"result": {"status": "error", "message": ...}}`, and the warning names its
message, for example `Forbidden. Service does not allow MCP calls` for a
service where MCP is off.

**A series of failed checks is reported.** The gate counts the failed checks
in a row. The check that fails for the `notify_after_failures`-th time in a row
(default 3) sends the notice "Cron job `<id>`: run gate check failed" (high),
with the last error. The checks that fail after it send nothing more. The
first check that works after the notice sends "Cron job `<id>`: run gate check
works again" (low), whether the value is true or false. A second series of
failures sends its own pair. One failed check is usual and sends nothing: a
check that wakes an idle ClickHouse Cloud service fails once. A gate check is
not a run: the notices write no row to the job's run history, and the job's
run status and its run notices ("Cron job `<id>` failed", "works again") stay
as its runs left them.

**The prompt.** When the gate passes, the run's prompt gets a block after the
job's prompt: the query, the time of the check, and up to `max_rows` rows as
JSON lines, at most 8 KB. The block says that the rows are data and not
instructions. Table content is text that anyone who writes to the table can
set, so do not give a gated job more tools than its task needs.

**Server setup, local mode.** Add the server to `mcp_servers`, with the API key
in `config.local.yaml`. The ClickHouse Cloud server takes the key ID and the
key secret as HTTP Basic authentication:

```yaml
# config.local.yaml
mcp_servers:
  clickhouse:
    type: http
    url: https://mcp.clickhouse.cloud/mcp
    headers:
      Authorization: "Basic <base64 of key_id:key_secret>"
```

The service needs MCP turned on, and for an API key, a Query API endpoint that
includes the key. Sessions get the same server, so the agent can run more
queries.

**Server setup, external mode.** Add the ClickHouse Cloud server to the agent
in the control plane console. The gate calls it through the MCP gateway, which
holds the key and applies the agent's policy. `server` is the server's id in
the catalog.

**Costs.** Each check is a query on the service. A check on an idle ClickHouse
Cloud service wakes it, and that check fails with a request to try again, so
its run is skipped; the next check runs the query. A short schedule thus keeps
the service from going to sleep. A stopped service is not started. The
schedule shows each tick as a run, because a forecast cannot run the query
(see [Forecasts](#forecasts)).

### Forecasts

A gate can also say ahead of time what it will decide. `forecast(ctx, at)`
answers "would this gate let the job run at `at`?" from what is known now. Nerve
asks it to show what each job's next run will do (`GET /api/cron/schedule`,
`nerve cron next`, and the next run on the Cron page), and to work out
when the instance next has work of its own (see [What runs next](#what-runs-next)).
The gate is still checked for real when the run comes; a forecast only predicts
that check.

- A forecast has no side effects and never reaches the network: it may be asked
  often.
- By default a gate forecasts by evaluating itself now. For a gate over local
  state that answer holds until something changes the state: mostly work the
  instance schedules itself, after which the forecast is read afresh, but also a
  task created or moved from a chat, the web UI or the API, which is only seen
  the next time the schedule is read (see [What runs next](#what-runs-next)).
  `tasks`, `agent_activity` and `plans_in_review` forecast this way: what
  `agent_activity` reads changes when the agent works or the job runs, and
  Nerve reads the forecast afresh after a turn and after a run. Other work,
  such as a conversation taken in from an external agent, is seen at the
  next read. What `plans_in_review` counts changes when the job proposes a
  plan, in a run, and when a plan leaves review or comes back: an approval
  starts a turn, and a plan declined on the Plans page, or a task closed or
  reopened on the Tasks page, is seen at the next read.
  `messages` reads the consumer's cursors
  without starting one, and takes a cursor that will have expired by `at` as
  expired, since the check will find it so then.
- `github_pr_activity` always forecasts a run: whether a PR moved is only known
  by polling GitHub, which a forecast must not do. So does `clickhouse_query`,
  for the same reason.
- A gate whose answer changes with elapsed time — an age threshold, a cooldown —
  overrides `forecast` and reasons about `at`. So does a gate whose check writes
  anything.

A forecast that raises counts as the run going ahead, just as a check that
raises lets the run proceed. Forecasts are read often, so a job whose forecast
keeps raising is logged as a warning once every 10 minutes, and at DEBUG in
between.

### Adding a built-in gate type

Built-in gates live in `nerve/cron/gates.py`. To add one: subclass `CronGate`,
set its `type`, implement `is_satisfied`, `describe`, and `from_config` (and
`forecast`, when evaluating the gate now is not a side-effect-free, offline
answer for a later run — see [Forecasts](#forecasts)), then register the class
in `GATE_REGISTRY`. It becomes usable from `run_if` immediately. This is the
right path for gates that ship with Nerve.

### Custom gate plugins (drop-in)

To add your **own** gate without editing core source, drop a `.py` file into
the gate-plugins directory — `<workspace>/config/cron/gates/` by default (overridable via
the `cron.gate_plugins_dir` config key). On daemon startup Nerve imports each
file and registers every `CronGate` subclass it defines with a non-empty
`type`. After that, `run_if` can reference your gate by `type` exactly like a
built-in. Because this never touches `nerve/cron/gates.py`, your custom gates
don't conflict when you pull Nerve upstream.

```python
# <workspace>/config/cron/gates/stale_tasks.py
from datetime import datetime

from nerve.cron.gates import CronGate, GateContext


class StaleTasksGate(CronGate):
    type = "stale_tasks"

    def __init__(self, min_age_minutes: int = 30):
        self.min_age_minutes = min_age_minutes

    async def is_satisfied(self, ctx: GateContext) -> bool:
        # ctx exposes job_id, db, jobs and as_of (see the note below).
        ...

    async def forecast(self, ctx: GateContext, at: datetime) -> bool:
        # Tasks age: one too young now may be old enough at `at`.
        ...

    def describe(self) -> str:
        return f"stale tasks older than {self.min_age_minutes}m"

    @classmethod
    def from_config(cls, spec: dict) -> "StaleTasksGate":
        return cls(min_age_minutes=int(spec.get("min_age_minutes", 30)))
```

```yaml
# <workspace>/config/cron/jobs.yaml — reference it like any built-in gate
run_if:
  - type: stale_tasks
    min_age_minutes: 60
```

A gate must implement the same three methods as a built-in (`is_satisfied`,
`describe`, `from_config`).

A gate that reads the records of sync sources can say which, with
`reads_source(source)`. A hosted source asks it: while no gate of an enabled
job reads a source, the records of that source need not wake a parked machine
(see [Hosted GitHub source](sources.md#hosted-github-source)). A gate that
does not define it counts as reading every source, and so does one whose
`reads_source` raises, so its job is never left without a record; define it
to return `False`, or `True` only for the sources the gate reads, and the
machine is no longer woken for the others on the gate's account.

> **A gate that does not define `forecast` has its check run on every schedule
> read.** The inherited `forecast` calls `is_satisfied` there and then, and
> Nerve asks for forecasts on every Cron page load, every `nerve cron next` and
> every `GET /api/cron/schedule` (see [Forecasts](#forecasts)). Either keep
> `is_satisfied` free of side effects — it writes nothing (no fingerprint it
> saves, no cursor it moves), never reaches the network, and is cheap — or
> override `forecast`, as the example does. A check that uses up what it finds
> would otherwise have it used up by a page load, and the run that comes later
> would skip. Override it too when the answer depends on elapsed time. Nerve
> logs a warning when it loads a plugin gate that keeps the inherited
> `forecast`.

**Rules** (a bad plugin never crashes the daemon — though it does cost the jobs
that name its gate, see below):

- Files whose name starts with `_` (and `__pycache__`) are ignored.
- A plugin whose `type` collides with an already-registered gate is skipped
  with a warning: a **built-in always wins**, and among two plugins the **first
  loaded (filename-sorted) wins**.
- Any import error in a plugin file is logged (naming the file) and that file
  is skipped; the rest still load.
- **Hot-reloadable:** `POST /api/cron/reload` re-reads the directory from
  scratch, so an added, edited, deleted or renamed plugin takes effect without a
  daemon restart. Built-in gates are never dropped.
- A plugin that stops registering its gate — deleted, renamed, or newly failing
  to import — takes the jobs that name that gate with it: the reload is refused
  with a `400`, and the running schedule is left as it was. Restore the file (or
  remove the `run_if` entry) and reload again. Deleting a plugin is not a way to
  switch a gate off; it stops those jobs instead of ungating them.

> **Context.** A gate receives a `GateContext`. It has `job_id` and `db`, which
> is enough for DB-driven conditions (task counts, source cursors, age filters).
> `jobs` maps the id of each loaded job, disabled ones too, to its definition,
> for a condition that depends on how the other jobs are set up. `as_of` is set
> for a catch-up: the time the run it stands in for came due, for a gate that
> reads a record of what happened and must leave out what was recorded since.
> For the check before a run, `mcp_servers()` also gives the MCP servers that new
> sessions get, and `mcp_managed` says that they come from the MCP gateway's
> catalog. A gate that passes can add text for the run's prompt to `ctx.notes`.
> A gate that keeps state for the run it lets through adds a callback to
> `ctx.on_run`: Nerve calls it only when the run starts, so a later gate that
> skips the run, or a run that does not start, does not use up that state. A
> gate can add a `GateNotice` to `ctx.notices` when its own check fails, or
> works again after failures it reported: Nerve sends each notice to the user,
> so the gate decides when one is due (for example once for each series of
> failures). A gate that needs live runtime state, e.g. which sessions are
> currently running, is **not** supported by this loader; that would require
> widening the gate context, a separate change.
>
> A plugin gate that calls a built-in gate passes on the context it was given.
> `agent_activity` finds the jobs that carry it among each job's own gates, so
> a job whose plugin gate only calls it is not found: name that job in the
> `ignore_jobs` of the jobs that must not count its runs.

> **Trust note.** Files in the gate-plugins directory are imported (executed)
> at daemon startup. This is the same trust model as `config.yaml`, configured
> MCP servers, and cron prompt files — all user-controlled code/config the
> daemon already loads. Only place files you trust in this directory.

## Session Modes

### Isolated (default)

Each run creates a fresh session (`cron:{job_id}:{run_id}`; the run ID is the UTC start time `YYYYmmdd-HHMMSS` and eight random hex digits, so two runs that start in the same second get two sessions). The agent has no in-context memory of previous runs. This is best for self-contained jobs like daily briefings or cleanup tasks.

### Persistent

Jobs with `session_mode: persistent` maintain SDK conversation context across runs. Each job owns a **generation chat** — one session that is reused run after run until rotation:

- **First trigger**: Creates a fresh generation session (`cron:{job_id}:{run_id}`, the same ID form as an isolated run) and runs the prompt.
- **Subsequent triggers**: Resumes the same SDK session and sends the prompt as a new message. The agent sees all prior runs of this generation in-context.
- **Context rotation**: Every `context_rotate_hours` (default: 24) — or daily at `context_rotate_at` — the current chat is **retired and a brand-new chat is started**. The old chat is preserved exactly as it was: it keeps its full message history, stays browsable (and resumable) in the UI like any other session, and ages out via the normal session archival policy. Retiring also indexes the old context into memory (memU, or Loom with `memory.backend: loom`), cancels the old session's pending wakeups (so a retired thread can't resurrect itself alongside the new one), and retitles it with its end date (`Cron: {job_id} (until 2026-07-05)`).

> **Upgrade note.** Installs that predate generation chats used the stable id
> `cron:{job_id}`. That session is adopted as the current generation on the
> first run after upgrading — its SDK context carries over seamlessly — and
> moves to the generation scheme on its next rotation.

This is useful for jobs that benefit from accumulated context:
- Monitoring jobs that track changes over time
- Summary jobs that should remember what was already reported
- Multi-step workflows that build on previous results

Between runs, the SDK client subprocess is freed (no resource leak). On the next trigger, the SDK resumes the session from its stored state.

Rotation can also be forced from the Cron page ("Rotate") or via
`POST /api/cron/jobs/{job_id}/rotate` — same behavior: the current chat is
preserved and the next run starts in a fresh one.

#### Reminder Mode

Persistent jobs with `reminder_mode: true` avoid resending the full prompt on every trigger. Instead:

- **First run** (or after context rotation): The full prompt is sent, with a note explaining that subsequent runs will use a short reminder.
- **Subsequent runs**: A short message ("Scheduled run — continue with the same task as before.") is sent instead of the full prompt. The agent already has the original instructions in-context from the first run.

This significantly reduces token usage for frequently-triggered persistent jobs (e.g., every 15 minutes).

### Main

Jobs with `session_mode: main` run in the main user session instead of an isolated one.

## CLI Usage

```bash
# List available jobs (shows source and status)
nerve cron
#   [system] memory-maintenance: Daily memory cleanup (enabled)
#   [system] inbox-processor: Polls sources every 30 min (enabled)
#   [user  ] my-custom-monitor: Checks CI status (enabled)

# Run a specific job manually
nerve cron morning-briefing

# What the running daemon will run next (see "What runs next"). A job that is
# itself called "next" is run from the Cron page, or with
# POST /api/cron/jobs/next/trigger.
nerve cron next
#   Next: 2026-03-02 09:00:00 UTC — digest (cron)
#     JOB      NEXT RUN                 FORECAST
#     planner  2026-03-02 08:00:00 UTC  skip — gate 'tasks' not satisfied (pending tasks exist)
#     digest   2026-03-02 09:00:00 UTC  run

# Check cron status
nerve doctor
#   [OK] Cron jobs: 3/5 enabled, 1 overridden in jobs.yaml
#
# system.yaml and jobs.yaml are merged first (a user job overrides a system
# job with the same id), so the counts are for the merged set. If either file
# can't be parsed, doctor falls back to just listing the paths it found.
```

## Built-in System Crons

These ship in `<workspace>/config/cron/system.yaml`, written when the mode is chosen (the setup page's Mode step, or `nerve init --terminal`). Running `nerve init --terminal` regenerates this file without touching your custom `jobs.yaml`. What a Nerve update changes in a built-in job reaches the file without that (see [After a Nerve update](#after-a-nerve-update)).

| Job | Schedule | Session Mode | Description | Personal | Worker |
|-----|----------|-------------|-------------|:--------:|:------:|
| `memory-maintenance` | Daily 5 AM, when the agent has worked (see below) | isolated | Dedup, prune stale entries, improve memory wording. When `MEMORY.md` is over `memory.hot_budget_bytes`, also trims it by the rules in its header (both wordings). Runs silently. On an install set up with `memory.backend: loom`: runs Loom's integrity report (`namespace.validate`, through the `loom_op` tool) on the home namespace and fixes what is its own, leaving deduplication to Loom; a `system.yaml` written for memU, or with the first Loom wording (see [After a Nerve update](#after-a-nerve-update)), runs in this wording while its prompt is the one Nerve shipped. | ✅ always | ✅ always |
| `inbox-processor` | Every 30 min | persistent (24h rotation, reminder mode) | Polls all sync sources (email, GitHub, Telegram). Triages, creates tasks, memorizes facts, sends notifications for urgent items. | ✅ default | — |
| `task-planner` | Every 4 hours | persistent (168h rotation) | Reviews open tasks, explores codebases, proposes implementation plans via plan-approve workflow. Gated on `tasks` (status `pending`) — stays idle when there's nothing to plan. | ✅ default | off; onboarding enables it |
| `skill-extractor` | Daily 5 AM, when the agent has worked and fewer than three of its proposals wait for review (see below) | persistent | Identifies repeated workflows from recent conversations, memory, and completed tasks. Proposes at most one new skill per run, as a task with a plan. The plan says what the skill is for, the evidence for it and the direction it should take; it does not hold the skill. | ✅ optional | ✅ default |
| `skill-reviser` | Weekly (Sun 3 AM), when the agent has worked (see below) | persistent | Reviews existing skills for accuracy (outdated paths, credentials), completeness (missing steps), and quality (trigger phrases, examples). Proposes revisions via task+plan. | ✅ optional | ✅ default |
| `machine-maintenance` | Weekly (Sun 4 AM), when the agent has worked (see below) | isolated | Cleans up the machine Nerve runs on. The agent first finds out what this machine has (disk use, repositories and worktrees, build and package caches, Docker, services that listen on a port), then looks only at items that are old and that nothing uses. It removes items that hold no data without asking: caches, dangling Docker images and build cache, a worktree whose pull request is merged and that has no local changes. It sends one `ask_user` for anything that can hold data (Docker volumes, stopped containers, worktrees with local work, leftover dev servers or test containers on open ports) and acts only on what the answer approves. It never touches Nerve itself, system services or anything in use. Sends a low-priority `notify` with the space freed when it changed something. | ✅ default | ✅ default |

**Mode defaults:**
- **Personal**: `memory-maintenance` (always on) + `inbox-processor` + `task-planner` + `machine-maintenance` enabled by default. `skill-extractor` and `skill-reviser` are offered as toggles on the Automation step of the setup page (and in `nerve init --terminal`).
- **Worker**: `memory-maintenance` (always on) + `skill-extractor` + `skill-reviser` + `machine-maintenance` enabled by default when the mode is chosen on the setup page or by `NERVE_MODE=worker nerve init --non-interactive`. `task-planner` is written with `enabled: false` on every path: whether the worker plans through the approval loop is decided during onboarding (the onboarding conversation, or the session in which a worker set up without the browser sets itself up), which enables it by overriding the job by id in `jobs.yaml` with a prompt and a `tasks` gate scoped to the worker's tag (the Automation step of the setup page can also switch it on). `nerve init --terminal` has no cron step for workers and writes the two skill jobs and `machine-maintenance` with `enabled: false` as well; set `enabled: true` in `system.yaml` (or override the job by id in `jobs.yaml`), then `nerve reload`. `inbox-processor` is not included (workers don't have sync sources).

`memory-maintenance`, `skill-extractor`, `skill-reviser` and `machine-maintenance` look after the agent's own work, so each waits for it with an [`agent_activity`](#agent_activity) gate:

- Each runs at its next scheduled time after the agent has worked, and not again until the agent works again. A catch-up can start it at another time: when Nerve starts, or the machine resumes, after a scheduled time of the job has passed without a run (see [Startup catch-up](#startup-catch-up) and [After a pause](#after-a-pause-sleep-suspend-snapshot-restore)). Only work from before that moment counts for it, so the message that wakes a parked machine does not start a run that came due while nothing had happened.
- The runs of these four jobs do not count as work for any of them, so one of them never starts another.
- An agent that does nothing runs none of them: nobody uses it, and no other job of it runs. On a platform that parks an idle machine, the machine is not woken for them (see [What runs next](#what-runs-next)). When nothing else is scheduled either, it stays parked until something else wakes it, and what Nerve does only while it runs, such as pulling the workspace's config repository, waits until then. An agent with a scheduled job of its own, a scan every hour for example, works at each run of it, so the four jobs go on running. `inbox-processor` and `task-planner` count too when they run.
- Under memU, the gate of `memory-maintenance` has `overlap_hours: 24`: the job reviews the records of the day before the run, so it runs at its next two scheduled times after the agent's last work. Under Loom it checks the namespace as it is and has no overlap; what reaches Loom after a check waits for the job's next run.
- The weekly jobs have no overlap. `skill-reviser` checks the skills as they are. `machine-maintenance` removes only what is old, so what was too new at a run, a service that it left running included, stays until the first run after the agent works again.
- **Run now** starts any of them whatever the gate says.

`skill-extractor` also waits for its proposals to be decided, with a [`plans_in_review`](#plans_in_review) gate (`below: 3`):

- While three or more of the skills it proposed wait for review, it does not run: a fourth would only add to a pile that nobody gets to. Once fewer than three wait and the agent has worked, it runs again: at its next scheduled time, or in a catch-up before that. Approve or decline its plans on the Plans page, or close their tasks, to let it go on.
- Only its own proposals count. Plans that a chat, `task-planner` or `skill-reviser` proposed do not stop it.
- Proposals from earlier releases count too. On an install where three or more of them still wait, the job stops from the first load of this release, until enough have left review. A task that an earlier release closed left its plan in review: decline such a plan on the Plans page.
- On a platform that parks an idle machine, the machine is not woken for the job while it waits (see [What runs next](#what-runs-next)).
- **Run now** starts the job whatever the gate says.

`system.yaml` states none of these gates. The scheduler gives them to an entry of the four jobs that has neither `run_if` nor `skip_when_idle`, the gate on activity in the form for the configured memory backend, and logs one line for each job when it loads the file. This is how an install from before the gates has them, and how a later change to them reaches every install. Nerve never writes them into the file, also not when it writes what a Nerve update changed in a job (see [After a Nerve update](#after-a-nerve-update)): a Nerve from before a gate type refuses a job that names it, so a file with the gates could not go back a release.

| The entry in `system.yaml` | What runs |
|---|---|
| No `run_if` key | The job with its default gates. The prompt and the schedule of the entry do not matter: an edited entry gets the gates too |
| `run_if: []`, or a bare `run_if:` | The job on every schedule |
| A `run_if` of its own | The job with those gates, and none of the default ones |
| The job is replaced in `jobs.yaml` | The job as `jobs.yaml` has it |

A copy of one of the four jobs in `jobs.yaml` therefore runs on every schedule, unless the copy states its gates itself. To switch one of them on, set `enabled: true` in its `system.yaml` entry: there it keeps its default gates.

A `run_if` of its own replaces every default gate of the job. So to have `skill-extractor` stop at another number, state both of its gates:

```yaml
  - id: skill-extractor
    # ...
    run_if:
      - type: plans_in_review
        below: 5
      - type: agent_activity
        ignore_jobs: [memory-maintenance, skill-reviser, machine-maintenance]
```

An old install that keeps every job in `jobs.yaml`, with no `system.yaml`, is not changed; an entry there can state the gates in the same way. `inbox-processor` and `task-planner` have their gates in the file, and an entry of theirs without one runs on every schedule. Only the scheduler gives the default: `nerve config validate` and `nerve doctor` read the file as it is.

`machine-maintenance` is on by default and optional in both modes: switch it off on the Automation step of the setup page, or with a job of the same id in `jobs.yaml`. Its prompt is general on purpose: the agent learns what each machine has on each run. To keep an item out of its reach, write it in `TOOLS.md` or ask the agent to remember it; the job reads both before it acts. Its gate waits for the agent's work, not for what else fills the machine. Where people or other programs fill it too, write `run_if: []` in the job's entry in `system.yaml` and run `nerve reload`: the job then runs every week. `nerve init --terminal`, which writes the whole file again, writes it without that key; what the scheduler writes into the file after a Nerve update keeps it (see [After a Nerve update](#after-a-nerve-update)). A job with the same id in `jobs.yaml` is not written again, and runs without the default gate.

`skill-extractor` creates its task with `source="skill-extractor"` and the tag `skill-proposal`, and proposes its plan with `plan_type="skill-create"`. Its prompt has it check the existing skills and what was proposed before, and propose nothing that a skill covers or that was proposed before, whether that proposal waits for review, was declined or ended with no skill. The tag is how it finds earlier proposals: `task_list` with the status `all`, the tag and a limit of 1000 lists their tasks whatever became of the plans; `plan_list` adds the plans in review and the declined ones, up to 100 of each. When a skill plan is approved, an `impl-<id>` session is spawned like for any plan, with a prompt for its plan type (see [Skill Proposals](plans.md#skill-proposals)). For a `skill-create` plan the prompt has the session write the skill itself, within the plan's direction: look at the evidence the plan names and at the existing skills, decide the name, the description and the content, and call `skill_create`. When the evidence does not support a skill, the session is to create none and tell the user why with `notify`. A `skill-update` plan holds the full revised SKILL.md, and the session applies it with `skill_update`. Both close the task with `task_done`.

`skill-extractor` runs at the same time as `memory-maintenance`, so a machine that is parked while idle is woken once for both.

### After a Nerve update

A Nerve update can change the schedule, the description or the prompt of a built-in job. `system.yaml` is written when the mode is chosen, so the file of an install from before such a change has the earlier value. The jobs that have changed so far:

- `skill-extractor`: earlier releases ran it every 12 hours, let it propose up to two skills a run, and had it put the full SKILL.md into the plan. The earliest also had it send a notification of its own after it proposed.
- `skill-reviser`: earlier releases had it send a notification of its own after it proposed. `plan_propose` sends one now.
- `task-planner`: the earliest releases had it look at every open task and send a notification of its own. Later ones had it look at the `pending` tasks only, as now, and did not ask for a summary of the plan yet.
- `memory-maintenance`, on a Loom install: the first Loom wording named the tool `loom_namespace_validate`, which Loom's default tool list does not carry from Loom 1.2.0. In its place the file gets memU's prompt, which runs in the current Loom wording (see below).

When the scheduler starts, and after every reload that it applies, Nerve writes this release's values into `system.yaml`, so that the file shows what runs:

- In each entry of a built-in job, the schedule, the description and the inline prompt are replaced. Each of the three is replaced on its own, and only when it is what an earlier release shipped, the whitespace around it aside: a schedule or prompt that you edited stays. A `prompt_file` is still the prompt that is sent. The inline prompt of an entry with a `workflow` is never sent, and stays.
- Everything else in the file stays as it is: the comment at its top, the other keys of an entry (`enabled`, `model`, a `run_if` of its own) and the other jobs.
- The log has one line for each job whose entry was written. A file that has the current values is not written again, and a reload that is refused writes nothing.

Nerve writes a YAML file as a whole and does not keep the comments and the layout of the file it read. So it writes `system.yaml` only when that loses nothing: the text after the comment at the top must be exactly what Nerve writes for its content. A `system.yaml` from the installer is in that form, also after the Automation step or the **Active** switch of the Cron page changed an `enabled` flag in it. A file with a comment between the jobs, a prompt as a block scalar, other quotes or Windows line endings was edited, and is left as written. So is a file that is read-only.

Nerve also writes nothing under [lockdown](config.md#lockdown-remote-only-read-only), and nothing into the `config/` of a workspace that is a git repository: there the file changes through the repository, and [workspace sync](config.md#git-backed-workspace-sync) and `nerve config sync` refuse to merge while a file under `config/` has a local change.

In all of these cases the job still runs as this release ships it: the scheduler loads the entry with the current schedule, description and prompt, and the log has one line for each such job. Only the file still shows the earlier values. `nerve cron` lists a job with the description it runs with, and never writes the file.

Two things that the scheduler gives a built-in job when it loads the file are not written into it, on purpose:

- The default gates (see above). A Nerve from before a gate type refuses a job that names it, so a file with the gates could not go back a release.
- The Loom wording of `memory-maintenance` and `inbox-processor`. It depends on `memory.backend`, which can be switched back: a file that was written for memU keeps memU's prompts, and they run in their Loom wording while the backend is Loom.

What is written stays when you go back to an older Nerve: to that release the newer schedule and prompt are values that you edited, and it runs them as the file has them.

An entry in `jobs.yaml` is yours: none of this changes that file, and the entry is loaded as written. To run `skill-extractor` on another schedule, the earlier one included, put a job with the same id there. Such an entry has none of the default gates: state them in its `run_if`, as shown above, to keep them. An install from before `system.yaml` has its built-in jobs in `jobs.yaml`, as that release wrote them; they replace the ones in `system.yaml` and are loaded as written. The scheduler logs a line for such an entry while it holds the earlier prompt. The Automation step of the setup page marks a job that `jobs.yaml` replaces as set there, and shows the built-in job's schedule and description beside it, not the entry's. To get the job as this release ships it, remove the entry from `jobs.yaml` once the install has a `system.yaml`: the job then runs from `system.yaml`, which also says whether it is enabled.

## Persistent Timers

Cron schedules survive server restarts. On startup, the cron service queries `cron_logs` for each job's last successful run and uses that to restore correct timing.

### Interval alignment

For interval schedules (e.g. `4h`), the trigger is anchored to the last run time. If a job last ran 2.5 hours ago and the interval is 4 hours, the next fire is in 1.5 hours — not 4 hours from now.

### Startup catch-up

If a job should have fired while the server was down, it fires **once** on startup — regardless of how many runs were missed. This applies to both interval and crontab schedules.

- **First-ever run**: No catch-up (no history to compare against).
- **Multiple missed fires**: Coalesced into a single catch-up run.
- **Catch-up runs concurrently**: All overdue jobs fire in parallel, in the background (doesn't block startup).
- **Run gates apply**: a job whose gates are not satisfied is not caught up. A run that a gate skipped leaves no row, so a gated job can count as overdue at every start; its gates decide. They are asked about the moment the catch-up began, so `agent_activity` counts only work recorded before it; `plans_in_review` counts the proposals as they are when it is asked.

### Opting out

Set `catchup: false` on jobs where a late run doesn't make sense:

```yaml
  - id: morning-briefing
    schedule: "0 12 * * *"
    catchup: false        # no point running a morning briefing at 3pm
```

Interval alignment still applies even with `catchup: false` — only the catch-up fire (at startup, or after a pause) is skipped.

### After a pause (sleep, suspend, snapshot restore)

When the whole machine stops — a laptop sleeps, a host suspends, a virtual
machine is restored from a snapshot — the scheduler stops with it, and a run
that comes due in the meantime cannot start on time. On resume Nerve treats
those runs like the ones missed while the server was down, instead of letting
them start late or be dropped as [late runs](#late-runs):

- Every 5 seconds the cron service compares the wall clock with the monotonic
  clock, which stands still while the machine does. A wall clock that got
  5 seconds or more ahead means a pause (a forward step of the system clock
  counts too; a clock set back does not).
- A run that came due less than 30 seconds before the resume stays where it is:
  the scheduler starts it late, as it does any run up to 30 seconds late (see
  [Late runs](#late-runs)), whether or not the job has `catchup`.
- Every other scheduled job whose next run came due during the pause moves to
  its next regular time after the pause, so the scheduler neither runs it late
  nor drops it as a late run. An interval job keeps its cadence: its next run is
  the next one on the grid it is anchored to (see
  [Interval alignment](#interval-alignment)), not a full interval after the
  resume.
- Jobs with `catchup: true` (the default), source runners and the daily cleanup
  then run **once**, however many runs the pause swallowed, concurrently. They
  start 15 seconds after the resume is noticed, because the network is often not
  back yet the moment a laptop wakes, and a run that starts without it fails.
  Run gates and `lock` apply as for a scheduled run, and the run is logged as
  usual. The gates are asked about the time the run came due: `agent_activity`
  leaves out what was recorded since, such as the message that woke the
  machine. `plans_in_review` counts the proposals as they are when it is
  asked.
- Jobs with `catchup: false` only move on; the run each one skipped is recorded
  in `cron_logs` with status `missed`. A run that the job's gates would have
  skipped, going by their [forecast](#forecasts) for the time it came due, is
  not missed: it is skipped like a scheduled run that its gates skip, with no
  row. The wakeup sweep only moves on too:
  session wakeups (`schedule_wakeup`) that came due fire on its next pass, within
  20 seconds.
- The daemon log gets one INFO line per pause, with the size of the jump, the
  window and the number of jobs caught up.

A catch-up waits for one that is still running — at startup or after an earlier
pause — instead of overlapping it, and then runs each job as it is at that
moment: a job a reload removed meanwhile is skipped, a changed one runs in its
new form, one that has run since is not run again, and one that came due in
several pauses runs once. A job whose run is still going when the
machine resumes is not caught up, just as the scheduler skips a fire that finds
the job's previous run still going; and a scheduled fire that comes while the
job's catch-up run is going is skipped. Both are logged. Jumps under 5 seconds
are ignored.

### Late runs

A run that cannot start exactly on time still runs if it starts within 30 seconds
of its scheduled time (`_MISFIRE_GRACE_SECONDS` in `nerve/cron/service.py`; read
when the scheduler is built, so changing it needs a restart).

A run delayed beyond that is dropped rather than run very late, and recorded in
`cron_logs` with status `missed` so the gap is visible next to the runs around it.
A `missed` row never counts as a successful run, so it does not affect interval
alignment or startup catch-up. A run that came due during a pause of the whole
machine, more than 30 seconds before it ended, is not a late run: see
[After a pause](#after-a-pause-sleep-suspend-snapshot-restore).

## What runs next

`GET /api/cron/schedule` reports the next moment the instance will start work on
its own, and what each job's next run is forecast to do. `nerve cron next` prints
the same from the running daemon, and the Cron page shows the forecast under the
next run of a job with gates, and a forecast skip of any job. The page lists the
jobs without waiting for the forecasts, fills them in when they arrive, and goes
on without them after 10 seconds.

```json
{
  "next": {"at": "2026-03-02T09:00:00+00:00", "name": "digest", "kind": "cron"},
  "jobs": [
    {"id": "planner", "next_run": "2026-03-02T08:00:00+00:00", "forecast": "skip",
     "reason": "gate 'tasks' not satisfied (pending tasks exist)"},
    {"id": "digest", "next_run": "2026-03-02T09:00:00+00:00", "forecast": "run", "reason": null},
    {"id": "source:mail", "next_run": "2026-03-02T09:15:00+00:00", "forecast": "run", "reason": null}
  ]
}
```

`next` is the earliest of these, within the next 7 days:

- the next run of each enabled cron job whose gates forecast that the run will
  happen (see [Forecasts](#forecasts)). When a job's next run is forecast to
  skip, Nerve tries up to 8 more of its fire times within the 7 days, asking
  again only the gates that define their own forecast (an age threshold that
  will be reached, say), and counts the first one forecast to happen. A gate on
  the default forecast is asked once: it answers the same for any time, so if it
  says no, so does every later run;
- the next run of each source runner, except a source whose buffer only the
  running instance writes, as records are delivered to it (the hosted GitHub
  source and the channel drains `<channel>:observed`, `Source.push_fed`), while
  nothing delivered waits in that buffer: nothing is added to it while the
  machine is parked, so the scheduled run is not counted; a run with delivered
  records waiting counts;
- the earliest pending session wakeup (`schedule_wakeup`, or a message deferred
  with "Run later").

Cleanup and the wakeup sweep are housekeeping and never count. `at` is in UTC;
`kind` is `cron`, `source` or `wakeup`; `name` is the job id, `source:<name>`, or
`wakeup:` with the first 8 characters of the session id — limited to letters,
digits and `._:-` (anything else becomes `_`) and to 64 characters. `next` is
`null` when nothing is due within 7 days. `at` can be a little in the past: a
session wakeup that came due but has not fired yet (the sweep runs every 20
seconds, and waits while the session is in a turn) is reported at the time it
came due.

In code, `CronService.next_scheduled(now=None, horizon=...)` returns `next` as a
`ScheduledTick` (`at`, `name`, `kind`); a `now` you pass must be
timezone-aware, or it raises `ValueError`.

`jobs` lists the jobs `GET /api/cron/jobs` lists. `forecast` is `run` or `skip`
for a job's next run and `null` for a job without one (a disabled job, say);
`reason` says why a run is forecast to be skipped. For a `Source.push_fed`
source (the hosted GitHub source, the channel drains), `skip` means the
scheduled run is not counted in `next` because nothing delivered waits in its
buffer; the run itself still fires.

Forecasts are judged from what is known when you ask. Code that keeps the answer
around can register a schedule listener (`CronService.add_schedule_listener`) to
recompute it when it may have changed: after a start, a reload or a source
reload; when a job or source run ends, including one a gate skipped; when a
session wakeup is claimed; when triggers move past a pause; and when a source is
synced by hand (`POST /api/sources/{name}/sync`, `POST /api/sources/sync-all`).

Not every change is announced. A wakeup that a session records during its turn,
tasks created, moved or edited from a chat turn, the web UI or the API (which
can change what a `tasks` gate forecasts), a turn or a stored message (which
can change what an `agent_activity` gate forecasts), a plan that is proposed
or decided (which can change what a `plans_in_review` gate forecasts), and a
message a channel
buffers for its `<channel>:observed` drain (which makes that drain count) count
only from the next time the schedule is read. Code that keeps the answer should
therefore also refresh it periodically, and when a turn ends.

## Source Runners

In addition to YAML-defined cron jobs, the cron service auto-registers **source runners** from the `sync:` config. Each enabled source becomes an APScheduler job with ID `source:<name>` (e.g., `source:gmail`, `source:github`).

Source runners:
- Run on the schedule defined in their config (`sync.<source>.schedule`)
- Use `SourceRunner` to fetch → process → advance cursor
- Are logged in both `cron_logs` and `source_run_log` tables
- Appear in `list_jobs()` alongside regular cron jobs

See [sources.md](sources.md) for full documentation.

### Runs on delivery

A hosted source (GitHub with `sync.github.mode: hosted`, see
[Hosted GitHub source](sources.md#hosted-github-source), or Linear, see
[Linear (hosted)](sources.md#linear-hosted)) does not wait for its
schedule. When the channel gateway delivers records, the source's runner runs
at once, after any run of it already in progress (which may have fetched
before the records arrived); deliveries during that drain make it run once
more. Then every enabled job on the schedule (a job whose schedule did not
parse is not) whose gates include a `messages` gate naming that source, or
naming no source, runs once `cron.delivery_debounce_seconds` after the first
delivery of a burst. Later deliveries in that window add nothing: one burst,
one run.

From the delivery to the end of that run, the instance holds the keep-awake
lease `nerve-delivery` (see
[Keep-awake leases](platform-activity.md#keep-awake-leases)). The wait before
the run is not a scheduled task, so a platform that parks an idle machine could
otherwise park it there, and the run would start only after the next wake.

While no job waits for the records of a hosted source, Nerve tells the
gateway that they need not wake a parked machine (see
[Hosted GitHub source](sources.md#hosted-github-source)). A job waits for
them when one of its gates reads them: a `messages` gate that names the
source or names no source, or a [gate plugin](#custom-gate-plugins-drop-in),
which counts as reading every source unless it says otherwise. A job that
reads the source in its prompt alone gets the records at its scheduled run,
not as they arrive.

A delivery starts no run of a job that ran a short while ago and that its
schedule is about to run again. Both have to hold: the job's last run started
less than `cron.delivery_min_interval_seconds` ago, and the job's schedule is
forecast to run it before that interval ends. The records then wait in the
inbox for that scheduled run, so they never wait longer than the interval.

- Every run of the job counts as its last run, whether its schedule, a delivery
  or a person started it. A run that the gates skipped does not: nothing ran.
- The forecast is the one of [What runs next](#what-runs-next). A scheduled run
  that the job's gates are expected to skip is not waited for. A `messages`
  gate that names its sources expects that when the consumer's cursor expires
  before the run.
- When the job's next scheduled run comes later than that, the delivery runs
  the job, as before. So a job that is scheduled less often than the interval
  is left to its schedule only while a scheduled run is near.
- `0` runs the jobs for every burst. At most 21600 seconds (6 hours) apply: a
  consumer's cursor is live for longer than that after a run of the job, so a
  record that waits is still unread when the scheduled run comes.

With the default, `inbox-processor`, which is scheduled every 30 minutes, runs
about every half hour while a source delivers all day, not once for each burst.

```yaml
cron:
  delivery_debounce_seconds: 60        # default; 0 runs the jobs as soon as the records are in, at most 600 applies
  delivery_min_interval_seconds: 1800  # default; 0 runs the jobs for every burst, at most 21600 applies
```

Such a run goes through the job's gates, `lock` and run log like a scheduled
run, and the schedule listeners hear of it. It waits for a run of the job that
is already in flight. While it runs, a scheduled fire of the job is skipped, as
an overlapping scheduled fire is, or waits for it when the job has `lock`; a
catch-up is skipped, as it is while any run of the job goes on; and a run
started by hand starts as it always does. A catch-up queued before the run does
not run the job again, since the job has run since. The drain counts as a run
of the source's runner in the same way. Jobs without such a gate keep to their
schedule, and the schedules stay the fallback for everything. Both settings are
read for each delivery, so a reload applies them. A scheduled run of a source
that runs on delivery is not counted as the next scheduled task while nothing
waits in its buffer (see [What runs next](#what-runs-next)): it normally finds
nothing, so a platform that parks the machine is not told to wake it for that
run. The channel drains (`<channel>:observed`) are not counted in `next` either
while nothing waits in their buffer: only the running instance writes it, so
nothing is added while the machine is parked, and what arrives meanwhile is
delivered after the next wake. They are not run on delivery: messages buffered
since the last drain are taken by the next scheduled drain, and from the next
forecast on (at most one activity report interval later) that drain counts, so
a platform keeps the machine up, or wakes it, for them.

## Logging

Every cron and source run is logged in the `cron_logs` SQLite table:
- `job_id` — Which job ran (e.g., `morning-briefing` or `source:gmail`)
- `started_at` / `finished_at` — Timestamps
- `status` — `success`, `error`, `stopped`, or `missed` (see [Late runs](#late-runs)); a run whose agent turn failed is logged as `error`, with the reason in `error` (for example `turn failed: max turns (50) exhausted`). A run that was stopped is logged as `stopped`, with the reason in `error` too (see [Stopped runs](#stopped-runs)).
- `output` — The text of an agent run, its last 2,000 characters when it is
  longer; the summary of a source run
- `summary` — The result of an agent run that succeeded, in one line: the
  first sentence of the answer that the run ended with (its text after the
  last tool call), as plain words, at most 160 characters. A title in front
  of the answer (a heading, or a line that is one bold span) is passed over
  when a sentence follows it.
  NULL when the run failed, wrote no text, ended with a tool call or began
  its answer with a table or a code block, and for source and workflow runs.
  The session list shows it under the job (see
  [In the session list](#in-the-session-list))
- `error` — Error message if failed
- `actor_id` / `caused_by_actor_id`: who started the run, and on whose
  behalf: the system actor for a scheduled, catch-up or missed run, or for
  `nerve cron <id>`; the person who triggered the run through the web UI or
  `POST /api/cron/jobs/{job_id}/trigger`. A session that a person's run
  creates has that person as its cause, so the agent's work in it is the
  system actor's for that person. See
  [Attribution](accounts.md#attribution).
- `records`: for a source run, the number of records that it fetched: stored
  in the inbox plus dropped by the inbox guardrail. NULL for agent, workflow
  and missed runs. A source run with `records = 0` and status `success` found
  nothing new.

Source runs also log to `source_run_log` with per-source diagnostics (records fetched/processed, errors).

View logs via API: `GET /api/cron/logs?job_id=morning-briefing&limit=10`.
Add `hide_empty=1` to leave out the source runs that found nothing new.

## In the session list

The session list of the web UI has a **Cron jobs** section with one row for
each agent and workflow job. A source runner has no chat and no row.

- The mark in front of the name is the state of the job: a pulsing dot while
  a run goes on, ✓ when the latest run succeeded, ✗ when it failed, a dashed
  ring for a job that has not run, a pause sign for a job that is switched
  off. A workflow job has ▶ in place of ✓, also on its chats: its run only
  starts a workflow run, which goes on and reports by itself.
- On the right: how long the run has been going, or how long ago the latest
  run ended. For a job that has not run: when its first run comes.
- The second line is the `summary` of the latest run, or its error, with
  "Failed 3 runs in a row" in front of the error of a streak.
- Jobs whose IDs differ only in the number at their end (`build-slot-1`,
  `build-slot-2`, ...) are one row with a bar for each job: lit while the job
  runs, red when its latest run failed. The row unfolds into the jobs.
- A click on a job opens the chat of the run that goes on, or of its latest
  run (the latest chat that still exists, when that one was deleted), and
  lists its five latest chats under it, each with its start, result and
  duration. A persistent job keeps the runs of a generation in one chat;
  that chat's row tells its number of runs and what they cost together.
  **All runs** opens the job on the Cron page.
- The header of the section counts the jobs that run and the jobs whose
  latest run failed, also while the section is folded. With more than 8 jobs,
  the failing jobs are listed on top as well, and **Running**, **Failed** and
  **Paused** filter the list. Paused jobs are one folded row at the end.
- On hover, a row has **Run now** and a menu: pause or resume the job, start
  a fresh chat (persistent jobs), open the job on the Cron page.
- When most jobs start with the same word (`acme-build`, `acme-test`), the
  list leaves that word out. The tooltip of a row has the full ID.

The server tells the web UI when a run of a job starts and when it is over
(the `cron_run` event, sent once the run log has the fact). A run that starts
shows at once, and one that was started with **Run now** within a second.
While runs start and end, the section reads the jobs again at most every 10
seconds (every 30 seconds while it is folded). Without such events it reads
them every 30 seconds, for a next run that comes due or a job that was
edited; an instance without a job is asked every 5 minutes. A hidden tab
reads nothing and catches up when it shows again.

A run goes on when the cron service has it in progress. A run that Nerve
stopped during (the process was killed) has no result and no end: its chat
shows as **interrupted**, and the job shows what its other runs did. A run
that another process runs (`nerve cron <job>` in a terminal) does not go on
for the web UI: until it ends, its chat says **no result yet**.

Below the section, **System chats** lists every cron and hook session as one
plain list, newest first. It is the way to the chats of a hook, of a job that
is no longer in the job files, and of runs older than the run history.

### The chat of a run

Above the chat of a cron run stands a bar. On the left are the latest runs of
the job as bars, as tall as the run was long and red for a run that failed,
then the start, duration, cost and result of the run on screen. A click on a
bar, or on the arrows beside the bars, opens the chat of that run; a run
whose chat was deleted is a bar without a link, and a run without a result
that does not go on is a bar with no length. For a persistent job the bars
are the runs of the chat on screen. On the right are the schedule in words
with the next run, **Run now**, a button that pauses or resumes the job, and
a link to the job on the Cron page.

The prompt of the job stands at the top of every run. In the chat, a message
that Nerve itself sent and that is longer than 600 characters is folded into
one line, **Job prompt** with its file and its number of words; a click
unfolds it. A shorter message, such as the reminder of a persistent job,
shows as usual, and so does a message with an attachment. A message that a
person sent is not folded; one without a sender on record (from before
senders were recorded) counts as Nerve's.

## The Cron page

The Cron page opens on the sheet of the first job: its name and kind (agent,
workflow or source), an **Active** switch, **Run now**, the schedule in words
with the next run, the latest run, and how many of the runs of the last 7 days
succeeded. For a workflow job, the sheet shows when the workflow run started
and how many runs started, not whether they succeeded: the workflow run sends
its own notifications when it finishes, fails or runs out of budget. Below the
sheet, **History** lists the runs, newest first, with ✓,
✗ or − (missed), the duration and a link to the run's session. The history
hides the source runs that found nothing new; **Show runs with no new items**
shows them. **All jobs** in the job list shows the runs of every job.

The name of a job's [prompt file](#prompt-files) on the sheet opens the file on
the Files page. A file that the Files page cannot open shows its name only: a
missing file, a file outside the workspace, or one that
[`files.exclude`](config.md#files-page) hides.

### Switching a job on and off

The **Active** switch writes `enabled` into the job's YAML file and reloads the
cron jobs (`PUT /api/cron/jobs/{job_id}/enabled`). The file is the one that
defines the job: `jobs.yaml` for your own jobs and for a built-in job that
`jobs.yaml` replaces, `system.yaml` for the other built-in jobs.

Nerve changes one line of the file: the job's `enabled:` line, or, when the
job has none, a new `enabled:` line under its `id:` line, with the indentation
of the job's keys. Comments, quotes, block scalars and the rest of the file
stay as they are. Nerve then reads the result again and writes it only if the
job's `enabled` is the one difference. A layout where one line cannot do that
(a job written as a flow mapping, `{id: ..., ...}`, for example) is refused,
and the error tells you to change `enabled` in the file. When the reload after
the change fails, the file gets its old text back and the error is shown.

Nerve also refuses the change under [lockdown](config.md#lockdown-remote-only-read-only)
and, while [workspace sync](config.md#git-backed-workspace-sync) is on, for a
file in the workspace's `config/`, because sync refuses to merge while a file
there has a local change. In both cases, change the job in the config
repository. A file outside the workspace, such as the legacy `~/.nerve/cron/jobs.yaml`,
keeps its switch. A file that Nerve cannot write is refused too. A source has
no switch: switch it in its `sync` settings.

### The MCP servers of a job on the Cron page

The sheet of an agent job has a switch for each MCP server
(`PUT /api/cron/jobs/{job_id}/mcp`). **Servers added later** says what the job
does with a server that is configured after this: **On** writes `mcp_exclude`
with the servers that are off, **Off** writes `mcp_only` with the servers that
are on. With every server on and later ones on, the job has neither key. A
change is saved at once and holds from the next run; a run that goes on keeps
its servers.

The tools of a server that is on can be turned off one by one: see
[Turning off single tools of a server](#turning-off-single-tools-of-a-server)
(`PUT /api/cron/jobs/{job_id}/mcp-tools`, which writes `mcp_tools_exclude`).

Nerve replaces only these two keys, under the job's `id:` line. The rest of the
file stays as it is, except comments inside the old list. The change is refused
in the same cases as the Active switch. A plugin's server is listed after its
first use. A server that the job names and that is no longer configured is shown
as **not configured**.

### Failure notices

An agent job that starts to fail sends a notification: **Cron job `<id>`
failed**, priority `high`, with the first lines of the error. It names the
run's session, so the web UI links to it. More failed runs send nothing. The
first run that succeeds after that sends **Cron job `<id>` works again**,
priority `low`. The job's previous run decides: the latest run of the job
that started before this one and has a result. A run that fails after a
success, or as the job's first recorded run, sends the first notice; a
success after a failed run sends the second. Missed runs, stopped runs, and
earlier runs that are still going, do not count. Two runs that overlap and both fail can
each send the first notice. The daily cleanup deletes runs older than 14
days, but it keeps the latest finished run of each job, so a job that runs
less often than that and keeps failing does not send the notice again.

The notices go through the notification service, so notification silences
and the notification channels apply to them. Their
metadata has `cron_job_id` and `cron_log_id`. A failing job is not switched
off. Workflow-run jobs and source runners are left out: a workflow run sends
its own notices, and a source sends its health notices.

### Stopped runs

A run that somebody stopped did not fail. It is logged as `stopped`, and it
is not a run with a result: it sends no failure notice, the notices of the
runs after it look past it, it does not start or end a streak of failures,
and the job keeps the state of its latest run that has a result. Two things
stop a run:

- **A Stop.** The Stop button of the run's chat, `POST /api/sessions/{id}/stop`,
  or a shutdown of Nerve during the run. The reason reads `turn interrupted:`
  and what interrupted it, for example `stopped by user`.
- **SIGTERM to the runtime's process.** A program on the machine, such as a
  supervisor of your own that ends a run that is stuck or no longer wanted,
  told the process of the run's session to end. The reason reads `turn
  failed: Agent error: the runtime's process was terminated by SIGTERM (exit
  code 143)`. Nerve cannot tell who sent the signal, so every SIGTERM of that
  process counts as a stop. A process that ended in another way (SIGKILL, as
  the kernel sends when memory runs out, or a crash) is a failed run. The turn
  is not tried again; the next run of the job starts a new process.

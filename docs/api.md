# API Reference

## REST API

Unless noted otherwise, endpoints require a JWT in the `Authorization: Bearer
<token>` header or `nerve_token` cookie.

[openapi.json](openapi.json) is an OpenAPI file from which a client can make its
types. It has only the routes that have a model for their answer, and only the
answers that have one: most of the routes for [tasks](#tasks),
[notifications](#notifications), [plans](#plans) and cron jobs, the
[models](#models), the [actors](#actors), the [accounts](#accounts), the list of
the [skills](#skills), the [preview](#preview), the [artifacts](#artifacts), and
some others. The description of a preview or artifact route says with which
setting the route exists. Of a [session](#sessions) it has the
list, the search, the detail, the messages with their blocks, create and
change, the stop, the cancel of a queued message, the context, the compact and
the side question. A route gets into the file with a `response_model`, or with
a model in `responses`. After a change of such a route or model, write the file
again: `uv run python scripts/write_openapi.py`. A test fails until you do. The
tests also check that each answer fits its model, and each block of the
messages that are in the database at the end of a test.

The file also has the models of the [WebSocket events](#websocket-protocol) that
clients read, and `LiveEvent`, their union. These models are in
`nerve/gateway/live_events.py`. The tests check each event that has one.

### Auth

#### `POST /api/auth/login`
Log in and receive a session token. Authentication is not required.

```json
Request:  { "password": "...", "username": "alice" }
Response: { "token": "eyJ..." }
```

`username` is optional when one account exists and required when there are two
or more. Use `GET /api/auth/status` to determine which fields to show. On a
passwordless installation, any password is accepted for the sole account.

Treat the returned token as opaque.

| Outcome | Response |
|---|---|
| Invalid credentials or missing required username | `401` `Invalid username or password` |
| Valid credentials for a disabled account | `401` |
| Setup is not complete (`login` is `setup`) | `409` |
| Authentication is not ready | `503` |
| External mode (`mode` is `external`) | `404` |

#### Authenticated requests

Send the token as `Authorization: Bearer <jwt>`, as `?token=` (for `<img src>`
and downloads, which cannot set headers), or as the `nerve_token` cookie. They
are read in that order, and the first one found decides: a cookie is read only
when the request names no token itself. (A cookie belongs to a host name, so
a page on another port of the host can set one; it must not stand in for the
token that the request carries.)

Every request resolves its token to an account actor or the system principal.
Unknown and disabled accounts fail with `401`; unavailable startup identity
state fails with `503`. See [Accounts and identity](accounts.md) for token
types and legacy-session compatibility. In external mode, the gateway names the
person in the `X-Nerve-Actor-Context` header and session tokens are refused; see
[External mode](accounts.md#external-mode). The MCP endpoint (`/mcp/v1`) has
rules of its own: see [External MCP server](external-mcp.md).

When a session is more than halfway to expiry, the response includes a refreshed
token in `X-Nerve-Token`. Replace the current token with it. The header also
upgrades sessions created before per-account login and is exposed through CORS.

#### `GET /api/auth/status`
Return the authentication mode and the required login fields. Authentication is
not required.

```json
Response: {
  "mode": "local",
  "auth_required": true,
  "login": "password"
}
```

| Field | Meaning |
|---|---|
| `mode` | `local` or `external`; see [Authentication mode](config.md#authentication-mode) |
| `login` | `setup`, `none`, `password`, or `username_password` |
| `auth_required` | Compatibility field; equivalent to `login != "none"` |

`setup` means setup is not complete: login is refused and only
`POST /api/setup/claim` is permitted. `none` means the operator chose a
passwordless installation.

The response does not expose usernames or the account count. Before
authentication is ready, it returns the fail-closed `username_password` state.

In `external` mode, the gateway signs people in and local login is not
available. The response does not read local login state and always returns
`auth_required: true` and `login: "username_password"`. Use `mode` to decide
whether to show a login form.

#### `GET /api/auth/check`
Verify current authentication.

```json
Response: { "authenticated": true }
```

#### `GET /api/auth/me`
Return the actor this credential acts as, and its local account.

```json
Response: {
  "actor": { "id": "…", "kind": "human", "display_name": "Alice", "username": "alice" },
  "account": { "id": "…", "actor_id": "…", "username": "alice", "…": "…" }
}
```

`actor` has the shape of one `GET /api/actors` row. `account` has the shape of
`GET /api/accounts/me`, or is `null` when the credential has no account, such as
the system principal's. The web UI compares message and session authors with
`actor.id`.

While the gateway serves the [Preview tab](#preview) (`artifacts.preview`),
the answer also has `"preview": { "max_bytes": 10485760 }`: the most bytes
that the files of one preview may have together. Without the switch the
member is absent, and the web UI shows no preview.

In external mode with `artifacts.publish` or `artifacts.viewer_origin`
set, the answer also has
`"artifacts": { "publish": true, "viewer_origin": "https://artifacts.example.test" }`:
whether the Preview tab has the **Publish** button and the chat has **Share
chat** and **Share this answer** (`artifacts.publish`), and
the origin of the artifact viewer (`artifacts.viewer_origin`, `null` when it
is not set). In local mode, and in external mode with neither setting, the
member is absent. See
[Published artifacts](web-ui.md#published-artifacts).

When `NERVE_DISPLAY_NAME` names the agent, the answer also has
`"agent_name": "Ada"`: the variable without leading and trailing spaces. A
hosting platform sets the variable from its own record of the agent. The
member is absent when the variable is not set, is blank, or has a control
character. The web UI puts the name in the browser tab title (see
[Layout](web-ui.md#layout)).

### Accounts

Every signed-in account can manage accounts. System credentials cannot. Account
responses never include password hashes or their storage location.

An account is:

```json
{
  "id": "…",
  "actor_id": "…",
  "username": "alice",
  "display_name": "Alice",
  "enabled": true,
  "has_password": true,
  "created_at": "…"
}
```

`id` identifies the account. `actor_id` is the stable attribution ID and does
not change when the username changes.

| Endpoint | Does |
|---|---|
| `GET /api/accounts` | List accounts, oldest first; includes disabled accounts |
| `GET /api/accounts/me` | Return the signed-in account |
| `POST /api/accounts` | Create an account from `{username, password, display_name?}` |
| `PATCH /api/accounts/{id}` | Update `{username?, display_name?}` |
| `POST /api/accounts/{id}/disable` | Disable an account; idempotent |
| `POST /api/accounts/{id}/enable` | Enable an account; idempotent |
| `PUT /api/accounts/me/password` | Change the signed-in account's password using `{current_password?, new_password}` |

Failures:

| Response | When |
|---|---|
| `400` | Invalid username or password longer than 72 UTF-8 bytes |
| `403` | System credential, or current password not supplied or incorrect |
| `404` | Account not found |
| `409` | Username or account-state conflict; the response explains the conflict |

Disabling an account affects its next request and closes its open WebSockets.
While it is disabled, its browsers get no [Web Push](#web-push).

### Setup

The browser setup wizard (see [Setup](setup.md#finishing-setup-in-the-browser)).
Two groups of endpoints:

- **The claim** — `POST /api/setup/claim`. Registered in local mode only. The
  one unauthenticated write in the product, guarded by the setup token.
- **The checklist** — everything else under `/api/setup/*` plus
  `POST /api/system/restart`. Registered in **both** authentication modes.
  Every route requires a signed-in *person*: a system or MCP token is refused
  with `403` (`Setup is driven by a person, not by a system or MCP token.`).
  In local mode every checklist route answers `409` while the instance is
  unclaimed; in external mode no local-account state is read at all.

Common behaviour of the checklist routes:

| Response | When |
|---|---|
| `401` | no or invalid credential |
| `403` | a system or MCP token |
| `409` | local mode, instance unclaimed (`Setup of this instance is not complete; claim it first.`); a step that writes configuration under lockdown or with no machine-local config directory (the message says why); a state conflict named in the message (mode already chosen, no bot token, Slack managed by the gateway, …) |
| `400` | a field was refused: `{"detail": "<sentence>", "field": "<json key>"}`, so a form can attach the message to its input |
| `429` | a server-side check (test, preflight, detection) while three are already running: `Another check is running; try again in a moment.` |
| `500` | a write failed; the message names what landed (`Landed so far: config.local.yaml`) |

Secrets never leave the server: a stored secret is reported as
`{"configured": true, "last4": "ab12"}` (`last4` only for string secrets of
twelve characters or more, never for an integer such as a Telegram API id).
No setup response sets a cookie, and no error message contains a secret value.
Nor does any response carry an absolute server path: files are named by the
display paths the Review table uses (`config.local.yaml`, `config.yaml`,
`workspace/config/settings.yaml`, `workspace/config/cron/system.yaml`,
`setup-state.json in the state directory`), and a failing write reports the
error text without the filename; the full paths go to the server log.

| Endpoint | no credential | system/MCP token | person, unclaimed (local) | person, claimed | external actor | lockdown |
|---|---|---|---|---|---|---|
| `POST /api/setup/claim` | `403` bad token / `200` | same | `200` | `409` | `404` | `200` |
| `GET /api/setup` | `401` | `403` | `409` | `200` | `200` | `200` |
| `PUT /api/setup/*`, skip/unskip, finish | `401` | `403` | `409` | `200` | `200` | `409` for steps that write configuration (they read as `blocked`), except `mode` (a worker's `TASK.md`), `profile` `{name}` (local), skip/unskip, finish |
| tests, preflights, detect, models, environment, host-login, pairing `GET` | `401` | `403` | `409` | `200` | `200` | `200` |
| pairing `POST` | `401` | `403` | `409` | `200`/`409` | `200`/`409` | `409` |
| `POST /api/system/restart` | `401` | `403` | `409` | `200` | `200` | `200` |

#### `POST /api/setup/claim`

Complete setup of the one account on an install whose `login` status is
`setup`. This is the only unauthenticated account write; every request must
include the persisted setup token. Not registered in external mode (`404`).

```json
Request: {
  "username": "alice",
  "password": "…",
  "setup_token": "…",
  "display_name": "Alice"
}
Response: { "token": "eyJ…" }
```

To keep the installation passwordless, send `"passwordless": true` and no
`password`. `username` is then optional:

```json
Request: { "passwordless": true, "setup_token": "…" }
```

Send exactly one of `password` and `"passwordless": true`. `display_name` is
optional. The response token is the client session minted after the claim;
the actor and account are read through `GET /api/auth/me`, and names through
the actor directory.

The setup token is read locally with `nerve status`, sent only in the JSON
body, and invalidated after success. It never appears in a URL, response,
server log, or browser storage. Use HTTPS or a protected tunnel when claiming
remotely.

The claim and the setup completion record are one database transaction. Of
concurrent claimants exactly one can win.

| Response | When |
|---|---|
| `400` | both or neither of `password` and `"passwordless": true`; a password claim without a username; the username is malformed/reserved; or the password exceeds bcrypt's 72-byte limit |
| `403` | the setup token is wrong or no stored token can match it; a concurrent loser may see this after the winner retires the token |
| `409` | setup is already complete, including a request that passed token validation before a concurrent winner, or a configured password |
| `422` | the setup token is missing/empty, the password is empty, or a field has the wrong type |
| `503` | no signing secret, or identity startup is incomplete |

#### `GET /api/setup`

The checklist, in one read. Pure: it reads configuration, workspace files,
the database and the state file, and never shells out or calls the network.

```json
Response: {
  "generation": "6f1a0c2b9e4d7a31",
  "auth_mode": "local",
  "mode": "personal",
  "lockdown": false,
  "writable": true,
  "read_only_reason": null,
  "restart_pending": true,
  "restart_reasons": ["timezone: 'America/New_York' → 'Europe/Berlin'", "openai_api_key: embeddings start after a restart"],
  "restart_mode": "restart",
  "restart_message": "Restarting. This page reconnects on its own.",
  "restart_command": null,
  "finished": false,
  "steps_left": 2,
  "warning": null,
  "onboarding": { "status": "running", "session_id": "onboarding-1a2b3c4d", "kind": "conversation", "awaiting": "question" },
  "steps": [
    { "id": "claim", "title": "Claim", "status": "done", "required": true, "can_skip": false,
      "blocked_reason": null, "blocked_kind": null, "read_only": false, "read_only_reason": null, "etag": "0a1b2c3d4e5f",
      "summary": "alice · password set", "files": [],
      "detail": { "username": "alice", "passwordless": false } },
    { "id": "mode", "title": "Mode", "status": "done", "required": true, "can_skip": false,
      "blocked_reason": null, "blocked_kind": null, "read_only": true,
      "read_only_reason": "Mode was chosen when the workspace was created. …",
      "etag": "…", "summary": "Personal assistant",
      "files": ["workspace/SOUL.md", "workspace/IDENTITY.md", "…", "workspace/config/cron/system.yaml"],
      "detail": { "mode": "personal", "templates_present": ["SOUL.md", "IDENTITY.md", "USER.md", "AGENTS.md", "TOOLS.md", "MEMORY.md"],
                  "task_present": false, "onboarding": "running", "onboarding_session_id": "onboarding-1a2b3c4d",
                  "onboarding_kind": "conversation",
                  "work_catalog": [
                    { "id": "review-prs", "group": "code", "label": "Review pull requests",
                      "description": "Reads diffs, runs targeted checks, posts review comments.", "needs": "github",
                      "follow_ups": ["which repositories", "which account it acts as", "…"], "note": "" },
                    { "id": "triage-issues", "…": "…" }
                  ],
                  "work": { "items": [], "custom": "", "rules": "" } } },
    { "id": "provider", "title": "Model", "status": "done", "required": true, "can_skip": false,
      "blocked_reason": null, "read_only": false, "read_only_reason": null, "etag": "…",
      "summary": "Anthropic API key (…ab12) · claude-opus-5-6 · effort xhigh",
      "files": ["config.local.yaml", "workspace/config/settings.yaml", "config.yaml"],
      "detail": { "type": "anthropic", "credential": "api_key", "credential_source": "file",
                  "anthropic_api_key": { "configured": true, "last4": "ab12", "source": "file" },
                  "claude_oauth_token": { "configured": false, "last4": null, "source": null },
                  "proxy_enabled": false, "aws_region": "", "aws_profile": "",
                  "model": "claude-opus-5-6", "effort": "xhigh", "cron_model": "claude-opus-5-6",
                  "model_managed": false, "effort_managed": false,
                  "warning": null, "last_test": { "ok": true, "code": "ok", "detail": "claude-haiku-5-5 answered", "checked_at": "2026-10-10T09:12:03Z" } } },
    { "id": "profile", "title": "About you", "status": "pending", "required": false, "can_skip": true,
      "blocked_reason": null, "read_only": false, "read_only_reason": null, "etag": "…",
      "summary": "Alice · Europe/Berlin", "files": ["workspace/config/settings.yaml", "workspace/USER.md", "workspace/IDENTITY.md"],
      "detail": { "name": "Alice", "name_source": "account", "display_name_editable": true, "writable_fields": null,
                  "timezone": "Europe/Berlin", "timezone_is_default": false,
                  "quiet_enabled": true, "quiet_start": "02:00", "quiet_end": "08:00", "quiet_is_default": true,
                  "language": null, "agent_name": null, "agent_name_prefill": null, "agent_emoji": null, "about_set": false,
                  "user_md_pristine": { "name": true, "timezone": false, "language": true, "quiet_hours": true, "work": true },
                  "identity_md_pristine": { "name": true, "emoji": true } } },
    { "id": "memory", "…": "…" },
    { "id": "channels", "…": "…" },
    { "id": "sources", "…": "…" },
    { "id": "automation", "…": "…" },
    { "id": "agents", "…": "…" }
  ]
}
```

| Field | Meaning |
|---|---|
| `generation` | this process's boot id; the same value `GET /health` reports, used to notice a restart |
| `auth_mode` | `local` or `external`. In external mode the `claim` step is absent |
| `mode` | `personal`, `worker`, or `null` before the Mode step. Derived from the workspace files, never stored |
| `lockdown`, `writable`, `read_only_reason` | whether configuration can be written here, and why not |
| `restart_pending`, `restart_reasons` | restart-only keys whose on-disk value differs from the one the running process started with, plus anything else waiting on a restart (embeddings after an OpenAI key change, a cron reload that failed). Computed by comparison, so a reverted value disappears and the list is empty after a restart |
| `restart_mode`, `restart_message`, `restart_command` | what `POST /api/system/restart` *would* answer now (`restart`, `reload` or `unsupported`), its sentence, and the operator's command as data (`systemctl restart <unit>`, `systemctl --user restart <unit>` under a systemd user manager, `docker compose up -d`, or the value of `NERVE_RESTART_COMMAND`; `null` when there is none) — so the page shows the command before anyone clicks and never has to parse it out of the sentence |
| `finished` | every required step is `done` or `blocked`, every other step is `done`, `skipped` or `blocked`, and nothing waits on a restart |
| `steps_left` | the number of `pending` steps plus the steps blocked only because the Mode step has not been answered yet (`blocked_kind: "sequencing"`) — they are still work left to do, so the count only ever goes down as a person progresses. Steps blocked by lockdown (`blocked_kind: "lockdown"`) are never counted |
| `warning` | set when configuration was written but the state file could not be saved or a reload reported errors (`Saved. Reload reported: cron: error: …`) |
| `onboarding` | the onboarding in one place: `status`, `session_id` and `kind` as the Mode step's `detail.onboarding`, `onboarding_session_id` and `onboarding_kind` (see [`POST /api/setup/finish`](#post-apisetupfinish)), plus `awaiting` — what the running onboarding session waits for from the person: `question` while an `AskUserQuestion` card or an `ask_form` form (the `form` interaction) waits for an answer, `plan` while an `ExitPlanMode` decision does (a plan wins over a question), otherwise `null`. Always `null` unless `status` is `running`. Read live from the session's pending interactions, never stored; the global `session_awaiting_input` event tells a client when to read again |

Each step carries `id`, a short `title`, a `status` (`done`, `pending`,
`skipped`, `blocked`), `required`, `can_skip`, `blocked_reason`, `blocked_kind`
(`sequencing` while the step waits for the Mode step, `lockdown` when
configuration is managed from a repository; `null` unless `blocked`),
`read_only` with `read_only_reason`, an `etag` (a hash of the persisted part
of `detail`; forms remount when it changes, and never for a test result or a
pairing count), a one-line `summary`, the display paths it writes (`files`)
and a `detail` object with the current values, secrets masked.

A step is `done` because a fact says so — `mode` when `SOUL.md` exists;
`provider` when a credential is configured (including one from the gateway's
environment, reported as `"credential": "environment"`); `profile` when the
time zone differs from the default (`NERVE_TIMEZONE`, else `America/New_York`;
see [config.md](config.md#core)) or `USER.md` carries a name; `channels`
when a Telegram or Slack token is stored; `sources`/`agents`/`automation`
when something is enabled or the step was answered — so an instance set up at
the terminal or from the environment shows the same list. `done` beats
`skipped`; `blocked` beats `skipped`. Steps are `blocked` before the Mode step
when they depend on the mode (`blocked_kind: "sequencing"` — counted in
`steps_left`, since choosing a mode makes them actionable), and under lockdown
when they would write configuration (`blocked_kind: "lockdown"` — never
counted; on a locked instance whose templates have not arrived yet, the steps
waiting for Mode read `lockdown` too, because Mode itself cannot be answered
there). Steps: `claim` (local only), `mode`, `provider`, `profile` (titled
`Operator` for a worker), `memory`, `channels`, `sources` (personal),
`automation`, `agents` (personal).

`detail.provider.model_managed` and `effort_managed` say that the instance's
[defaults file](config.md#the-defaults-file) states `agent.model` and
`agent.effort`: the page offers no picker for a managed one, since a pick
would be written into the instance's settings, which outrank that file. When
both are managed and the credential comes from outside the instance's files
(`credential_source` is set and is not `file`), the `provider` step is
`read_only` (`read_only_reason` says that the operator provides the
defaults): nothing in it is left to decide, and the page lists it with the
operator's steps. A `model` or an `effort` that a client sends to
`PUT /api/setup/provider` all the same is written as before: it is then the
instance's own setting. `PUT /api/setup/mode` and `PUT /api/setup/channels`
fill in none of their settings defaults for a setting that the defaults file
states (the mode has one exception, for a model id on Bedrock: see the
defaults file).

`detail.mode.work_catalog` is what a worker can be set up to do, in display
order (grouped: `code`, `operations`, `communication`, `knowledge`): each
item's `id`, `group`, `label`, one-line `description`, the connection it
`needs` (`github`, `alerts`, `slack-or-telegram` or `web`), the `follow_ups`
the onboarding conversation settles for it, and a `note` shown with it (empty
except for `alert-response`: it needs an alert source). Every body carries it,
in both modes. `detail.mode.work` is what was chosen: `items` (catalog ids, in
catalog order), `custom` (work in the operator's own words) and `rules`
(anything it must know or never do), read back from a worker's `TASK.md`
while onboarding is due; all empty when nothing was chosen, for a personal
install, and once onboarding completed the file. A free-text description from
an older client or `nerve init --terminal` reads as `custom`. `work` is part
of the step's `etag`; `work_catalog` is not.

`detail.provider.credential` is `bedrock`, `proxy`, `api_key`, `oauth_token`,
`environment` or `none`; `detail.provider.warning` is `oauth_background_jobs`
when the only credential is a subscription token (memory, titles and cron
need an API key). `detail.channels.telegram.start_error` carries the scrubbed
reason when the bot failed to start at this boot. In external mode
`detail.profile.name_source` is `actor_header` and `display_name_editable` is
`false`. `detail.profile.agent_name` is the name `IDENTITY.md` holds;
`agent_name_prefill` is the name the environment gives the agent
(`NERVE_DISPLAY_NAME`, which a hosted deployment seeds), offered while the
file's name line is still the template's and the instance is not under
lockdown, so the page shows it as the field's value and sends it on Continue
like a typed name; a name outside the bounds of a typed one is not offered.

`detail.profile.quiet_enabled` is `true` when both quiet times are set; both
empty means no quiet hours. `quiet_is_default` compares with the mode's
default: `02:00`–`08:00` for a personal install, none for a worker. Each job in
`detail.automation.optional` carries `id`, `name`, `description`, `schedule`
and `schedule_text`, `requires` and `requirement_met`, `enabled`, and
`default_enabled`: whether the mode's default set switches it on (`false` for
a worker's `task-planner`, which the onboarding conversation decides on; `default`
is the older name for the same value), and `overridden`: a job with the same id
in `jobs.yaml` replaces this one, and `enabled` is that job's.

**Where a value came from.** Every masked secret is
`{"configured": bool, "last4": str | null, "source": str | null}`. `source`
says where a configured value came from — `file` (`config.local.yaml` or
`config.yaml` on this machine; the page may replace or remove it),
`environment` (a variable Nerve reads directly — `ANTHROPIC_API_KEY`,
`CLAUDE_CODE_OAUTH_TOKEN`, `GH_TOKEN` — or a `${VAR}` reference in any
configuration layer, judged on the raw files before interpolation),
`config-repo` (the tracked `settings.yaml` under lockdown) or `gateway`
(held by the shared channel gateway, `slack.mode: hosted`); `null` when
nothing is configured. A value with a `source` other than `file` is
configured and managed: the page renders it read-only, and a `PUT` that would
replace or remove it answers `409 {"detail", "field"}`. The same enum
appears as `detail.provider.credential_source` (the active credential's
origin; `null` for Bedrock, the proxy or none), `detail.sources.github.source`
(a GitHub token Nerve forwards to the CLI; `null` when only the CLI's own
login exists) and `detail.sources.gmail.source` (the address list). A
credential that exists only in the gateway's environment reads
`{"configured": true, "last4": null, "source": "environment"}` with
`credential: "environment"`. `detail.sources.available` lists the sources the
page may switch here — all three, or on an instance that keeps no credentials
(`setup.local_secrets: false`, [setup.md](setup.md#instances-that-keep-no-credentials))
`["github"]` when the GitHub token comes from the environment or the channel
gateway polls GitHub, and `[]` when the step is closed — with the server's
sentence in `detail.sources.unavailable_reason` (`null` when every source is
on offer). While the channel gateway polls GitHub (`sync.github.mode:
hosted`), `detail.sources.github` also carries `"mode": "hosted"` and a
`gateway` object shaped like the hosted Slack one below. When `config.yaml`
or `config.local.yaml` then states `sync.github.enabled`, the operator holds
that switch ([sources.md](sources.md#hosted-github-source)):
`detail.sources.github.managed` is `true` (the key is absent otherwise),
GitHub is left out of `available` — `["gmail", "telegram"]`, or `[]` on an
instance that keeps no credentials — and `unavailable_reason` says whether
the operator holds GitHub on or off.

`detail.channels.slack.gateway` is `{"streams": n, "connected": bool,
"last_event_at": iso | null}` when `slack.mode` is `hosted` — what the stream
manager reports about the gateway's streams (`connected` once a stream has
negotiated; `last_event_at` the last frame received, heartbeats included) —
and `null` in socket mode. A hosted Slack makes the channels step `done`; its
tokens read `source: "gateway"` and `enabled` is the only accepted field.
`detail.sources.telegram.session` is `{"present": bool, "authorized": true |
false | null, "user": {"id", "username", "first_name"} | null}` for the
Telegram message sync: `present` is the session file, `authorized` what the
last sign-in or session check established (`null` when a file exists but
nothing has verified it in this install — the session endpoint below answers
live), and the summary reads `Telegram sync · signed in as @name` or
`Telegram sync · not signed in`. Both `gateway` and `session` are volatile
and outside the step's `etag`.

#### `PUT /api/setup/{step}`

One per step: `mode`, `provider`, `profile`, `memory`, `channels`, `sources`,
`automation`, `agents`. **PATCH semantics**: an omitted field is left exactly
as it is; `null` removes a secret or optional value; a blank secret is omitted
(never written); the same value twice changes no file and creates no restart
debt. Each returns the whole `GET /api/setup` body, so one round trip both
writes and refreshes. Writes go through the same writer as `nerve init`,
merged into what is on disk, never regenerating a file; `config.local.yaml`
stays owner-only. After every write the configuration is hot-reloaded. One
mutation runs at a time.

```json
PUT /api/setup/mode        { "mode": "worker", "work": { "items": ["review-prs", "triage-issues"], "custom": "Also watch the release branch.",
                                                     "rules": "Never merge anything." } }
PUT /api/setup/mode        { "mode": "worker", "task_description": "Watch the nightly build for example/repo and propose fixes before changing anything." }
PUT /api/setup/provider    { "type": "anthropic", "anthropic_api_key": "sk-ant-REPLACE", "model": "claude-opus-5-6", "effort": "high" }
PUT /api/setup/provider    { "type": "oauth", "claude_oauth_token": "sk-ant-oat01-REPLACE" }
PUT /api/setup/provider    { "type": "host_login" }
PUT /api/setup/provider    { "type": "bedrock", "aws_region": "eu-central-1", "aws_profile": "nerve" }
PUT /api/setup/provider    { "model": "claude-sonnet-4-6", "effort": "medium" }
PUT /api/setup/profile     { "name": "Alice", "timezone": "Europe/Berlin", "quiet_enabled": true, "quiet_start": "22:00", "quiet_end": "07:00",
                             "language": "English", "agent_name": "Nerve", "agent_emoji": "⚡", "about": "I run a two-person design studio." }
PUT /api/setup/profile     { "quiet_enabled": false }
PUT /api/setup/memory      { "openai_api_key": "sk-REPLACE" }
PUT /api/setup/memory      { "openai_api_key": null, "embeddings": false }
PUT /api/setup/channels    { "telegram": { "bot_token": "123456:REPLACE_REPLACE_REPLACE_REPLACE_REPLACE", "enabled": true } }
PUT /api/setup/channels    { "telegram": { "allowed_users_add": [123456789] } }
PUT /api/setup/channels    { "slack": { "bot_token": "xoxb-REPLACE", "app_token": "xapp-REPLACE", "enabled": true,
                                        "allow_users": ["U0123456789"], "allow_direct_messages": true, "allow_channels": [] } }
PUT /api/setup/sources     { "github": true, "gmail": true, "gmail_accounts": ["alice@example.com"],
                             "telegram": true, "telegram_api_id": 12345, "telegram_api_hash": "REPLACE" }
PUT /api/setup/automation  { "crons": ["inbox-processor", "task-planner"] }
PUT /api/setup/agents      { "agents": ["codex"], "conflict_policy": "backup" }
```

| Step | Rules |
|---|---|
| `mode` | `mode` is `personal` or `worker`. Once chosen, another mode is `409` with the read-only reason; the same mode again is a no-op (`200`, nothing rewritten). A worker's `work` is optional, and so is each of its keys: `items` (ids from `detail.mode.work_catalog`; an unknown one is `400` `field: work.items`; kept once each, in catalog order), `custom` (at most 4000 characters, `field: work.custom`) and `rules` (at most 2000, `field: work.rules`); nothing chosen is valid. `note` and the older `task_description` are aliases for `work.custom` from older clients (`work.custom` wins; a too-long one names the field it came in); a body with one of them and no `work` is written as before, as a plain paragraph. A personal install takes no `items` (`400` `field: work.items`); its `custom` and `rules` are checked and written nowhere, as before. The choice lands in `TASK.md` under "Task description (as given)": a `<!-- nerve:work <ids> -->` comment line, then `Work: <labels>`, `Also: <custom>` and `Must know or never do: <rules>`, each line left out when empty. Once `TASK.md` exists, the same mode with a **different** choice is `409` too — the task is chosen once, and changed by editing `TASK.md` (or by telling the worker); the same items, custom work and rules again are a no-op, in either form. Only a worker whose templates exist but whose `TASK.md` is still absent (or the bare template) gets it written by a later PUT, also under lockdown. Writes the templates, a worker's `TASK.md`, mode defaults in `settings.yaml` where absent, and `config/cron/system.yaml` with the mode's default jobs if missing |
| `provider` | `type` is `anthropic`, `oauth`, `host_login` or `bedrock`, optional when only `model`/`effort` change. `anthropic_api_key` must start with `sk-ant-`; `aws_region` must look like a region; `effort` is `low`, `medium`, `high`, `xhigh` or `max`; `model` must be in the catalogue for these credentials or be a Claude id. `host_login` is accepted only when `GET /api/setup/provider/host-login` finds one (`409` otherwise; `429` while other checks are running) and copies that credential into `config.local.yaml`; the value is never returned. In external authentication mode `host_login` is `409` unless the operator set `NERVE_SETUP_HOST_LOGIN=1` (see the host-login endpoint). Switching the credential type deletes the other secret; leaving Bedrock drops the region-scoped model ids. A credential whose `source` is not `file` (provisioned from the environment or the configuration repository) is neither replaced nor removed from here: `409` with `field: anthropic_api_key` / `claude_oauth_token` (`host_login` too); a `model`/`effort`-only save still works. The model catalogue and the host-login detection run before the write lock is taken, so other people's reads and saves never wait on them. No catalogue reset after a save: the cache is keyed by the credentials' fingerprint, so a new key finds the catalogue the provider test warmed for it. A `model` writes both `agent.model` and `agent.cron_model`, also when it equals the current model (the setup page sends the picker's model after a live test on a pending step and on the Continue that follows a credential save, so the preselected default counts as the choice — but not on a save that moves into or out of Bedrock, whose ids come from the server); an `effort`-only or credential-only save leaves `agent.cron_model` alone; a switch into or out of Bedrock without a `model` resets both to the installer's defaults |
| `profile` | `timezone` must be an IANA name; `quiet_start`/`quiet_end` are `HH:MM`; `name` ≤ 80, `agent_name` ≤ 40, `language` ≤ 40, `about` ≤ 600 characters. Every field becomes one line of a file the agent reads: `name`, `language`, `agent_name`, `agent_emoji` refuse control characters and line breaks (`400` with the `field`), and `about` is folded to a single line. A `null` time zone or quiet time is treated as omitted (nothing written, no decision recorded). `quiet_enabled` switches quiet hours: `false` writes both times empty (no quiet hours; the personal `USER.md` line reads `none`) and ignores any times sent with it; `true` needs both times (`400` naming the missing or invalid one), or neither, which keeps the window configured now or else uses `02:00`–`08:00`; omitted or `null` changes nothing, except that times sent alone switch quiet hours on with those times (the other time is kept, or set to its `02:00`–`08:00` default when there was none). Writes `timezone`/`quiet_*` to `settings.yaml`, the still-pristine template lines of `USER.md`/`IDENTITY.md` (personal), and — local mode only — the display name on your account. In external mode the name goes to `USER.md` alone; no account is touched. Under lockdown (local) only `name` is accepted; any other key is `409` with that `field` and the lockdown reason (a read-only state, not a validation error) |
| `memory` | `openai_api_key` must start with `sk-`. Adding, changing or removing it records that embeddings start after a restart. `{"openai_api_key": null}` alone removes the key; `"embeddings": false` records "continue without" as a decision. A key whose `source` is not `file` is `409` `field: openai_api_key` |
| `channels` | A Telegram `bot_token` must look like one from BotFather, and when the channel would be enabled it is **verified against Telegram before anything is written**: rejected → `400` `field: bot_token` `Telegram rejected this token: …`; unreachable → `400` `The server could not reach api.telegram.org to verify the token; nothing was saved. Try again.` The verification runs *before* the write lock is taken (a probe can take 10–20 s and must not stall other people's reads and saves); inside the lock the decision is recomputed against the configuration as it is then, and a token that was not the one verified — the stored token changed meanwhile — is verified again. `enabled` defaults to true when a token is given; `"bot_token": null` removes the token and disables the channel; `enabled: true` without a token is `409`. `allowed_users` replaces the allow-list, `allowed_users_add` appends; not both. Slack tokens need the `xoxb-`/`xapp-` prefixes, `enabled` needs both, and they are verified the same way (`auth_test` and a Socket Mode connection). With `slack.mode: hosted` only `enabled` is accepted (`409` for tokens). A token whose `source` is not `file` (environment, configuration repository) is `409` with `field: bot_token` / `app_token`, before any verification runs |
| `sources` | personal mode only (`409` for a worker). `gmail: true` needs at least one address in `gmail_accounts`; `telegram: true` needs `telegram_api_id` (positive) and `telegram_api_hash`. The two Telegram credentials follow the secret rules independently — omitted keeps, blank is omitted, `null` removes — and a hash without an id (new or stored) is `400` `field: telegram_api_id` rather than being dropped. A credential or address list whose `source` is not `file` is `409` with `field: telegram_api_id` / `telegram_api_hash` / `gmail_accounts`. Sending a boolean for every source in `available` (all three, where every source is on offer) records the decision, so "none of these" counts as answered. On an instance that keeps no credentials (`setup.local_secrets: false`) the write is `409` — unless the GitHub token comes from the environment or the channel gateway polls GitHub: then `github` is accepted and alone records the decision, while any `gmail`/`gmail_accounts`/`telegram`/`telegram_api_id`/`telegram_api_hash` key is `409` with that `field` and the step's `unavailable_reason`. While the operator holds the GitHub switch (`detail.sources.github.managed`), a request that carries `github`, `null` included, is `409` `{"detail", "field": "github"}` with the step's sentence about GitHub, before any other field is checked, and nothing in it is applied; a request without `github` saves the other sources as before. The credentials alone do not make the Telegram sync work — see the sign-in endpoints below |
| `automation` | `crons` is the full set of enabled optional job ids; an unknown id is `400` `field: crons`. Always records the decision; the scheduler reloads |
| `agents` | personal mode only. `agents` names from the registry (`codex`, `claude-code`); `conflict_policy` is `backup`, `skip` or `merge`. Writes each agent's config file (per-agent failures are reported in `warning`, the others still apply) and `external_agents.*`/`mcp_endpoint.enabled` in `config.yaml`. `[]` is a decision too |

#### `POST /api/setup/steps/{id}/skip` · `POST /api/setup/steps/{id}/unskip`

Remember that an optional step was declined, or put it back. `400` for a
required or unknown step, and for a step that does not exist on this instance
(a worker has no `sources` or `agents` step: `The sources step does not apply
to this instance.`). Skipping a step that is already `done` changes nothing:
`200` with the unchanged checklist, and nothing is recorded, so the state file
holds only meaningful decisions. Allowed under lockdown (it is runtime state,
not configuration). Returns the whole checklist. A skipped step that later
becomes true reads `done`; writing the step clears the skip.

#### `POST /api/setup/provider/test`

Test a candidate provider configuration without saving it. Same body as
`PUT /api/setup/provider`; `{}` tests the saved configuration. One
`max_tokens: 1` call on the server, 20 s limit.

```json
Response: { "ok": true,  "checked": "api", "code": "ok", "detail": "claude-haiku-5-5 answered", "hint": null, "latency_ms": 812 }
Response: { "ok": false, "checked": "api", "code": "invalid_key", "detail": "Anthropic rejected this key (401 authentication_error).",
            "hint": "Keys start with sk-ant-. Check for a missing last character or a revoked key.", "latency_ms": 640 }
Response: { "ok": false, "checked": "api", "code": "network", "detail": "The server could not reach api.anthropic.com (connection refused).",
            "hint": "This runs on the server, not in your browser. Check its internet access or proxy settings.", "latency_ms": null }
Response: { "ok": true,  "checked": "skipped", "code": "ok", "detail": "Subscription tokens are verified on first use; the Anthropic API cannot test them.",
            "hint": "Background jobs (memory, titles, cron) also need an API key; add one later in Memory.", "latency_ms": null }
```

`code` is `ok`, `invalid_key`, `model_access`, `network`, `timeout` or
`unknown`. The last test — success **or failure** — is remembered as
`detail.provider.last_test` = `{"ok", "code", "detail", "checked_at"}` for the
life of the process, so the Review and Ready screens can say that the last
connection test failed; `detail` carries no secret. It is forgotten when the
saved credential changes (a key written or removed, a type switch, a Bedrock
region or profile); a model/effort-only change keeps it. It is not part of the
step's `etag`, so remembering it never remounts a form.

#### `GET /api/setup/provider/host-login`

Whether the gateway host has a Claude Code login the Model step can copy.
Only the masked source label leaves the server.

```json
Response: { "available": true,  "kind": "oauth", "source": "~/.claude/.credentials.json", "reason": null, "lookup": "found" }
Response: { "available": false, "kind": null, "source": null, "reason": "No ~/.claude/.credentials.json; no Claude Code entry in the Keychain.", "lookup": "none" }
Response: { "available": false, "kind": null, "source": null, "reason": "No ~/.claude/.credentials.json; the Keychain is not readable from a background process (it would need to ask on the server's screen). On the server, nerve init --terminal runs the same detection interactively and can use the login; or paste an API key here.", "lookup": "unreadable" }
```

Evaluated at most once per process (plus once more with `?refresh=1`),
non-prompting sources first (environment variables, the credentials file) and
the macOS Keychain last, because a Keychain lookup can raise a prompt on the
server's desktop. Always `available: false` inside a container.

**External authentication mode.** The login found on the gateway host is the
personal credential of whoever runs the server, and in this mode every person
the gateway signs in may run setup. So the option is not offered there — the
endpoint answers `available: false` with `lookup: "none"` and a `reason` that
says so, **without looking the login up** (the answer alone would reveal that
it exists and where), and `PUT /api/setup/provider {"type": "host_login"}`
and the matching `POST …/provider/test` answer `409`. The operator can allow
it explicitly with `NERVE_SETUP_HOST_LOGIN=1` in the service environment;
the `reason` names the variable.

#### `GET /api/setup/models`

```json
Response: {
  "models": [{ "id": "claude-fable-5-2", "label": "Claude Fable 5.2", "family": "fable", "recommended": false },
             { "id": "claude-opus-5-6", "label": "Claude Opus 5.6", "family": "opus", "recommended": true },
             { "id": "claude-sonnet-5-6", "label": "Claude Sonnet 5.6", "family": "sonnet", "recommended": false },
             { "id": "claude-haiku-5-5", "label": "Claude Haiku 5.5", "family": "haiku", "recommended": false }],
  "current": { "model": "claude-opus-5-6", "effort": "xhigh" },
  "efforts": ["max", "xhigh", "high", "medium", "low"],
  "discovered": false,
  "default_model": "claude-opus-5-6"
}
```

The list is the same as in the composer's model menu: `agent.models`, else
the catalogue as the Anthropic Models API orders it (newest first) when
`agent.model_discovery` is on, else the built-in list of the newest model of
each tier. The configured model is put first when the list does not name it.
`family` is `fable`, `opus`, `sonnet`, `haiku` or `other` (`fable` is checked
first); `recommended` marks the configured model;
`default_model` is Nerve's own default (`nerve.config.DEFAULT_MODEL`), so the
page can say which entry it is even when this instance was changed to another
model. On Bedrock the ids carry the geo prefix and `discovered` is `false`.

With discovery on, the catalogue is cached per credential fingerprint
(provider, base URL, key tail). A successful `POST /api/setup/provider/test`
with an API key fetches the catalogue for that candidate key in the
background, keyed by its fingerprint, so the picker is complete the moment the
key is saved; a failure
recorded while no key was configured is never served for a configuration
that now carries one.

#### Telegram message sync: `GET /api/setup/sources/telegram/session` and the sign-in

The Telethon source reads the person's own Telegram account and needs an
authorised user session on disk (`NERVE_HOME/telegram_sync.session`); the
API id and hash alone do nothing. These routes run the same sign-in the
terminal command `nerve setup-telegram` runs interactively. All of them need
a signed-in person and a claimed instance (local mode); the `POST`s also need
the sources step to be actionable — `409` for a worker instance, under
lockdown, or before the Mode step. One sign-in is pending per process, in
memory only, for ten minutes; a new start cancels the previous one.

```json
GET  /api/setup/sources/telegram/session
Response: { "configured": true, "session_present": true, "authorized": true,
            "user": { "id": 424242, "username": "alice_example", "first_name": "Alice" },
            "pending": null, "phone_masked": null, "reason": null }
Response: { "configured": true, "session_present": false, "authorized": false, "user": null,
            "pending": null, "phone_masked": null, "reason": "no_session" }
Response: { "configured": true, "session_present": true, "authorized": null, "user": null,
            "pending": null, "phone_masked": null, "reason": "busy" }
Response: { "configured": true, "session_present": true, "authorized": false, "user": null,
            "pending": "code", "phone_masked": "+1••••••••23", "reason": null }

POST /api/setup/sources/telegram/session/start     { "phone": "+1 555 010 0123" }
Response: { "pending": "code", "phone_masked": "+1••••••••23", "expires_in": 600 }
POST /api/setup/sources/telegram/session/code      { "code": "73146" }
POST /api/setup/sources/telegram/session/password  { "password": "…" }
POST /api/setup/sources/telegram/session/cancel    {}
POST /api/setup/sources/telegram/session/logout    {}
```

`configured` is whether the API id and hash are saved. The `GET` opens a
short-lived client on the session file (five seconds at most), never while
a sign-in is pending; `reason` is a short machine string — `busy` (the file
is locked by a running sync; `authorized` is then `null` rather than an
error), `not_configured`, `no_session`, `unreachable`, `telethon_missing` —
or `null`. `code`, `password`, `cancel` and `logout` answer the `GET` shape:
when Telegram asks for the two-step password, `code` answers with
`pending: "password"` and `authorized: false`; on success `authorized: true`
with `user`. `logout` calls `log_out()` on the saved session and removes the
file. Errors: `400 {"detail", "field"}` with `field` `phone`, `code` or
`password`; `429 {"detail", "retry_after"}` (seconds) for a Telegram flood
wait; `409 {"detail"}` when nothing is configured, no sign-in is in progress,
the code expired, or the session file is in use; `502 {"detail"}` when
Telegram cannot be reached. The phone appears only masked; the code, the
password and Telegram's hash never appear in a response, a log line or the
state file. A successful sign-in makes the session file owner-only and notes
who is signed in (`id`, `username`, `first_name`) in the state file, which
is what `detail.sources.telegram.session` and `nerve doctor` report.

#### `POST /api/setup/memory/test` · `POST /api/setup/channels/telegram/test` · `POST /api/setup/channels/slack/test`

Server-side checks of a candidate secret (or, with an empty body, the saved
one). Nothing is written. A successful Telegram test remembers the bot's
username in memory for that token only; it reaches the state file — and
`detail.channels.telegram.bot_username`, the pairing `link` — when
`PUT /api/setup/channels` saves that same token, so the page never names a
bot the instance is not configured with. Removing the token clears the name.

```json
POST /api/setup/memory/test             { "openai_api_key": "sk-REPLACE" }
Response: { "ok": false, "detail": "OpenAI rejected the key (401).", "hint": "Check the key in the OpenAI dashboard." }

POST /api/setup/channels/telegram/test  { "bot_token": "123456:REPLACE…" }
Response: { "ok": true,  "bot_username": "example_assistant_bot", "detail": null, "hint": null }
Response: { "ok": false, "bot_username": null, "detail": "Telegram rejected this token: Unauthorized", "hint": "In Telegram open @BotFather → /mybots → API Token and paste it again; a token that was revoked or re-issued answers Unauthorized." }

POST /api/setup/channels/slack/test     { "bot_token": "xoxb-…", "app_token": "xapp-…" }
Response: { "ok": true, "team": "Example Team", "bot_user": "nerve", "detail": null }
```

#### `GET /api/setup/channels/telegram/pairing` · `POST /api/setup/channels/telegram/pairing`

`GET` reports whether in-app pairing is possible right now. Pure; never
carries the code. `allowed_users_count` is re-read from `config.local.yaml`
on every call, because the bot's `/pair` handler appends there — polling it
is how the page notices that your message arrived.

```json
Response: { "available": false, "reason": "The bot starts with this token after the restart at the end of setup. Pairing is offered there.",
            "live": false, "bot_username": "example_assistant_bot", "link": "https://t.me/example_assistant_bot",
            "allowed_users_count": 0, "code_active": false, "expires_at": null }
Response: { "available": true, "reason": null, "live": true, "bot_username": "example_assistant_bot",
            "link": "https://t.me/example_assistant_bot", "allowed_users_count": 1, "code_active": true, "expires_at": "2026-10-10T10:12:03Z" }
```

`POST` issues the pairing code (one hour, five attempts, single use — the
same code `nerve pair` prints) and is the only response that carries it:

```json
Response: { "code": "483920", "expires_at": "2026-10-10T10:12:03Z", "bot_username": "example_assistant_bot",
            "link": "https://t.me/example_assistant_bot", "allowed_users_count": 0 }
```

`409` when there is no bot token, when `telegram.dm_policy` is not
`pairing`, when the bot is not running with the saved token yet (`Restart,
then pair.`), and under lockdown. `link` is `null` when no username is known
from any source.

#### `GET /api/setup/sources/preflight` · `GET /api/setup/agents/detect` · `GET /api/setup/environment`

Server-side detection for the Sources, Agents and Review steps. Each
subprocess runs with a timeout; the results are cached for 60 s.

```json
GET /api/setup/sources/preflight
Response: { "github": { "cli": true, "authenticated": true, "login": "alice", "hint": null },
            "gmail": { "cli": false, "hint": "Install gog, then run gog gmail setup <account> on the server." },
            "telegram": { "credentials_configured": false },
            "checked_at": "2026-10-10T09:12:03Z" }

GET /api/setup/agents/detect
Response: { "agents": [{ "id": "codex", "label": "Codex", "installed": true, "version": "codex-cli 0.40.0",
                         "config_paths": ["~/.codex/config.toml"], "config_exists": true, "enabled": false }] }

GET /api/setup/environment
Response: { "checks": [{ "id": "claude_cli", "label": "Claude Code CLI", "status": "ok", "detail": "2.1.0", "hint": null },
                       { "id": "node", "label": "Node.js", "status": "warn", "detail": "v20.19.0", "hint": "Nerve builds its web UI with Node 22.12 or newer." },
                       { "id": "gh", "…": "…" }, { "id": "gog", "…": "…" }, { "id": "disk", "…": "…" },
                       { "id": "web_ui", "…": "…" }, { "id": "python", "…": "…" }, { "id": "timezone", "…": "…" }],
            "served": { "scheme": "http", "host_is_loopback": true, "client_is_loopback": true, "https_hint": false },
            "bind_host": "127.0.0.1", "port": 8900, "in_container": false, "supervision": "none",
            "passwordless": false, "restart_mode": "restart", "restart_message": "Restarting. This page reconnects on its own.",
            "command": null,
            "checked_at": "2026-10-10T09:12:03Z" }
```

A check's `status` is `ok`, `warn` or `missing`. `served.https_hint` is true
when the page is served over plain HTTP and either end is not loopback; it is
advisory only and never an authorisation input. `supervision` is `none`,
`systemd`, `docker` or `supervisor` (an operator-declared supervisor via
`NERVE_SUPERVISOR=exit|refuse` on a host that is neither a container nor
systemd-managed); `passwordless` is `null` in external mode. `restart_mode`,
`restart_message` and `command` are the same three values `GET /api/setup`
reports as `restart_mode`, `restart_message` and `restart_command`.

#### `POST /api/setup/finish`

Body `{}`. Reloads the configuration and recomputes the checklist. While
onboarding is `pending`, it opens the onboarding conversation for the caller:
one web session titled `Onboarding`, whose hidden first message makes the
agent speak first. When a restart is pending or no model is configured, it
records the request instead, and the next start of the daemon opens the
conversation. Idempotent: a second call, also at the same time, names the same
session. When the agent's first turn fails before it showed its first form,
the status goes back to `pending`; after the form, it stays `running`.
Allowed under lockdown.

```json
Response: { "state": { "…": "the GET /api/setup body" }, "action": "reloaded",         "onboarding": { "status": "running", "session_id": "onboarding-1a2b3c4d" } }
Response: { "state": { "…": "the GET /api/setup body" }, "action": "restart_required", "onboarding": { "status": "pending", "session_id": null } }
```

`onboarding.status` (and, in `GET /api/setup`, `onboarding.status` and
`mode.detail.onboarding`) is
`not_applicable` (no mode chosen), `pending`, `running` (the session id is
carried), `done` or `skipped`. The agent sets `done` with the
`onboarding_done` tool, from the onboarding session only. A worker whose
`TASK.md` no longer carries the onboarding marker is `done`. A running
conversation whose session was deleted reads `pending` again.
`mode.detail.onboarding_kind` (`onboarding.kind`) is `conversation`, or
`autonomous` for a worker
that `nerve init` set up with a task description: the next start of the daemon
runs its onboarding in one session without a person (source `cron`). While
onboarding is `pending`, Finish opens the conversation for either kind.

#### `POST /api/setup/onboarding/skip`

Body `{}`. Sets onboarding to `skipped` while it is `pending` or `running`; the
session stays. Answers the `GET /api/setup` body.

#### `POST /api/system/restart`

Restart the daemon — what `nerve restart` does, asked for over HTTP. Body
`{}`. The handler first waits for any save in flight to finish, so nothing
is mid-write when the process is signalled.

```json
Response: { "mode": "reload",      "generation": "6f1a0c2b9e4d7a31", "message": "Nothing needed a restart; the configuration was reloaded.", "command": null, "timeout_hint_seconds": 0 }
Response: { "mode": "restart",     "generation": "6f1a0c2b9e4d7a31", "message": "Restarting. This page reconnects on its own.", "command": null, "timeout_hint_seconds": 120 }
Response: { "mode": "restart",     "generation": "6f1a0c2b9e4d7a31", "message": "The container exits and Docker starts it again (restart: unless-stopped). If you stopped it with docker compose stop, run docker compose up -d.", "command": "docker compose up -d", "timeout_hint_seconds": 180 }
Response: { "mode": "unsupported", "generation": "6f1a0c2b9e4d7a31", "message": "This instance is managed by systemd. On the server run: systemctl restart nerve.service — this page reconnects by itself.", "command": "systemctl restart nerve.service", "timeout_hint_seconds": 300 }
```

| `mode` | When |
|---|---|
| `reload` | nothing needs a restart; the configuration was reloaded instead and no process was touched |
| `restart` | on a plain `nerve start` install a detached helper stops this process and starts a new one; inside the generated container the process exits and Compose restarts it. `NERVE_SUPERVISOR=exit` forces the latter |
| `unsupported` | under systemd (or `NERVE_SUPERVISOR=refuse`): nothing was started, and `command` is what the operator must run — under systemd `systemctl restart <unit>` with the unit read from the *leaf* of the process's cgroup (anything but a `.service` leaf, such as a transient scope, falls back to `nerve.service`), or `systemctl --user restart <unit>` when a systemd user manager (`user@<uid>.service`) started the process; otherwise the value of `NERVE_RESTART_COMMAND` from the service environment, or `null` when it is not set (the `message` then says to set it) |

`generation` is the boot id of the process that answered. **Poll `GET
/health` until it reports a different one** — the process being replaced
answers perfectly well while it shuts down, so waiting for any answer at all
accepts the old process. `timeout_hint_seconds` is how long a client should
wait before giving up.

| Response | When |
|---|---|
| `409` | a restart is already in progress (once per process) |
| `500` | the helper could not be started; the instance is still running and the message says to run `nerve restart` on the server |

Sessions survive the restart: the signing secret is pinned and persisted, and
nothing in the wizard rotates it. Allowed under lockdown, because a restart
writes no configuration.

### Tour

Whether the web panel offers its [tour](web-ui.md#tour) to the person who
asks. Each person has one state on each Nerve. Both routes need a signed-in
person: `403` for a system or MCP token.

#### `GET /api/tour`

```json
{"seen": false}
```

`seen` is `true` when the person started or skipped the tour, or was known to
this Nerve before it had the tour.

#### `POST /api/tour/seen`

Stores that the person has seen the tour. It takes no parameters, and a second
call changes nothing. Answers `{"seen": true}`.

### Settings

The Settings page of the panel. Each section is a set of configuration
fields, named by their dotted path. The routes use the guards of the setup
checklist: a signed-in person (a system or MCP token is `403`) on a claimed
instance.

#### `GET /api/settings/notifications`

```json
{
  "read_only_reason": null,
  "hosted": false,
  "fields": {
    "notifications.channels": { "value": ["web", "slack"], "state": "editable", "file": "settings.yaml", "reason": null },
    "notifications.levels.slack": { "value": "important", "state": "machine", "file": "config.yaml", "reason": null },
    "notifications.slack_channel_id": { "value": "C0123ABCD", "state": "editable", "file": "settings.yaml", "reason": null }
  },
  "slack": { "connected": true, "channel_name": "alerts" },
  "telegram": { "connected": false },
  "quiet_hours": { "timezone": "Europe/Berlin" }
}
```

The fields are `notifications.channels`, `notifications.levels.slack`,
`notifications.levels.telegram`, `notifications.slack_channel_id`,
`notifications.telegram_chat_id`, `notifications.default_expiry_hours`,
`notifications.max_redeliveries`, `quiet_start` and `quiet_end` (`HH:MM`, or
`""` for both when quiet hours are off). `state` is one of:

| State | Meaning |
|---|---|
| `editable` | `settings.yaml` states the value, or no file does. A change goes to `settings.yaml` |
| `machine` | `config.yaml` or `config.local.yaml` on this machine states it. A change goes to that file (`file`) |
| `managed` | a `${VAR}` reference sets it, or the instance is hosted (see below). `reason` says which; the page cannot change it |
| `read_only` | lockdown, or no configuration directory. `read_only_reason` and `reason` say why |

`hosted` is `true` when the control plane's channel gateway carries the chat
channels (`slack.mode: hosted`). Then:

- `slack.connected` is `true` while the agent has a Slack app that the
  control plane connected and a gateway stream can send for it. Notification
  cards go to the agent's notification channel, which an admin sets in the
  control plane, so `notifications.slack_channel_id` is `managed` and
  `slack.channel_name` is `null`.
- `notifications.levels.telegram` and `notifications.telegram_chat_id` are
  `managed`: a hosted instance has no Telegram.

In Socket Mode, `slack.connected` is `true` when Slack is on and has both
tokens, and `slack.channel_name` is the name of the configured channel when
Slack runs and answers `conversations.info`, else `null`.

`quiet_hours.timezone` is the time zone of the quiet hours (`timezone`).

#### `PUT /api/settings/notifications`

A partial body of `{path: value}`; an omitted field is not changed. Each value
is checked (`400 {detail, field}`), then the configuration validator checks
copies of the configuration files with the change applied: an error that the
files without the change do not have is `400`. Then each value goes to the
file it comes from (see `state`), a new value to `settings.yaml`, and the
configuration reloads. `null` or `""` for the Slack channel or the Telegram
chat removes the key. `quiet_start` and `quiet_end` take a 24-hour `HH:MM`
or `""`; after the change both must be set or both empty, with two different
times (`400` names the field to fix). A `managed` field is `409` with its
`field`; lockdown is `409`. The response is the `GET` body with `reload_errors`:
`{part: error}` for each part that did not reload, `{}` when all did.

```json
PUT /api/settings/notifications  { "notifications.channels": ["web", "telegram"], "notifications.levels.telegram": "important" }
```

#### `POST /api/settings/notifications/test`

Sends one `high` "Test notification" through the normal fan-out (so a
channel at `important` gets it too) and answers
`{notification_id, silenced, results: [{channel, delivered}]}`, one result
for each channel in `notifications.channels`, and one for `webpush` when a
browser has push on (`delivered`: a push service took it). In external mode
the `webpush` result is always there, and `delivered` says whether the
platform took the notification for push. `silenced` is true
when a silence rule matched, so only the panel shows it.

### Notifications

#### `GET /api/notifications?status=&type=&session_id=&limit=50`

The notifications that the web channel got, newest first. `status`
(`pending`, `answered`, `dismissed`, `expired`, `silenced`), `type`
(`notify`, `question`, `approval`) and `session_id` filter the list. `limit`
is at most 200.

```json
Response: {
  "notifications": [{ "id": "…", "session_id": "…", "session_title": "…", "type": "question", "title": "Deploy now?", "status": "pending", ... }],
  "pending_count": 3,
  "pending_answer_count": 1
}
```

`pending_count` is the number of pending notifications, the number that the
Notifications badge shows. `pending_answer_count` is the number of pending questions
and approvals among them. While it is more than 0, the tab title starts with
"!" (see [web-ui.md](web-ui.md#browser-alerts)). The filters and the limit do
not apply to the two counts.

Each row has all of these fields. Times are ISO 8601 in UTC. `options`,
`channels_delivered` and `metadata` are JSON as text: parse them.

| Field | Value |
|---|---|
| `id` | `ask-…` for a question, `approval-…` for an approval, `notif-…` for a `notify` |
| `session_id` | The session that sent it. `system` when Nerve sent it for no session |
| `session_title` | The title of that session, or `null` when it has no title or does not exist |
| `type` | `notify`, `question` or `approval` |
| `title`, `body` | Text, can be `""`. `body` is Markdown |
| `priority` | `low`, `normal`, `high` or `urgent`. An agent can write another text: treat it as `normal` |
| `status` | One of the `status` values above. A snoozed approval is `pending` |
| `options` | JSON text of a list of strings: the options of a question, or the option values of an approval. `null` for a `notify` and for a question without options |
| `answer` | The answer as text, or `null`. On a card that a review loop closed: `decided:` and the decision, such as `decided:accept`, or `superseded` when a new card took its place |
| `answered_by` | Where the answer came from: `web`, `telegram`, `slack`, `mcp`, or `review-loop` when a review loop closed its own card. `null` without an answer |
| `answered_at` | The time of the answer, or `null`. On a `pending` approval: an answer is running |
| `answered_by_actor_id` | Who answered, an actor id for [`GET /api/actors`](#actors). On a `pending` approval: who snoozed it last. `null` without an answer, and for an answer from a chat channel that names no person |
| `dismissed_by_actor_id` | Who dismissed it, an actor id, or `null` |
| `channels_delivered` | JSON text of a list with `web`, `telegram`, `slack` and `webpush`: the channels that got it. `[]` before the delivery, or `null` when none are recorded |
| `telegram_message_id`, `telegram_chat_id` | The Telegram card, as text, or `null`. The chat id is set only for a card with option buttons |
| `created_at` | The time of creation |
| `expires_at` | When a pending question or approval expires. `null` for a `notify` and for an offer to install a library skill, which does not expire |
| `redeliver_at` | When a snoozed approval comes back, or `null`. Use it only while the row is `pending`: an answer or a dismissal does not clear it |
| `redelivery_count` | Number: how often the approval came back after a snooze |
| `target_kind`, `target_id` | What an approval acts on: `mechanical-action`, `review-loop` or `library-install`, and the id of that action, loop or library skill. `null` for other types |
| `metadata` | JSON text of an object, `{}` when empty |

Keys of `metadata` (a key that does not apply is absent, and other keys can
occur):

- `plan_id`, `task_id`: the plan that waits for review and its task, on the
  notification that `plan_propose` and `plan_update` send.
- `option_labels`: an object from option value to button label, on an approval.
- `dispatch_error`: why the action of an answered approval failed, as a
  sentence for the person.
- `silenced_by`, `silence_reason`, `silence_pattern`: the rule that matched, on
  a `silenced` row.

The [`notification` event](#server--client) has other types: `options` is a
list or `null`, and `metadata` is an object with the keys that the sender gave,
such as `plan_id` and `task_id`, or absent. The labels of an approval are in
`option_labels`, beside `options`, with `target_kind` and `target_id`. The event
has no `expires_at`: read the row for it. A silenced row has `silenced: true`,
and an approval that comes back after a snooze has `redelivered: true` and
`redelivery_count`.

The event comes before the list has the row: the list has it after the delivery
to all channels, which can take some seconds with Slack or Telegram.
`GET /api/notifications/{id}` has it at once.

#### `GET /api/notifications/{id}`

One row, with the same fields and types as in the list, also `session_title`.
It also gives a row that the web channel did not get, which the list leaves
out. `404` when there is no such row.

#### `POST /api/notifications/{id}/answer`

Answers a pending question or approval as the signed-in person.

```json
Request:  { "answer": "approve" }
Response: { "notification_id": "…", "answered": true }
```

**A question** takes any text, also text that is not in `options`. The row
becomes `answered`, and the session that asked gets a message: the
[note](notes.md) `question <id> answered`, the question's title as a quote, and
the answer. It goes into the running turn when that turn takes messages, else
it runs as a turn of its own. For an external, archived or missing session, the
answer is only stored.

**An approval** takes one of the values in `options`, not a label. The server
runs the action on the target before it responds, and the session gets no
message. The usual values are `approve`, `decline` and `snooze_24h`. An action
can have its own: a review loop uses, for example, `accept`, `iterate:2`,
`abandon` and `remind_4h`. The row becomes `answered` also when the action
fails or does not know the value. The response is then the same, and the
`notification_answered` event has `dispatch_ok: false`. When the action gives a
reason, it is in `dispatch_error` of the event and of the row's `metadata`.

A review loop closes its card while the action runs. After the answer `accept`,
the row has `answer: "decided:accept"` and `answered_by: "review-loop"`, and two
`notification_answered` events go out: the first with these two values and
without `dispatch_ok`, the second with `accept`, `web` and `dispatch_ok: true`.

`snooze_24h`, and `remind_4h` for a review loop, keep the approval `pending`,
with `answer` `null`. `redeliver_at` is the time when it comes back, and
`expires_at` moves to `notifications.default_expiry_hours` after that. The
response is the same, and the event has `approval_status: "snoozed"` and
`snooze_until`. The approval still takes an answer or a dismissal before
`redeliver_at`. An approval that came back `notifications.max_redeliveries`
times and is snoozed again expires at `redeliver_at`.

| Status | `detail` | When |
|---|---|---|
| `409` | `Notification already answered or not found` | There is no such row, it is not pending, or an answer to the approval is already running |
| `503` | `Nerve is shutting down and did not run this message. Send it again when Nerve is back.` | The engine drains, and the answer to a question would start a turn. The question stays pending. An approval is not refused |

#### `POST /api/notifications/{id}/dismiss`

Dismisses a pending notification of any type and records the signed-in
person in `dismissed_by_actor_id`. Answers `{notification_id, dismissed: true}`,
or `409` when there is no such row, it is not pending, or an answer to the
approval is already running. Every dismissal with this route sends a
`notification_dismissed` event.

A question or an approval ends without an answer, as at expiry: the Telegram
and Slack cards get "🔕 Dismissed without an answer" and lose their buttons.
The session that asked a question gets an internal turn: the
[note](notes.md) `question <id> dismissed` and the question's title as a
quote, written by the person who dismissed it. An external, archived or missing session gets no turn. While
the engine drains, the dismissal of a question that would start a turn is
refused (`503`) and the question stays pending. An approval gets an
`approval-dismissed` record in the mechanical-actions audit log. A review loop
that waits on its card proposes a new card at its next reconcile tick, as it
does after an expiry.

#### `POST /api/notifications/dismiss-all`

Dismisses the pending `notify` rows only, and sends no event. Answers
`{dismissed: <count>}`.

### Web Push

The installable panel and its push notifications (see
[web-ui.md](web-ui.md#push-notifications) and
[config.md](config.md#web-push)). The subscription routes need a signed-in
person (a system or MCP token is `403`), and a person sees and removes only
their own browsers.

The subscription routes exist in local mode only. In external mode the
platform delivers Web Push: Nerve registers only the manifest route, and the
panel uses the gateway's routes below `/_nerve/push/`. Nerve does not create,
read or use a VAPID key or push subscriptions for Web Push, and sends no push. For each notification that `notifications.levels.webpush`
lets through, the fan-out sends the `platform_notify` operation on a hosted
channel connection that advertises it. The operation holds the notification
id, type, title (at most 120 characters), the first 3 lines of the body that
are not blank (at most 180 characters), priority, the silent flag after quiet
hours, and the agent name. The fan-out does not wait for a stream and does
not retry. When the gateway takes the operation, the notification counts as
delivered to `webpush`; with no such connection, or another outcome, it does
not.

#### `GET /api/manifest.webmanifest`

The web app manifest of the panel. It needs no sign-in, because the browser
fetches it without the panel's token. `name` and `short_name` are the agent's
name: the name line of `IDENTITY.md`, else `NERVE_DISPLAY_NAME`, else
"Nerve". The icons are Nerve's app icon at 192 and 512 px, and a full-bleed
512 px tile with `purpose: maskable` for launchers that cut their own shape.

#### `GET /api/push/subscriptions`

```json
{
  "public_key": "BKx9...q3M",
  "subscriptions": [
    { "id": 3, "endpoint": "https://fcm.googleapis.com/fcm/send/f1LsxkKphfQ", "level": "important",
      "user_agent": "Mozilla/5.0 (Linux; Android 15) Chrome/141.0", "created_at": "2026-11-07T08:00:00+00:00",
      "last_success_at": null }
  ]
}
```

`public_key` is the VAPID public key (base64url) that a browser subscribes
with. `last_success_at` is when a push service last took a notification for
the browser.

#### `POST /api/push/subscriptions`

The body is `PushSubscription.toJSON()` of the browser and a level:
`{endpoint, keys: {p256dh, auth}, level}`. `level` is `important` (the
default) or `all`. The endpoint must be an https URL of a browser push
service (`fcm.googleapis.com`, `updates.push.services.mozilla.com`,
`*.push.apple.com`, `*.notify.windows.com`) on the default port, with at most
2048 characters; `p256dh` must be a point on P-256 and `auth` 16 bytes.
Otherwise `400`. A second
`POST` for the same endpoint changes its keys and level; a `POST` of another
person moves the browser to that person. `409` when the person has 20
browsers already. The answer is the browser as in the list.

#### `DELETE /api/push/subscriptions/{id}`

Turns push off for one browser of this person. `404` when the person has no
browser with this id.

### Actors

An actor is *who* something is attributed to: a person, or the agent's system
principal. Sessions, messages, task events, notifications, silences, plans,
workflow runs, review loops, review-loop decisions, wakeups and cron run logs
store an actor id, never a name, so this is where a name is looked up at
render time. A rename changes
every label and moves no stored row.

```json
{ "id": "…", "kind": "human", "display_name": "Alice", "username": "alice" }
```

| Endpoint | Does |
|---|---|
| `GET /api/actors` | `{ "actors": [...] }`, oldest first. One row per person plus the system principal, so a single call labels a whole list |

`kind` is `human`, `system`, or `agent` for another agent that the gateway
admits on the MCP endpoint in external mode.

`display_name` can be `null`.

`username` is the login name of the account behind a human actor, or `null` for
the system principal and for an account that has not been given one. It is here
so a label can fall back to it when `display_name` is empty, and it is the same
name every signed-in account already sees on `/accounts`.

Otherwise this is an identity, not an account: nothing else from `accounts`
appears here (no `enabled`, no `has_password`, no credential state), and an
actor need not have an account at all — the system principal does not. A
disabled person's actor is still readable, because their history stays in the
UI after their access ends.

### Sessions

#### `GET /api/sessions?offset=0`
Sidebar feed: one page of conversations plus every starred session.

`sessions` is a single page of the conversation feed (page size = `sessions.sidebar_page_size`, default 50; `0` = unlimited). The window covers only non-archived, non-system (cron/hook), non-starred rows, so cron traffic can never displace conversations. On the first page (`offset=0`) all starred sessions are prepended in full and are never truncated; pass the returned `next_offset` back as `?offset=N` to load subsequent pages. `archived_count`/`system_count` are the collapsed-group badge counts, and `has_more`/`next_offset` drive the "…" load-more control.

The first page also contains every non-archived session that needs the user, of any source and outside the page window, so a later page can repeat one of them. A cron session with a pending plan is an example. `has_more`, `next_offset` and the counts do not include these rows.

Each row of this list, and of the archived, system and search lists, has an `attention` object:

| Field | Type | Meaning |
|---|---|---|
| `questions` | integer | Pending `ask_user` questions of the session. |
| `approvals` | integer | Pending approvals (`propose_action`) of the session. |
| `plans` | integer | Pending plans that the session proposed in the last `sessions.plan_attention_days` days (default 7, `0` = no limit). [`GET /api/plans`](#plans) also has the older ones. |
| `awaiting_input` | boolean | A question inside a running turn (equal to `awaiting_input` of the row). |
| `review` | boolean | The newest review loop of the session waits for a decision. |

A session needs the user when a count is above zero or a boolean is true.

```json
Response: {
  "sessions": [{
    "id": "main", "title": "Main", "source": "system", "updated_at": "...",
    "attention": { "questions": 1, "approvals": 0, "plans": 0, "awaiting_input": false, "review": false }
  }],
  "archived_count": 12,
  "system_count": 3,
  "has_more": true,
  "next_offset": 50
}
```

#### `GET /api/sessions/search?q=`
The non-archived sessions, of any source, whose title contains `q`: at most
100, the last updated first. In `q`, `%` stands for any text and `_` for any
character. `422` without `q`, `400` when it is blank.

```json
Response: { "sessions": [{ "id": "a1b2c3d4", "title": "Flaky checkout test", "updated_at": "...", "...": "..." }] }
```

#### `GET /api/sessions/archived?offset=0`
One page of archived **conversations** — system/cron sessions are excluded. Fetched only when the sidebar's Archived group is expanded.

```json
Response: { "sessions": [{ "id": "a1b2c3d4", "title": "Old chat", "status": "archived", "updated_at": "..." }], "has_more": false, "next_offset": 7 }
```

#### `GET /api/sessions/system?offset=0`
One page of live (non-archived) system/cron/hook sessions. Fetched only when the sidebar's System chats group is expanded.

```json
Response: { "sessions": [{ "id": "cron-1", "title": "task-heartbeat", "source": "system", "updated_at": "..." }], "has_more": false, "next_offset": 3 }
```

#### `POST /api/sessions/{id}/unarchive`
Restore an archived session to idle so it resurfaces at the top of the conversation feed. Returns 404 if the session doesn't exist.

```json
Response: { "unarchived": true }
```

#### `POST /api/sessions`
Create a new session.

```json
Request:  { "title": "My Session", "model": "claude-opus-5-6", "effort": "medium" }
Response: { "id": "a1b2c3d4", "title": "My Session", "source": "web", "effort": "medium", "created_by_actor_id": "…", "caused_by_actor_id": "…" }
```

`backend` and `model` take the values of [`GET /api/models`](#models). Without
`backend`, the session uses `agent.backend`, and without `model`, the default
model of its backend.

`effort` is the session's reasoning effort: `low`, `medium`, `high`, `xhigh`
or `max`. Omitted or `null` means Default: `agent.effort`, or
`agent.cron_effort` for cron and hook turns. An unknown level answers `400`.
`persistent` asks for Codex's Persistent mode, in which one turn stays open
for hours. Only a chat of the web UI on a Codex model that lists the mode
takes it: `400` otherwise, `503` while Codex cannot say which models list it
(see [Persistent mode](config.md#persistent-mode-per-chat-effort)).
Every session payload carries `effort` (`null` for Default). The runtime gets
it when the session's client is built (Claude: `--effort`), and the
sub-agents and workflow agents it starts inherit it unless a call or an agent
definition asks for its own level (see
[Sub-agents](agents.md#effort)). A per-run effort (a workflow run's, a cron
job's `effort` in jobs.yaml) still wins over the session's.

`context_window` gives a new Claude session its own context window, so that
its first turn already runs with it: a number of tokens or a size such as
`"600k"` or `"1M"`, at least 100,000. Omitted or `null` means the default
(`agent.context_window`, else what the CLI picks). A value that is no size,
and a size for a backend without the setting, answer `400`. It is the same
setting as `context_window` of
[`PATCH /api/sessions/{id}`](#patch-apisessionsid), which changes it later.

`created_by_actor_id` is an actor id for [`GET /api/actors`](#actors), not an
account id. It is `null` for legacy rows and sessions caused by an unidentified
external person. Every session payload carries the field.

Session payloads also carry `caused_by_actor_id`: the session's cause, on
whose behalf all agent work in the session runs. Nerve sets it when it creates
the session and never changes it (an actor id, or `null` when unknown). See
[Attribution](accounts.md#attribution).

`title_source` says who chose the title: `placeholder` (the first words of the
first message), `generated` (the model's title from it), `fork` ("Fork of …"),
`outcome` (the model's title from what the session did, see
`agent.outcome_titles`), `manual` (a person renamed it), or `null` (the code
that created the session named it, or nothing has yet). After the first
message, Nerve renames a session on its own only from `placeholder`,
`generated` and `fork`.

Session list rows carry `pending_wakeup_at`, the fire time of the session's
pending wakeup or deferred message (`null` when there is none), with
`pending_wakeup_created_by_actor_id` (who scheduled it: a person, or the
system actor when the agent did) and `pending_wakeup_caused_by_actor_id` (on
whose behalf it was scheduled; the turn that it fires runs for the session's
cause). The `session_running` and `wakeup_changed` WebSocket events carry the
same three fields.

Session payloads also carry where the session comes from:

- `trigger`: the kind of event that started the session. One of `chat` (a
  person in the web UI, also the onboarding conversation, forks and
  [the start of a task](#post-apitasksidstart)), `api`
  (`/api/chat`, other REST callers, webhooks), `slack`, `telegram`, `email`,
  `cron` (cron jobs and "Run later" with a delay), `plan` (plan implementation and planner
  sessions), `workflow` (workflow runs and review loop legs), `external` (MCP
  satellite sessions, also the sessions of a person's MCP client in external
  mode and the sessions that its `agent_send` starts, and imported threads),
  `system` (the autonomous
  onboarding) and `unknown`. The code path that
  creates the session sets it once; it does not come from `source`. A
  session from before this field gets a value derived from `source`, its id
  and its channel mapping.
- `origin_label`: one short sentence for display, for example
  `"Started from Slack #general"` or `"Started by cron job daily-digest"`.
- `origin_detail`: an object with the details that apply, each optional:
  `channel`, `channel_name`, `thread`, `cron_job`, `run_later`, `plan_id`,
  `task_id`, `fork_of`, `workflow_run`, `client`, `hook`, `tool` (the tool
  that started the session: `agent_send`, see
  [The hand-off tools](external-mcp.md#the-hand-off-tools), or
  `session_create`, see [agent-sessions.md](agent-sessions.md)),
  `idempotency_key` (the key of the `agent_send` message or the
  `session_create` call that started the session, when it had one),
  `spawned_by` (the session that started this one with `session_create`).
  A session that `session_create` started has the `source` `agent`, the
  `trigger` of the session that started it, and the detail of that
  session's origin tag (for example `cron_job`). Its `origin_label` is
  "Started by another session".

`POST /api/sessions` gives `chat` when `source` is `web` (the default) and
`api` for another `source`. `POST /api/chat` with a new `session_id` gives
`api`. `POST /api/sessions/run-later` changes a session
without messages to `cron` for a delay, and to `chat` for `none`.

Rows also carry `is_running` (the orchestrator's turn is in flight),
`has_background_tasks` (sub-agents or background tasks are still live) and
`background_count` (how many). The two are independent: agents can run
between turns. See [Sub-agents and background tasks](agents.md). A session
with a [review loop](review-loops.md) also has `review_loop`, its newest one:
`id`, `status`, `iteration`, `max_iterations`, `failure_reason`, `budget_usd`,
`spent_usd` and `updated_at`. `POST /api/sessions` with a `review_loop` answers
with its id in `review_loop_id`. Nerve looks for `review_loop` in the newest 100
loops and the open ones, and leaves it out when it cannot read them, so a
session without it can still have a loop.

The payloads of Codex sessions (`backend` is `codex`) carry `codex_daybreak`
(boolean): the chat's Daybreak switch, see
[Daybreak](config.md#daybreak-per-chat-switch). The payloads of other
sessions do not have the key. `POST /api/sessions` takes
`codex_daybreak: true` to create a Codex session with the switch on. It
answers `400` when the session is not a Codex session, and when its model has
no Daybreak program for the signed-in Codex account.

The payloads of all other sessions carry `langfuse_trace` (boolean): whether
[Langfuse](observability.md) traces the session when `langfuse.sessions` is
`opt_in`.

#### `GET /api/sessions/{id}`
Get a session, with the fields of a session of `POST /api/sessions`. `404` for
an unknown session.

#### `GET /api/sessions/{id}/messages?limit=100`
Get messages for a session.

```json
Response: {
  "messages": [{
    "id": 1, "session_id": "a1b2c3d4", "role": "user", "content": "...", "blocks": null,
    "channel": "web", "created_at": "2026-12-01 09:00:00", "actor_id": "…",
    "external_id": null, "native_turn_id": null
  }],
  "last_usage": { "input_tokens": 12, "output_tokens": 340, "max_context_tokens": 200000, "num_turns": 1, "...": "..." }
}
```

`role` is `user` or `assistant`. `created_at` is UTC: `YYYY-MM-DD HH:MM:SS`, or
ISO 8601 in an imported message. `external_id` is the key of an imported or
copied message, and `native_turn_id` the turn of the runtime. `last_usage` is
the usage of the last turn, as the runtime gives it, with `max_context_tokens`,
`num_turns` and, when the runtime measured it, `context_tokens`. It is `null`
before the first turn.

`blocks` has the parts of the message in their order, or is `null` when the
message has none, and when [retention](config.md#retention) removed
them. A block has a `type`:

| `type` | Other fields |
|---|---|
| `text`, `thinking` | `content` |
| `tool_call` | `tool`, `tool_use_id`, `input`. With output: `result`. When the call ended: `is_error`. A command that was interrupted can have a part of its output in `result`, without `is_error`. A call that started an agent: `agent_id`. A `Workflow` call: `workflow`, its progress tree as in an [AgentView](#agents), as it was at the end of the turn (`status` can be `running`), then as it was at the end of the workflow. A tool with a view (see [MCP Apps](mcp-apps.md)): `mcp_app`, and with a result `mcp_app_result`, but not when the call was stopped or refused. |
| `image`, `file` | `url`, `filename`, `media_type` |
| `wakeup` | None. The turn came from a wakeup. |
| `auto` | None, or `triggers` (`agent_id`, `label`, `kind` and `status` of each ended agent) and `more`, the number of the others. The runtime started the turn. |
| `model_change` | `from`, `to`, `downgrade` (`true` when the new model is of another family than the model of the session) |
| `library_decision` | `proposal`, `item`, `state` (`approved`, `rejected`, `changes_requested` or `drafted`), `version` (`null` without an approval), `comment`, `decided_at` |

`actor_id` is who supplied the message: the signed-in person who typed it, or
the system principal for a prompt Nerve composed itself. It is `null` on
Slack, Telegram, and imported Codex human input until identity mappings exist;
on assistant/tool output; and on legacy history. `channel` stays transport
provenance and is never identity. See
[Accounts and identity](accounts.md) for what is and is not attributed.

**Pages.** With one of the parameters `before`, `max_blocks` or `max_bytes`,
the response is a page of the newest messages, oldest first. Without them, the
response stays as above.

| Parameter | Meaning |
|-----------|---------|
| `limit` | The maximum number of messages in the page. |
| `max_blocks` | The maximum number of blocks in the page. A message counts as at least one block. |
| `max_bytes` | The maximum bytes of stored `content` and `blocks` in the page. |
| `before` | A message id. The page holds the messages before that message, in the order `(created_at, id)`. An id that is not a message of this session gives an empty page. |

The page stops before the first message that does not fit, but it always holds
one message if the session has one. The response adds `has_more`: `true` when
the session has messages before the first message of the page. To read the
previous page, send the `id` of the first message as `before`. A page without
`before` also has `history_calls`: the `TodoWrite`, `TaskCreate`,
`TaskUpdate`, `TaskList` and `TaskGet` tool call blocks of the assistant
messages before the page, among the last 100 messages of the session, oldest
first. The web panel rebuilds its todo and task panels from them.

```json
GET /api/sessions/{id}/messages?limit=30&max_blocks=400&max_bytes=6000000
Response: { "messages": [...], "last_usage": {...}, "has_more": true, "history_calls": [{ "type": "tool_call", "tool": "TodoWrite", ... }] }
```

#### `DELETE /api/sessions/{id}`
Delete a session (cannot delete "main"). Disconnects any active SDK client before deletion.
The delete removes the session's events, its agent records and
transcripts, and what its widgets saved (see [Widgets](#widgets)). Nerve
records the delete in
`session_deletions` with the signed-in person as actor and cause (see
[Session changes](accounts.md#session-changes)).
While a turn of the session runs, a message waits in its turn queue, or a
background continuation of the runtime runs, the delete answers `409`: stop
the session first. The delete expires the
session's pending questions; the notification rows stay. A turn never creates
a deleted session again: a run in it is refused.

#### `PATCH /api/sessions/{id}`
Update `title`, `starred`, `model`, `effort`, `context_window`,
`parent_session_id`, `codex_daybreak` or `langfuse_trace`. `effort` takes a level, or `null` (or `""`) to go back to
Default; an unknown level answers `400`. It also takes `persistent`, as on
create, checked against the model that the session has after the update.
`context_window` is how full this session's context gets before its runtime
compacts the conversation: a number of tokens from `100000`, also written
`"400k"` or `"1M"`, or `null` (or `""`, `"auto"`) to go back to the default
(the configured size, else the runtime's own choice). Anything else
answers `400`, and so does a size for a session whose backend takes none
(only Claude sessions take one). The size that a cron job names for its
session comes before it. Every session payload carries `context_window`, in
tokens (`null` for the default). A
`model`, `effort` or `context_window` change
recreates the session's runtime on its next turn (the conversation resumes),
which would end its live
background agents: while any run it answers `409` with
`{"detail": {"code": "live_background_agents", "message": "…", "live": 2}}`.
A `title` sets the session's `title_source` to `manual`, so Nerve no longer
renames it on its own. `null` takes the title away, so a session can have the
`title` `null`.

`codex_daybreak` (boolean) sets the chat's Daybreak switch from its next
message on. It answers `400` for a session that is not a Codex session, and
for `true` when the session's model (the `model` of the same request, if
any) has no Daybreak program for the signed-in Codex account; `503` for
`true` while the Codex model catalog cannot be read. A `model` change to a
model without a program turns the switch off: the response then has
`codex_daybreak: false` and a `codex_daybreak_notice` sentence for the
person.

`langfuse_trace` (boolean) turns tracing of the session on or off (see
[Observability](observability.md)). It answers `400` for a Codex session.

The answer is the session as it is stored: without `origin_label`, with
`origin_detail` as JSON text or `null`, and with `trigger` `null` for a session
from before that field.

#### `POST /api/sessions/{id}/regenerate-title`
Retitle the session with `agent.title_model` from its first request and its
last reply (a fork's own, with the parent's title), replacing any title, and
broadcast `session_updated` to every client. Works whether or not
`agent.outcome_titles` is on. Errors: `404` unknown session; `502` no title
could be made (no API credential, a failed call, an empty conversation).

```json
Response: { "title": "Flaky checkout test timeout" }
```

#### `GET /api/sessions/{id}/status`
Session status with lifecycle info.

```json
Response: {
  "session_id": "a1b2c3d4",
  "status": "active",
  "is_running": true,
  "background_count": 2,
  "sdk_session_id": "8fbba4a4-...",
  "connected_at": "2026-02-27T12:00:00+00:00",
  "parent_session_id": null,
  "message_count": 42,
  "total_cost_usd": 0.0
}
```

#### `POST /api/sessions/fork`
Fork a session, optionally from a specific message point (`at_message_id` is
a numeric message row id as a string). The fork branches the source's
*native* conversation on its first turn (Claude `--fork-session` +
`--resume-session-at`; Codex `thread/fork` + `lastTurnId`) and is created
pre-populated with the source's messages up to the fork point, so the new
chat displays exactly the history the agent remembers.

The fork stores the source's native id and the fork turn when it is created
(`fork_source_native_id`, `fork_source_turn_id`). A fork of the whole chat
branches at the source's last completed turn, so a turn that the source
completes later is neither copied nor known to the fork's agent (history
from before per-turn recording is forked whole). Each start of the fork's
runtime branches from the stored source until a turn completes in the fork's
own conversation. A stop, a crash, a restart, an archive, or a later change to
the source does not change what the fork branches from. If the source
conversation no longer exists, the fork's next turn fails with a message
that says so, and the message after it starts a new conversation.

What the source's widgets saved (see [Widgets](#widgets)) is not copied:
the widgets of the fork start as the agent wrote them.

Errors: `404` unknown source; `409` not forkable — the source has no native
conversation yet (no completed turn), its backend no longer has that
conversation (Claude Code deletes transcripts older than its
`cleanupPeriodDays`), or the anchor message has no native turn mapping
(sessions predating per-turn recording can only be forked whole).

```json
Request:  { "source_session_id": "main", "at_message_id": "42", "title": "My Fork" }
Response: { "id": "fork-a1b2c3d4", "title": "My Fork", "source": "web", "status": "created", "parent_session_id": "main", "message_count": 12 }
```

#### `POST /api/sessions/{id}/resume`
Resume a stopped or idle session (must have a stored `sdk_session_id`). A
`stopped`, `idle` or `error` session goes to `created`; any other status (for
example `active`, while a turn runs) stays as it is. The next message resumes
the stored native conversation.

```json
Response: { "id": "a1b2c3d4", "status": "created", "sdk_session_id": "..." }
```

#### `POST /api/sessions/{id}/archive?force=false`
Archive a session and its whole subtree of child sessions, deepest first
(soft delete, cannot archive "main"). Disconnects any active SDK client. A
session that cannot be archived is listed in `skipped` with the reason, and
its ancestors stay: `session is running` (a turn is in flight) or
`background agents running` (archiving would stop them). `?force=true`
archives those too; their agents end as `interrupted` (`archived`).
`archived` is `false` when nothing was archived.

An archive deletes the session's pending wakeups (a "Run later" message
included) and expires its pending questions. Approvals stay pending, because
their answer acts on their target, not on the session. No turn runs in an
archived session: a wakeup or a queued message is refused, an answer is
stored but starts no turn, and a channel message goes to a new session. Only these
open an archived session again, each with an `unarchived` event: the
unarchive endpoint, a star, and a person's own message into it (the web chat,
`POST /api/chat` with its `session_id`, "Run later", a plan revision request
for a plan that it proposed). The archive itself is refused (`session is
running`) while a turn runs or waits, or while a background continuation of
the runtime runs. A route that would run a turn in an archived session
answers `409` with `{"detail": "...", "reason": "archived"}`.

```json
Response: { "archived": true, "archived_ids": ["a1b2c3d4"], "skipped": [{ "id": "e5f6a7b8", "reason": "background agents running" }] }
```

#### `GET /api/sessions/{id}/events?limit=50`
Get session lifecycle event log (newest first).

```json
Response: {
  "events": [
    { "id": 4, "session_id": "abc", "event_type": "title_changed", "details": { "title": "Launch plan", "previous": "abc" }, "actor_id": "…", "caused_by_actor_id": "…", "created_at": "..." },
    { "id": 3, "session_id": "abc", "event_type": "idle", "details": { "resumable": true }, "actor_id": null, "caused_by_actor_id": null, "created_at": "..." },
    { "id": 2, "session_id": "abc", "event_type": "started", "details": { "sdk_session_id": "..." }, "actor_id": null, "caused_by_actor_id": null, "created_at": "..." },
    { "id": 1, "session_id": "abc", "event_type": "created", "details": { "source": "web" }, "actor_id": "…", "caused_by_actor_id": "…", "created_at": "..." }
  ]
}
```

`actor_id` is who made the change and `caused_by_actor_id` is on whose behalf
(actor ids for [`GET /api/actors`](#actors)). Both are `null` for an event that
records the state of the runtime, for a change with no known person, and for
legacy rows. The event types and their details are in
[Session changes](accounts.md#session-changes).

#### `GET /api/sessions/{id}/context`
What fills the session's context window. With a live Claude runtime
(`live: true`), the runtime measures it: `categories` are the parts of
`total_tokens` (system prompt, tools, skills, messages, and so on; categories
with no tokens and tools that load only on demand are not in the list), and
`auto_compact_threshold` is where the runtime compacts by itself (`null` when
auto-compact is off). Otherwise (`live: false`: a Codex session, no live
runtime, or a runtime that did not answer) the totals are those of the end
of the last turn, as the context bar shows them (what the runtime measured
then, else an estimate from the turn's usage), and `categories` is empty.
`can_compact` is `true` when the session's backend can compact (Claude and
Codex) and it has a live runtime or a stored conversation (not for archived
or satellite sessions). `window` is the session's context window setting, sizes in tokens:
`supported` (its backend takes a size), `picked` (the session's own, set with
`PATCH /api/sessions/{id}`), `job` (the size its cron job names, which comes
first) and `default` (the configured size, `agent.context_window`); `null`
where nothing names a size. A changed size shows in `max_tokens` after the
session's next turn.
`404` for an unknown session.

```json
Response: {
  "session_id": "a1b2c3d4", "live": true, "can_compact": true,
  "window": { "supported": true, "picked": null, "job": null, "default": null },
  "total_tokens": 20237, "max_tokens": 200000, "auto_compact_threshold": 167000,
  "categories": [
    { "name": "System prompt", "tokens": 170 },
    { "name": "System tools", "tokens": 15149 },
    { "name": "Skills", "tokens": 1715 },
    { "name": "Messages", "tokens": 3203 }
  ]
}
```

#### `POST /api/sessions/{id}/compact`
Compact the conversation: the runtime replaces the earlier messages with a
summary, which frees context. The transcript in Nerve does not change. When
the session has no live runtime, the compact starts one that resumes the
conversation, as a message does. The compact runs as a turn: it takes the
session's run lock, the session shows as running, and Stop ends it. Its cost and usage are recorded as for any
turn, with no message. Its usage (the `done` event and the session's last
usage) has `context_tokens`, the context use after the compact: measured by
Claude, estimated by Codex until the next message.
A compact that compacts records the session event `compacted` with the
person as actor and cause (see [Session changes](accounts.md#session-changes)).
Responds with the `GET /api/sessions/{id}/context` shape, measured again.

Errors are `{"detail": {"code": "…", "message": "…"}}`: `404`
`session_not_found`; `409` `unavailable` (`can_compact` is `false`), `busy` (a
turn runs or waits), `nothing_to_compact` (the runtime has no messages yet;
its answer is not shown in the chat) or `stopped`; `502` `failed` (the
runtime reported an error); `503` `not_accepting_turns` (Nerve shuts down).
While the session is being archived or deleted, the `409` is
`{"detail": "…", "reason": "archived"}` (or `deleted`). A session that is
archived already answers `409` `unavailable`, and a deleted one `404`.

#### `POST /api/sessions/{id}/side-question`
Ask a question about the conversation without adding to it (`/btw` in the web
UI). The model answers from the conversation and has no tools. It works while a
turn runs, and does not disturb it. Question and answer are not stored: a
client that asks a follow-up sends the earlier ones in `history`.

```json
Request:  { "question": "Which retry delay did we pick?",
            "history": [{ "question": "…", "answer": "…" }] }
Response: { "answer": "It doubles from 0.5 s up to 30 s." }
```

A question has 1 to 8,000 characters, an answer in `history` at most 40,000,
and `history` at most 10 items (`422` otherwise). When the client closes the
request, the question ends. The cost counts in the session's cost: a Codex
question at once, a Claude question with the next turn. When no turn follows
before the Claude runtime stops, the cost of its questions is not recorded.

A Claude question runs in the chat's own runtime. A Codex question runs in a
temporary copy of the thread, in its own process without MCP servers, at
effort `medium` or lower; it needs Codex CLI 0.177.0 or later. When the chat
has no live runtime, the question starts one that resumes the conversation, as
a message does.

Errors are `{"detail": {"code": "…", "message": "…"}}`: `404`
`session_not_found`; `409` `unavailable` (the session has no conversation, its
runtime no longer has it, or its backend takes no side question) or `busy`
(three questions of the session run already); `502` `failed` (the runtime
reported an error or gave no answer within 2 minutes); `503`
`not_accepting_turns` (Nerve shuts down).

### Models

#### `GET /api/models`

The backends of this agent and the models that a person can select.

```json
Response: {
  "default": "claude-opus-5-6",
  "defaults": { "claude": "claude-opus-5-6", "codex": "gpt-6-astra", "antigravity": "gemini-4-neon" },
  "models": [
    { "id": "claude-opus-5-6", "provider": "anthropic", "backend": "claude" },
    { "id": "claude-haiku-5-5", "provider": "anthropic", "backend": "claude" }
  ],
  "backends": {
    "default": "claude",
    "options": [
      { "id": "claude", "label": "Claude", "model": "claude-opus-5-6", "models": ["claude-opus-5-6", "claude-haiku-5-5"],
        "available": true, "fork": true, "context_window": true, "compact": true, "side_question": true },
      { "id": "codex", "label": "Codex", "model": "gpt-6-astra", "models": ["gpt-6-astra"],
        "available": false, "reason": "Codex is not authenticated. ...",
        "fork": true, "context_window": false, "compact": true, "side_question": true,
        "daybreak_programs": {}, "persistent_models": [] }
    ],
    "diagnostics": { "codex": { ... }, "antigravity": { ... } }
  },
  "effort_default": "xhigh",
  "effort_levels": { "claude-opus-5-6": ["low", "medium", "high", "xhigh", "max"], ... },
  "context_window_default": null,
  "ollama": { "enabled": false, "routable": false, "available": false }
}
```

| Field | Value |
|---|---|
| `models` | The models of the available backends: first Claude, then Codex, Antigravity and Ollama. `provider` is `anthropic`, `openai`, `google` or `ollama`. `backend` is `claude`, `codex` or `antigravity`. An Ollama model has the backend `claude` |
| `defaults` | The default model of each of the three backends, also of a backend that is not available or not in `options` |
| `default` | The default Claude model, the same as `defaults.claude` |
| `backends.default` | The backend of `agent.backend`, or `claude` when that backend is not available |
| `backends.options` | One object for each backend, see below |
| `backends.diagnostics` | The result of the last check of Codex and of Antigravity, for a diagnostics page. The keys change with the backend and its state |
| `effort_default` | The effort of a chat without its own effort (`agent.effort`) |
| `effort_levels` | The effort levels of each Claude model, the weakest first. `[]` for an Ollama model, which has no effort. A model that is not in the object (Codex, Antigravity) takes each level |
| `context_window_default` | The context window of a chat without its own, in tokens (`agent.context_window`), or `null` when the runtime selects it |
| `ollama` | `enabled`: Ollama is on in the configuration. `routable`: the proxy that it needs is on too. `available`: the Ollama server gave at least one model |

Fields of an object in `backends.options`:

| Field | Value |
|---|---|
| `id`, `label` | `claude`, `codex` or `antigravity`, and the name to show |
| `model` | The default model of the backend |
| `models` | The model ids of the backend, without the Ollama models. The list is not empty when the backend is not available |
| `available` | Whether a session can start. Always `true` for `claude`, which the server does not check |
| `reason` | Why the backend is not available, else `null`. `claude` does not have this key |
| `fork`, `compact`, `side_question`, `context_window` | Whether a chat on this backend can be forked, can be compacted, takes a side question, and takes its own context window |
| `daybreak_programs` | Only `codex`: an object from model id to its [Daybreak](config.md#daybreak-per-chat-switch) program |
| `persistent_models` | Only `codex`: the models that take the effort `persistent` |

**A backend that is not available** is not an error of this request. The
backend stays in `backends.options` with `available: false` and a `reason`, and
`models` has none of its models. `codex` is always in `options`. `antigravity`
is there only when its SDK is installed, or when `agent.backend` or
`agent.cron_backend` selects it.

**The default model** is `defaults[backends.default]`, on the backend
`backends.default`. Do not use `default` for this: it is always a Claude model.
A request that names no backend uses `agent.backend`, also when that backend is
not available and `backends.default` is `claude`. To get the default of this
response in each case, send its `backend` and `model`.

**To select a model**, send its `id` as `model` and its `backend` as `backend`
to [`POST /api/sessions`](#post-apisessions), to
[`POST /api/tasks/{id}/start`](#post-apitasksidstart) or to
[`POST /api/plans/{id}/approve`](#post-apiplansidapprove). An unknown backend,
or a model that Codex or Antigravity does not have, gives `400`. A backend that
is not available gives `503`. The server does not check a Claude model: with an
unknown one, the turn fails. `PATCH /api/sessions/{id}` takes a `model` of the
session's backend and no `backend`, because a session keeps its backend.

The server keeps the result of a backend check for 60 seconds. A request that
starts a new check can take some seconds.

### Modified Files

#### `GET /api/sessions/{id}/modified-files`
List files modified during a session with diff stats. Reads from `session_file_snapshots` table and compares against current file content on disk.

```json
Response: {
  "files": [
    { "path": "/home/user/project/foo.py", "short_path": "project/foo.py", "status": "modified", "stats": { "additions": 15, "deletions": 3 }, "created_at": "2026-03-04T07:00:00Z" }
  ],
  "summary": { "total_files": 1, "total_additions": 15, "total_deletions": 3 }
}
```

#### `GET /api/sessions/{id}/file-diff?path=...&context=4`
Compute a unified diff for a single file against its session baseline snapshot. Returns structured hunks with line numbers for GitHub PR-style rendering. For markdown files (`.md`, `.markdown`) the response also carries `markdown_content` — the post-change file content (original content for deleted files) used by the UI's rendered-preview toggle — plus `markdown_truncated` when it was cut at the diff line limit. Both are `null`/`false` for other file types.

Every diff of Nerve (this route, the counts of `modified-files`, and the
changes of a library skill) has the same line rules. A line ends at `\n`,
`\r\n` or `\r`; other characters (U+2028, U+0085, a form feed) stay in
their line. A file that ends with a line end has no empty line after it. A
hunk line that starts with `---` or `+++` (a removed `--` line, an added
`++` line) is a line of the change. `stats` counts the whole change; only
`hunks` and `patch` stop at 2000 lines, and then `truncated` is true.

```json
Response: {
  "path": "/home/user/project/foo.py",
  "short_path": "project/foo.py",
  "status": "modified",
  "binary": false,
  "stats": { "additions": 15, "deletions": 3 },
  "hunks": [
    {
      "old_start": 10, "old_count": 5, "new_start": 10, "new_count": 7, "header": "class Foo:",
      "lines": [
        { "type": "context", "content": "    def bar(self):", "old_line": 10, "new_line": 10 },
        { "type": "deletion", "content": "        return None", "old_line": 11 },
        { "type": "addition", "content": "        return 42", "new_line": 11 }
      ]
    }
  ],
  "truncated": false,
  "markdown_content": null,
  "markdown_truncated": false
}
```

### Chat

#### `POST /api/chat`
Send a message and get the complete response (non-streaming).

```json
Request:  { "message": "Hello", "session_id": "main", "client_msg_id": "4b6f0c1e-2a1d-4c8e-9a51-0e2b7c4d9f10" }
Response: { "response": "Hi there!", "session_id": "main" }
```

`client_msg_id` is optional: a retry with an id the session saw in the last
10 minutes runs nothing and answers with an empty `response`. While another
turn of the session runs, the message waits in the session's
[turn queue](#get-apisessionsidqueue) (source `api`). A `session_id` of an
archived session unarchives it first, in the caller's name. A `session_id` of
a deleted session creates nothing and answers `409` with
`{"detail": "This session was deleted.", "reason": "deleted"}`.

For streaming, use the WebSocket endpoint.

### Agents

A session's sub-agents and background tasks, its stops and its turn queue.
See [Sub-agents and background tasks](agents.md) for what the statuses and
stops mean. Errors are `{"detail": {"code": "<code>", "message": "<text>"}}`
(some add keys); clients branch on `code`. Timestamps are UTC ISO-8601 with
`Z`. Every key below is always present (`null`, `0` or `[]` when empty).

**AgentView** (one record):

```json
{
  "id": "ag_3f9a1c2b7d4e", "session_id": "s-1234", "backend": "claude", "kind": "agent",
  "task_id": "a1b2c3d4e5f6a7b8c", "task_type": "local_agent", "spawn_tool_use_id": "toolu_01AGENT",
  "parent_agent_id": null, "depth": 1, "name": "build-api", "label": "build-api",
  "description": "Build the API", "agent_type": "general-purpose", "command": null,
  "background": true, "ambient": false, "status": "running", "end_reason": null, "error": null,
  "attention": null, "activity": "Bash: pytest -q", "summary": "Running the API test suite",
  "result_preview": null, "requested_model": "opus", "model": "<model-id>", "model_changed": null,
  "tokens": 38211, "tool_uses": 17, "cost_usd": 1.42, "runs": 1,
  "created_at": "2026-02-27T02:01:00.000Z", "started_at": "2026-02-27T02:01:01.000Z",
  "run_started_at": "2026-02-27T02:01:01.000Z", "last_activity_at": "2026-02-27T02:05:12.000Z",
  "ended_at": null, "stop_requested_at": null, "stopped_by_actor_id": null, "resumable": false,
  "controls": { "stop": true, "transcript": true, "output": false, "message": true },
  "workflow": null, "rev": 1772150400123456
}
```

- `kind`: `agent|workflow|shell|monitor|teammate|remote_agent|mcp_task|other`.
- `status`: `starting|running|stopping|completed|failed|stopped|interrupted|lost`.
- `end_reason`: `completed|error|spawn_failed|user|stop_all|turn_stop|orchestrator|unknown_stop|process_ended|gateway_restart|force_stop|model_switch|archived|vanished`, or `null`.
- `attention`: `needs_input|failed|interrupted|lost|stop_unconfirmed`, or `null`.
- `model_changed`: `{"from": "<model-a>", "to": "<model-b>", "at": "…"}` when the agent ran on more than one model.
- `cost_usd` is a live estimate. `rev` only grows (also across restarts): keep the view with the highest `rev`.
- `workflow` is the workflow progress tree for `kind: "workflow"`, else `null`: `name`, `status` (the runtime's word: `pending|running|paused|completed|failed|stopped`), `summary` (absent when there is none), `phases` (`index`, `title`), `agents` (`label`, `phaseIndex`, `phaseTitle`, `state`, `model`, `tokens`, `toolCalls`, `lastToolName`, `lastToolSummary`, `durationMs`, each `null` when the runtime does not give it), `totalTokens`, `totalToolCalls` and `agentCount`.

**AgentSummary**: `{"total", "live", "starting", "running", "stopping", "completed", "failed", "stopped", "interrupted", "lost", "attention", "shells_live", "tokens", "cost_usd", "oldest_live_started_at"}` (housekeeping tasks excluded).

**AgentCapabilities**: `{"stop_task", "transcript", "output", "interrupt_spares_background", "steer", "background_task", "quiet_after_minutes"}`. `interrupt_spares_background` is false when Stop would end background agents (the UI then asks first). `steer` is true when a message can go into the running turn (Codex; see the WebSocket `message` with `mode: "steer"`). `background_task` is true when a running Bash call or sub-agent can be moved to the background (Claude; see `POST /api/sessions/{id}/background`).

**QueueEntryView**: `{"queue_id": "q_9c1d2e3f", "client_msg_id": "4b6f…", "preview": "also run the e2e suite", "source": "web", "internal": false, "actor_id": "…", "created_at": "…"}`. Internal entries (scheduled wakeups and runs) show a fixed label as `preview`.

**SteeringEntryView**: `{"client_msg_id": "4b6f…", "preview": "also check the logs", "source": "web", "actor_id": "…", "created_at": "…"}`. A message that went into the running turn and that the model has not read yet, in send order. It cannot be edited or cancelled.

**AgentBrief**: `{"id", "label", "kind", "status", "started_at", "tokens"}`.

#### `GET /api/sessions/{id}/agents?limit=200`
The session's **AgentSnapshot**: every live agent plus the most recent ended
ones up to `limit` (at most 500), oldest first; the summary, the
capabilities, the running calls that can be moved to the background
(`foreground`, tool-use ids in start order) and the turn queue.
`404 session_not_found`.

```json
Response: { "session_id": "s-1234", "agents": [AgentView], "summary": AgentSummary,
            "capabilities": AgentCapabilities, "foreground": ["toolu_01…"],
            "queue": [QueueEntryView], "steering": [SteeringEntryView],
            "generated_at": "2026-02-27T02:06:01.000Z" }
```

#### `GET /api/sessions/{id}/agents/{agent_id}`
One agent with its full brief and final report.

```json
Response: { "agent": AgentView, "prompt": "…", "result_text": "…" }
```

Errors: `404 agent_not_found`; `404 agent_in_other_session` with
`owner_session_id` (a fork shows its parent's spawn cards; their agents live
in the parent).

#### `GET /api/sessions/{id}/agents/{agent_id}/transcript?before_seq=&after_seq=&limit=200`
A page of the agent's transcript, ascending by `seq` (per agent, from 1, no
gaps): the tail (no cursor), the `limit` items below `before_seq`, or the
first `limit` items above `after_seq` (at most one cursor; `limit` at most
500). Items still waiting to be written are included.

```json
Response: {
  "agent_id": "ag_3f9a1c2b7d4e",
  "items": [
    { "seq": 41, "at": "…", "kind": "tool_call", "tool_use_id": "toolu_02CHILD", "tool": "Bash", "input": { "command": "pytest -q" }, "input_truncated": false, "child_agent_id": null },
    { "seq": 42, "at": "…", "kind": "tool_result", "tool_use_id": "toolu_02CHILD", "result": "212 passed, 1 failed", "is_error": false, "truncated": false, "full_size": 20 },
    { "seq": 43, "at": "…", "kind": "text", "text": "One test fails; fixing it." },
    { "seq": 44, "at": "…", "kind": "thinking", "text": "The fixture is stale." },
    { "seq": 45, "at": "…", "kind": "lifecycle", "event": "stopped", "run": 1, "reason": "user", "actor_id": "…" }
  ],
  "first_seq": 41, "last_seq": 45, "has_more_before": true
}
```

`lifecycle.event`: `started|resumed|stop_requested|completed|failed|stopped|interrupted|lost`.
Tool inputs and results are cut at `agent.subagents.transcript_item_max_bytes`
(`truncated`/`input_truncated` with `full_size` in bytes). Errors:
`400 bad_cursor` (both cursors, or a cursor that is not a non-negative
integer); `404 agent_not_found`.

#### `GET /api/sessions/{id}/agents/{agent_id}/output?tail_bytes=65536`
The tail of a background shell's or monitor's output file (`tail_bytes` at
most 262144). Served only from the CLI's per-user temp directory
(`claude-<uid>` under the temp dir or `/tmp`) and only as
`<task_id>.output`; anything else, or a file that is gone, answers
`available: false`.

```json
Response: { "agent_id": "ag_…", "text": "…", "size": 24, "truncated": false, "available": true }
```

Errors: `404 agent_not_found`; `409 not_a_shell` (not a shell or monitor).

#### `POST /api/sessions/{id}/agents/{agent_id}/stop`
Stop one agent through the runtime's per-task stop; with `cascade` (the
default) also the agents it started, deepest first. Takes no run lock and
leaves the turn and every other agent running. The records turn `stopping`
and settle as `stopped` (`user`) when the runtime confirms.

```json
Request:  { "cascade": true }
Response: { "agent": AgentView, "stopping": ["ag_…", "ag_3f9a1c2b7d4e"] }
```

`202` with the ids now stopping; `200` with `"stopping": []` when the agent
had ended already. Errors: `404 agent_not_found` (or
`agent_in_other_session`); `409 no_runtime` (the session's runtime is gone;
the record is settled as `interrupted`); `501 unsupported` (the runtime
cannot stop one agent: Codex).

#### `POST /api/sessions/{id}/background`
Move running foreground work to the background, as Ctrl+B does in Claude
Code. Records who asked (session event `task_background_requested`).

```json
Request:  { "tool_use_id": "toolu_01…" }
Response: { "backgrounded": true }
```

`tool_use_id` names one running Bash call or sub-agent of the turn (one of
the snapshot's `foreground` ids). Without it, all foreground work moves. The
call returns at once with a "moved to the background" result and the turn
goes on; the work keeps running and gets an agent record (kind `shell` for a
Bash call). `backgrounded` is false when no running call has that id.
Errors: `404 session_not_found`; `409 no_runtime`; `422 bad_tool_use_id`;
`501 unsupported` (Codex and Antigravity, or the CLI refused: for example
with `CLAUDE_CODE_DISABLE_BACKGROUND_TASKS` set).

#### `POST /api/sessions/{id}/stop`
Stop by scope. Records who asked.

```json
Request:  { "scope": "turn", "confirm_kill_background": false }
Response: { "scope": "turn", "turn": "stopped", "would_end": [], "shell_count": 0 }

Request:  { "scope": "all", "include_shells": true }
Response: { "scope": "all", "turn": "not_running", "stopping": ["ag_…"], "unsupported": [] }

Request:  { "scope": "force" }
Response: { "scope": "force", "turn": "killed", "ended": ["ag_…"] }
```

- `turn` (the default): the orchestrator's turn only; background agents keep
  running. `turn` is `stopped`, `not_running` (nothing was sent), `killed`
  (cancelled: only when no agent is live), `not_stopped` (it did not end in
  5 s and agents are live: `would_end` lists what a force stop would end) or
  `needs_confirmation` (this runtime cannot spare background agents; nothing
  was sent; repeat with `confirm_kill_background: true` to stop the turn and
  them).
- `all`: every live agent (shells and monitors unless `include_shells` is
  false), then the turn. `unsupported` lists agents the runtime cannot stop
  one by one.
- `force`: cancel the turn (or restart the runtime when no turn runs);
  everything in it ends.

Queued messages are never touched. Errors: `404 session_not_found`;
`422 bad_scope`, or `422` with a list in `detail` when the body is not a JSON
object. No body and the body `null` are the default: they stop the turn.

#### `GET /api/sessions/{id}/queue`
Messages waiting for the session's current turn to end, in run order (the
first one runs next), and the steered messages that the model has not read
yet.

```json
Response: { "items": [QueueEntryView], "steering": [SteeringEntryView] }
```

`404 session_not_found`.

#### `DELETE /api/sessions/{id}/queue/{queue_id}`
Cancel one of your own queued messages before it runs. It runs nothing and
stores nothing; its text comes back.

```json
Response: { "cancelled": true, "content": "also run the e2e suite" }
```

Errors: `404 queue_entry_not_found`; `409 already_started` (it holds the
turn now); `403 not_owner` (someone else's message, a channel relay or an
internal trigger).

#### `PUT /api/sessions/{id}/queue/order`
Set the run order of the queued messages. Any queued message can move,
whoever sent it. `queue_ids` lists them from the one that runs next to the
last. An id that is not queued any more (it started or was cancelled
meanwhile) is skipped; a queued message that the list does not name keeps its
place relative to the others, after the named ones. Every client of the
session gets the new order in `queue_update`.

```json
Request:  { "queue_ids": ["q_9c1d2e3f", "q_1a2b3c4d"] }
Response: { "items": [QueueEntryView] }
```

Errors: `404 session_not_found`; `422 bad_order` (not a list of at most 500
strings).

#### `GET /api/sessions/{id}/wakeup`
The turn that the session has scheduled, or `null`. A session has at most one.
`kind` is `wakeup` (the agent scheduled it with `schedule_wakeup`) or
`run_later` (a message that a person deferred; `reason` and `prompt` are empty,
because the text is a message of the chat). `fire_at` can be a little in the
past: a wakeup that came due waits while the session is in a turn.

```json
Response: { "wakeup": { "id": 42, "kind": "wakeup", "fire_at": "2026-08-05T02:10:00+00:00", "reason": "The build takes 10 minutes", "prompt": "Check the build and report." } }
```

Errors: `404 session_not_found`.

#### `DELETE /api/sessions/{id}/wakeup/{wakeup_id}`
Cancel that wakeup before it fires. Every client gets a `wakeup_changed`
event. Records who asked (session event `wakeup_cancelled`).

```json
Response: { "cancelled": true }
```

Errors: `404 session_not_found`; `409 wakeup_not_pending` (it fired already, or
it was cancelled or replaced by a newer one).

### Tasks

A task is a Markdown file with a row in the database. See [tasks.md](tasks.md)
for the file, the statuses and the agent's tools. The plans of a task are in
[Plans](#plans).

#### The task row

Each route that returns a task, and the `task_updated` event, gives this row
with all of its fields. The text of the task is not in it: only
[`GET /api/tasks/{id}`](#get-apitasksid) has `content`.

```json
{
  "id": "2026-03-01-fix-bug", "title": "Fix bug", "status": "pending", "tags": "backend,urgent",
  "deadline": "2026-03-05", "source": "manual", "source_url": null,
  "position": 1024.0, "revision": 3, "comment_count": 1,
  "created_at": "2026-03-01T10:00:00.000000+00:00", "updated_at": "2026-03-01T11:30:00.000000+00:00",
  "created_session_id": "a1b2c3d4", "created_session_title": "Triage the inbox",
  "pull_requests": [
    { "url": "https://github.com/acme/widgets/pull/12", "repo": "acme/widgets", "number": 12,
      "state": "open", "review": "approved", "checks_failed": 0, "checks_running": 2,
      "seen_at": "2026-03-01T11:30:02.000000+00:00", "error": null }
  ],
  "parent_id": null, "subtasks_done": 1, "subtasks_total": 3,
  "waits_for": [
    { "task_id": "2026-02-28-new-schema", "title": "New schema" },
    { "url": "https://github.com/acme/widgets/pull/9", "repo": "acme/widgets", "number": 9, "state": "open", "error": null }
  ],
  "file_path": "memory/tasks/active/2026-03-01-fix-bug.md", "escalation_level": 0, "last_reminded_at": null
}
```

| Field | Type | Value |
|---|---|---|
| `id` | string | The date and the start of the title. It does not change with the title |
| `title` | string | The first heading of the file |
| `status` | string | The `name` of a status (see [`GET /api/task-statuses`](#get-apitask-statuses)) |
| `tags` | string | The tags in lower case, with commas between them. `""` without tags |
| `deadline` | string or `null` | The text that the caller gave, usually `YYYY-MM-DD`. The server does not check it. `null` without a deadline |
| `source` | string or `null` | Where the task comes from, for example `manual` or `github`. Free text |
| `source_url` | string or `null` | The link of that source |
| `position` | number | The place in the lane of the board: a lower number is higher up. It can be negative. A new task goes to the top of its lane, and so does a task that gets a new status without `move` |
| `revision` | integer | Rises with each change of the task. Send it as `expect_revision` in [`PATCH`](#patch-apitasksid). It can rise when only the place of another task in the lane changed |
| `comment_count` | integer | The number of comments |
| `created_at`, `updated_at` | string | ISO 8601 in UTC |
| `created_session_id` | string or `null` | The session that created the task. `null` when no session did, for example for `POST /api/tasks` |
| `created_session_title` | string or `null` | The title of that session, or its ID when it has no title. `null` when the session does not exist (any more) |
| `pull_requests` | array | The [pull requests](#pull-requests-of-a-task) that the task ends with, by number |
| `parent_id` | string or `null` | The task that this one is a [sub-task](tasks.md#sub-tasks) of |
| `subtasks_done`, `subtasks_total` | integer | How many of its own sub-tasks are `done`, and how many it has |
| `waits_for` | array | What must end before the work [can go on](tasks.md#what-a-task-waits-for), the oldest first: a task (`task_id`, `title`) or a pull request (`url`, `repo`, `number`, and `state` and `error` as in `pull_requests`). `[]` for a task that is `done` |
| `file_path` | string | The Markdown file, relative to the workspace. It is in `active/`, or in `done/` when the task is done |
| `escalation_level`, `last_reminded_at` | integer, string or `null` | Not in use: `0` and `null` |

#### Pull requests of a task

Nerve finds the pull requests of a task in its notes and reads their state from
GitHub (see [tasks.md](tasks.md#pull-requests)). A client cannot add one. The
fields:

| Field | Type | Value |
|---|---|---|
| `url`, `repo`, `number` | string, string, integer | The pull request. `repo` is `owner/repo` |
| `state` | string or `null` | `draft`, `open`, `merged` or `closed` (without a merge). `null` until the first answer of GitHub |
| `review` | string or `null` | `approved`, `changes_requested` or `review_required`. `null` when the repository needs no review |
| `checks_failed`, `checks_running` | integer | Checks of the last commit. A cancelled check is in neither |
| `seen_at` | string or `null` | When GitHub gave this state |
| `error` | string or `null` | Why the last read failed: `no_access` or `gh_unavailable`. The other fields are then those of `seen_at` |

A new state sends `task_updated` and does not change `updated_at` or `revision`.

#### `GET /api/tasks?status=&tag=&sort=deadline&limit=50&offset=0`

One page of tasks. All parameters are optional.

```json
Response: { "tasks": [{ "id": "2026-03-01-fix-bug", "title": "Fix bug", "status": "pending", ... }], "total": 12, "limit": 50, "offset": 0 }
```

| Parameter | Value |
|---|---|
| `status` | One status, or `all`. Empty: all tasks that are not `done`. A status that does not exist gives an empty list |
| `tag` | One tag |
| `sort` | `deadline` (the default): the earliest first, tasks without a deadline last. `updated_at` and `created_at`: the newest first. `position`: the order of the board. Another value is the same as `deadline` |
| `limit` | 1 to 200. A value outside goes to the nearest limit |
| `offset` | The number of tasks to skip |

`total` is the number of all tasks that match.

#### `GET /api/tasks/search?q=&status=`

Searches in the titles, the texts, the tags and the IDs. `q` is necessary
(`422` without it), and `status` works as in the list.

```json
Response: { "tasks": [{ "id": "2026-03-01-fix-bug", "title": "Fix bug", "status": "pending", ... }], "total": 1, "limit": 1, "offset": 0 }
```

At most 100 tasks, without paging. `total` and `limit` are the number of tasks
in the answer. The tasks come in this order, each one time:

1. The task whose ID is `q`.
2. The tasks with all words of `q` in the ID, the title, the text or the tags,
   the best match first. The start of a word is enough. Short common words
   (`the`, `of`) and single characters do not count here.
3. The tasks with `q` as a part of the ID, then those with `q` as a part of the
   title, the last updated first. So `x` finds a task with the title `Box`.

#### `GET /api/tasks/board?limit=100&tag=&q=`

The statuses and the first tasks of each status (a lane) in one answer.

```json
Response: {
  "statuses": [{ "name": "pending", "label": "Pending", "color": "#eab308", ... }],
  "lanes": [{ "status": "pending", "total": 12, "tasks": [ ... ] }],
  "status_since": { "2026-03-01-fix-bug": "2026-03-02T10:00:00.000000+00:00" }
}
```

- `statuses`: as in [`GET /api/task-statuses`](#get-apitask-statuses). There is
  one lane for each of them, in the same order.
- `lanes[].tasks`: in the order of `position`. `limit` is the size of each lane,
  1 to 200. The lane `done` has at most 25 tasks.
- `lanes[].total`: all tasks of the lane, also those that are not in `tasks`.
- `status_since`: when a task got its current status, only for tasks in the
  answer. A task without a recorded time is absent.

`tag` gives only the tasks with this tag, and `total` counts only them. `q`
searches each lane as the route above, with the size of the lane as the limit
in place of 100. The tasks stay in the order of the lane. `total` is then the
number of tasks in `tasks`: when a lane is full, there can be more.

#### `GET /api/tasks/tags?include_done=false`

The tags with the number of their tasks, the most used first. Without
`include_done`, tasks that are `done` do not count.

```json
Response: { "tags": [{ "name": "backend", "count": 7 }] }
```

#### `POST /api/tasks`

Creates a task. Only `title` is necessary.

```json
Request:  { "title": "Fix bug", "content": "Details...", "status": "pending", "deadline": "2026-03-05", "tags": "backend,urgent",
            "source": "github", "source_url": "https://github.com/example/repo/issues/1", "confirm_duplicate": false,
            "parent": "2026-02-27-login", "waits_for": ["2026-02-28-new-schema", "https://github.com/acme/widgets/pull/9"] }
Response: { "task": { "id": "2026-03-01-fix-bug", ... }, "message": "Task created: ...", "related": [] }
```

`content` is the text below the title. The server writes the heading, the
`source_url` (as `**Source:**`), the deadline, the tags and a section
`## Updates` around it. `source` is only in the row, not in the file. `status`
is `pending` when it is empty, and `source` is `manual`. `parent` and `waits_for`
are as in [`PATCH`](#patch-apitasksid).

The server compares the new task with all tasks, also those that are `done`. It
refuses a task with the same `source_url` or nearly the same title as another
one (see [Duplicate Detection](tasks.md#duplicate-detection)). To create it all
the same, send the request again with `confirm_duplicate: true`. `related` has
at most 5 tasks that look like the new one and do not block it. With
`confirm_duplicate`, the duplicates are in it too.

```json
409: { "detail": { "message": "...", "reason": "duplicate", "duplicates": [ ... ], "related": [ ... ] } }
```

`duplicates` has at most 10 tasks. An entry of `duplicates` and `related`:

```json
{ "id": "2026-02-27-fix-the-bug", "title": "Fix the bug", "status": "pending", "deadline": "", "similarity": 0.91,
  "shared": ["bug", "fix"], "shared_identifiers": [], "same_source": false, "distinct_by": "" }
```

| Status | `detail.reason` | When |
|---|---|---|
| `409` | `duplicate` | The task is a duplicate |
| `409` | `refused` | All IDs for this title and day are taken. `confirm_duplicate` does not help: send another title |
| `422` | `invalid_status` | `status` does not exist |
| `422` | `invalid_relation` | The task cannot have this `parent` or wait for this. `message` says why |

Each of them has all four keys in `detail`. A body without `title` is a `422`
with the usual list of errors in `detail`.

#### `GET /api/tasks/{id}`

The row with the text and the sessions of the task. `404` (`Task not found`)
when there is no such task.

```json
Response: {
  "id": "2026-03-01-fix-bug", "title": "Fix bug", "status": "pending", "revision": 3, ...,
  "content": "# Fix bug\n\n...",
  "sessions": [
    { "id": "a1b2c3d4", "title": "Triage the inbox", "relation": "created" },
    { "id": "impl-5c2e9a1f", "title": "Implement: Fix bug", "relation": "implemented" }
  ],
  "links": [
    { "url": "https://github.com/acme/widgets/pull/12", ..., "title": "Fix the login", "role": "closes", "found_by": "note" }
  ],
  "parent": { "id": "2026-02-27-login", "title": "Login", "status": "in_progress" },
  "subtasks": [],
  "created_by_actor_id": "…"
}
```

- `content`: the full Markdown file, with the heading and the notes. `""` when
  the file does not exist. `revision` belongs to this text.
- `sessions`: the sessions that created the task, implemented it or changed its
  status (`updated`), only those that exist. A session that only changed the text
  or wrote a note is not there. Each session is there one time, with the first relation that
  applies in the order `created`, `implemented`, `updated`. See
  [Sessions](tasks.md#sessions-created_session_id).
- `links`: all [pull requests](#pull-requests-of-a-task) of the task, by number, with
  three more fields. `title` is text of other people: show it as plain text, at
  most 300 characters. `role` is `closes`, `related`, or `null` until the first
  answer of GitHub. `found_by` is `note`, `source`, `chat`, `tool` or `old` (made by the
  update that added the links).
- `parent`: the task of `parent_id`, or `null`. `subtasks`: the sub-tasks, the oldest first.
- `created_by_actor_id`: who created the task, or `null` when it is not
  recorded. Its kind and name come from [`GET /api/actors`](#actors).

#### `POST /api/tasks/{id}/links/refresh`

Reads the pull requests of the task from GitHub now, and returns the task as
[`GET /api/tasks/{id}`](#get-apitasksid) does. It takes as long as GitHub needs, usually
1 to 3 s. One that is merged is not read again, and neither is one that was read in
the last 10 s: the answer then has the last state. A read that fails is no error of
the request, see `error` of each pull request. `404` (`Task not found`) when there is
no such task.

#### `PATCH /api/tasks/{id}`

Changes a task. All fields are optional, and one request can have several.

```json
Request:  { "status": "done", "note": "Fixed in PR #123" }
Request:  { "content": "# New title\n\n**Deadline:** 2026-03-15\n\nNew details...", "expect_revision": 3 }
Request:  { "deadline": "" }
Response: { "task": { "id": "2026-03-01-fix-bug", "revision": 5, ... }, "task_id": "2026-03-01-fix-bug", "updated": true }
```

| Field | Effect |
|---|---|
| `status` | The new status. `done` closes the task, see [`move`](#post-apitasksidmove) |
| `content` | The new text of the full file. The title comes from the heading in the first line (`Untitled` without one). A `**Deadline:**` or `**Tags:**` line with a value sets the field; without such a line, the field keeps its value |
| `note` | Adds a line with the date at the end of the file |
| `title` | Changes the title, and the heading when the file starts with one |
| `deadline` | Sets the deadline. `""` removes it |
| `tags` | Replaces the tags. `""` removes all. `+a,-b` adds `a` and removes `b` |
| `parent` | Makes the task a [sub-task](tasks.md#sub-tasks) of the task with this ID. `""` removes the parent |
| `waits_for` | The full list of [what the task waits for](tasks.md#what-a-task-waits-for): IDs of tasks and URLs of pull requests. `[]` removes all. An entry that was there stays as it was |
| `expect_revision` | An integer. Writes only when the task still has this `revision`. Absent or `null`: no check |

An empty `status`, `content`, `note` or `title` changes nothing: `""` does not
delete the text. When the file of the task is missing, a `content` is refused,
and `note`, `title` and `deadline` have no effect. `task` is the row after the
change.

**`expect_revision`** protects a change that you did not see. Send the
`revision` of the row or the text that the person edited. When the task has
another revision, the request writes nothing, sends no event and answers `409`:

```json
409: { "detail": { "message": "The task changed after revision 3; nothing was written.", "reason": "revision_conflict", "task": { "revision": 4, ... } } }
```

`task` is the current row. It has no `content`: read it with
`GET /api/tasks/{id}`. A comment and a new place on the board change the
revision too, so compare the texts before you ask the person. To write all the
same, send the request again with the new revision. The check is for the full
request, also when it has `content` and other fields. For the next change, use
the `revision` of the answer: one request can raise it by more than 1.

A direct edit of the file, on the Files page or in an editor, does not change
the revision, so the check does not find it.

Without `expect_revision`, the last write wins.

| Status | `detail` | When |
|---|---|---|
| `400` | `Unknown status: '...'` | `status` does not exist |
| `400` | Text | The file of the task is missing, and the request has `content` or opens a task that is `done` |
| `404` | `Task not found` | There is no such task |
| `409` | `{message, reason, task}` | `expect_revision` is not the revision of the task |
| `422` | `{message, reason}` | `reason` is `invalid_relation`: the task cannot have this `parent` or wait for this. `message` says why, for example `2026-03-01-b already waits for 2026-03-01-a.` |

A request that gets one of these errors changes nothing.

#### `POST /api/tasks/{id}/move`

Puts a task at a place in a lane, for drag and drop. To change only the status,
use `PATCH`.

```json
Request:  { "status": "in_progress", "before_id": "2026-03-01-a", "after_id": "2026-03-01-b" }
Response: { "task": { "id": "2026-03-01-fix-bug", "status": "in_progress", "position": 3072.0, ... } }
```

`before_id` is the task directly above the new place, and `after_id` the task
directly below it. The server finds the `position` from them, so an old board
cannot break the order. Send both, except at the top (only `after_id`) and at the
end (only `before_id`) of a lane. Without both, or when they are not in the lane,
the task goes to the end. Without `status`, the task stays in its lane.

A task that goes to `done` moves its file to `done/`, and one that leaves `done`
moves it back. A plan that waits for review is closed with the task. It waits
again when a signed-in person opens the task again and it is still the newest
plan of the task. A request with a system or API token leaves the plan closed
(see [Closing the task](plans.md#closing-the-task)). `PATCH` with a `status` does
the same.

| Status | `detail` | When |
|---|---|---|
| `404` | `Task not found` | There is no such task |
| `409` | Text | The task cannot leave `done`, because its file is missing |
| `422` | `Unknown status: '...'` | `status` does not exist |

#### `POST /api/tasks/{id}/start`

Starts a new chat that works on the task, as the signed-in person. No plan is
necessary. To start the work of a plan, use
[`POST /api/plans/{id}/approve`](#post-apiplansidapprove).

```json
Request:  (no body)
Request:  { "backend": "codex", "model": "gpt-6-astra", "note": "Only the mobile page." }
Response: { "task": { "id": "2026-03-01-fix-bug", "status": "in_progress", "revision": 4, ... }, "session_id": "5c2e9a1f" }
```

| Field | Effect |
|---|---|
| `backend`, `model` | The model of the chat, both or neither, as [`GET /api/models`](#models) gives them. Without them, the chat uses `agent.backend` and the default model of that backend |
| `note` | Text for the agent, in addition to the text of the task. It is in the first message of the chat only: the task does not get it |

- **Task**: `in_progress`, with a note that links to the chat. `task` is the row
  after the change.
- **Chat**: a new session with the title of the task, the `trigger` `chat`, the
  `origin_label` "Started from a task" and the task in
  `origin_detail.task_id`. Its first turn runs in the background: it can start
  before you get the response.
  [`GET /api/tasks/{id}`](#get-apitasksid) lists it as `implemented`, also when
  the agent did not change the task.
- **First message**: the text of the task, the `note` and short instructions. The
  agent does the work. When the task is large, risky or not clear, it proposes a
  plan first and waits for the decision.

Two problems do not show in the response:

- The first turn fails, for example because a Claude model does not exist, or
  because the request names no `backend` and `agent.backend` is not available:
  only a `backend` in the request is checked. The chat shows the error and the
  task stays `in_progress`. The work can start again.
- Nerve shuts down before the first turn. The chat stays without a message, and
  the task goes back to the status that it had before, with a note. When somebody
  gave the task another status in the meantime, it keeps that one.

| Status | `detail` | When |
|---|---|---|
| `400` | `Select both a backend and a model.` | The body has only one of the two, or one is empty |
| `400` | Names the backend or the model | The backend does not exist, or Codex or Antigravity does not have the model |
| `404` | `Task not found` | There is no such task |
| `409` | `{message, reason: "done"}` | The task is done. Open it again first |
| `409` | `{message, reason: "plan_pending", plan_id}` | A plan of the task waits for a decision |
| `409` | `{message, reason: "working", session_id}` | A chat that a plan or this route started for the task runs now |
| `409` | `{message, reason: "invalid_status"}` | A person deleted the status `in_progress` |
| `503` | `<Backend> is unavailable: <reason>` | The `backend` of the request is not available |
| `503` | `Nerve is shutting down and did not run this message. Send it again when Nerve is back.` | The engine drains |

```json
409: { "detail": { "message": "Chat 5c2e9a1f works on the task now.", "reason": "working", "session_id": "5c2e9a1f" } }
```

A request that gets one of these errors changes nothing, except when the server
cannot change the task after it made the chat: a `500`, or `invalid_status` when a
person deletes the status at that moment. Then no turn runs, the chat stays
without a message, and the work can start again in a new chat. After a `500`, the
note with the link to the chat can be in the text of the task.

Two requests at the same time make one chat while the first one runs: the other
request gets `working`. A chat runs while one of its turns runs, and its first
turn counts from the response. A chat that waits for the next message does not
run, so the work can start again in a new chat.

#### `GET /api/tasks/{id}/events?limit=200`

The status history of a task, the oldest first. A change that keeps the status
has no entry.

```json
Response: { "events": [
  { "id": 1, "task_id": "2026-03-01-fix-bug", "from_status": null, "to_status": "pending", "actor": "web", "actor_id": "…", "caused_by_actor_id": "…", "created_at": "..." },
  { "id": 2, "task_id": "2026-03-01-fix-bug", "from_status": "pending", "to_status": "in_progress", "actor": "impl-5c2e9a1f", "actor_id": "…", "caused_by_actor_id": "…", "created_at": "..." }
] }
```

`limit` is 1 to 500 and counts from the oldest entry. `from_status` is `null`
when the task was created. `actor` is the origin of the change: a session ID,
`web` (this API), `rule:pull_request_opened` or `rule:pull_requests_merged` (a
[move by rule](tasks.md#moves-by-rule)), `system` or `backfill`. `actor_id` is who
made the change and `caused_by_actor_id` on whose behalf, both for
[`GET /api/actors`](#actors), and `null` for old entries. A task that does not
exist gives an empty list, not `404`. See [Status History](tasks.md#status-history).

#### `GET /api/tasks/{id}/comments`

All comments of a task, the oldest first. `404` when the task does not exist.

```json
Response: { "comments": [
  { "id": 1, "task_id": "2026-03-01-fix-bug", "body": "Can you check Safari?", "actor_id": "…", "caused_by_actor_id": "…", "created_at": "..." }
] }
```

#### `POST /api/tasks/{id}/comments`

Adds a comment as the person who sends the request. The body is Markdown. The
answer has the status `201`.

```json
Request:  { "body": "Can you check Safari?" }
Response: { "comment": { "id": 1, "task_id": "2026-03-01-fix-bug", "body": "Can you check Safari?", ... } }
```

`404` when the task does not exist, `422` when the body is empty or has more
than 10,000 characters. See [Comments](tasks.md#comments).

#### `DELETE /api/tasks/{id}/comments/{comment_id}`

Deletes a comment. Only its author can: `403` for all others. `404` when the
task has no such comment.

```json
Response: { "id": 1, "deleted": true }
```

#### `GET /api/sessions/{id}/tasks`

The tasks that a session created, implemented or gave another status, the last
updated first. Each row also has `relation`: the first that applies of `created`,
`implemented` and `updated` (the session changed the status). `404` when the
session does not exist.

```json
Response: { "tasks": [{ "id": "2026-03-01-fix-bug", "title": "Fix bug", "status": "pending", "relation": "created", ... }] }
```

#### `GET /api/task-statuses`

The statuses in the order of the board. A person can add, change and remove
statuses, so do not depend on a fixed list.

```json
Response: { "statuses": [{
  "name": "pending", "label": "Pending", "color": "#eab308", "description": "Not started yet",
  "is_system": 1, "sort_order": 1, "created_at": "2026-03-01 10:00:00"
}] }
```

`name` is the value of `status` in a task and does not change. `color` is
`#rrggbb`. A status with `is_system: 1` (`pending`, `plan_review` and `done`)
cannot be deleted.

| Route | Request | Response | Errors |
|---|---|---|---|
| `POST /api/task-statuses` | `name`, and optional `label`, `color` and `description` | The new status, last in the order | `422`: the name has other characters than `a-z`, `0-9` and `_`, or starts with `_`. `409`: the name exists |
| `PATCH /api/task-statuses/{name}` | Any of `label`, `color`, `description` and `sort_order` | The status | `404` |
| `POST /api/task-statuses/reorder` | `{ "names": [...] }`, the new order. A status that is not in it goes to the end | `{ "statuses": [...] }` | |
| `DELETE /api/task-statuses/{name}` | | `{ "name": "...", "deleted": true }` | `400`: `is_system`. `404`. `409`: a task has this status |

Without a `label`, the server makes one from the name. Without a correct
`color`, it takes a random one.

#### Events for tasks

`task_updated` goes to every socket (see
[Server → Client](#server--client)) after each change of a task, from this API
and from an agent.

```json
{ "type": "task_updated", "session_id": null, "event": "updated", "task": { "id": "2026-03-01-fix-bug", ... } }
```

`task` is the full row, without `content`, `sessions`, `links`, `parent` and `subtasks`.

| `event` | After |
|---|---|
| `created` | A new task |
| `updated` | A change of the text, a field or the status, a note, a decision about a plan of the task, a new state of one of its pull requests, a change of one of its sub-tasks, or the end of a wait |
| `done` | The task was closed |
| `moved` | `POST /api/tasks/{id}/move` |
| `commented`, `comment_deleted` | A comment was added or deleted |

When a [rule](tasks.md#moves-by-rule) moved the task, the event is `updated` or
`done` and has one more field. `PATCH /api/tasks/{id}` with `from_status` as the
`status` undoes the move:

```json
"move": { "rule": "pull_requests_merged", "from_status": "pr_open" }
```

`rule` is `pull_request_opened` or `pull_requests_merged`.

One request can send several events, for example `done` and then `updated` for a
`PATCH` that closes a task. Use the last row that you got. There is no event for
a change of the statuses. After a reconnect, read the tasks again.

### Plans

An agent proposes a plan for a task, and a person approves it, asks for
changes or declines it. See [plans.md](plans.md) for the agent's tools and the
rules. These plans are not the plan mode of a chat (`ExitPlanMode`).

#### `GET /api/plans?status=&task_id=`

At most 100 plans, the newest `created_at` first. There is no paging. `status`
takes one status, and `task_id` gives the plans of one task. A value that does
not exist gives an empty list. Each row has the full text of its plan, so the
response can be large.

```json
Response: { "plans": [{
  "id": "plan-3f9a1c2b", "task_id": "2026-03-01-dark-mode", "task_title": "Add dark mode",
  "session_id": "a1b2c3d4", "impl_session_id": null,
  "status": "pending", "plan_type": "generic", "version": 2, "parent_plan_id": "plan-7be204d1",
  "summary": "Adds a dark mode switch to the settings page.\nOne PR.", "content": "# Dark mode\n\n1. ...",
  "feedback": null, "change_note": "Split the switch and the colors in two steps.", "model": "",
  "created_at": "2026-03-01T10:00:00.000000+00:00", "created_by_actor_id": "…", "caused_by_actor_id": "…",
  "reviewed_at": null, "reviewed_by_actor_id": null, "reviewed_caused_by_actor_id": null
}] }
```

Each row has all of these fields. Times are ISO 8601 in UTC. Actor ids are for
[`GET /api/actors`](#actors).

| Field | Type | Value |
|---|---|---|
| `id` | string | `plan-…` |
| `task_id` | string | The task of the plan |
| `task_title` | string or `null` | The title of that task. `null` when the task does not exist |
| `session_id` | string or `null` | The session that wrote this version, or `null` when none is recorded. The session can be archived or deleted |
| `impl_session_id` | string or `null` | The session that implements the plan. `null` before the approval. It can be the session that proposed the plan (`plan_approve` with `implement_here`). The session can be deleted |
| `status` | string | See the table below |
| `plan_type` | string | `generic`, `skill-create` or `skill-update`. An agent can write another text: treat it as `generic` |
| `version` | integer | `1` for the first plan of the task. Each later plan of the task has a higher number |
| `parent_plan_id` | string or `null` | The plan that this version replaced. `null` for a new proposal, also when its `version` is more than 1 |
| `summary` | string or `null` | Plain text from the agent, at most 400 characters. It can have line breaks. `null` when the agent gave none |
| `content` | string | The plan as Markdown |
| `feedback` | string or `null` | The words of the reviewer. See below |
| `change_note` | string or `null` | What the agent changed compared with the plan in `parent_plan_id`. `null` for a new proposal, and when the agent gave none |
| `model` | string or `null` | `""` or `null`: Nerve does not record which model wrote the plan |
| `created_at` | string | When this version was written |
| `created_by_actor_id`, `caused_by_actor_id` | string or `null` | Who wrote this version (usually the system principal) and on whose behalf |
| `reviewed_at` | string or `null` | The time of the approval or the decline. A request for changes does not set it |
| `reviewed_by_actor_id`, `reviewed_caused_by_actor_id` | string or `null` | Who made the last decision (approval, decline or request for changes) and on whose behalf. `null` without a decision, and for a decision from Telegram |

| `status` | Meaning |
|---|---|
| `pending` | The plan waits for a decision. Only a pending plan can be approved, revised or declined |
| `implementing` | The plan is approved and its task is not closed. This does not say that work runs: read `impl_session` |
| `done` | The plan was approved and its task is closed |
| `failed` | The first turn of the implementation failed. It becomes `done` when the implementation session closes the task later |
| `declined` | The plan was declined |
| `superseded` | A newer version replaced the plan |
| `closed` | The task was closed while the plan was `pending`. It becomes `pending` again when a person opens the task again (see [Closing the task](plans.md#closing-the-task)) |
| `approved` | Nerve does not write this status. Only a `PATCH` can set it |

`feedback` has two meanings:

- **`declined`**: the reason. When the person gave no reason, the last request
  for changes stays there.
- **Each other status**: the last request for changes to this version. While
  the plan is `pending`, the agent did not send a new version yet.

It is `null` when nobody wrote one, and a new version starts with `null`. A new
version does not change `feedback` of the plan that it replaces. To show a
request together with the answer of the agent, read `feedback` of the plan in
`parent_plan_id` and `change_note` of the new version.

When an earlier release of Nerve replaced the plan, `feedback` of the
`superseded` plan can be the note of the agent about the next version. Then
`change_note` of the next version is `null`.

#### `GET /api/plans/{id}`

One row with the same fields, and `impl_session`: the current state of the
implementation session. `404` (`Plan not found`) when there is no such plan.

```json
"impl_session": { "id": "impl-5c2e9a1f", "title": "Implement: Add dark mode", "updated_at": "…", "is_running": false, "awaiting_input": false, "parked": true }
```

`impl_session` is `null` when `impl_session_id` is `null` or that session was
deleted. Its `title` can be `null`.

| Field | `true` when |
|---|---|
| `is_running` | A turn of the session runs |
| `awaiting_input` | The turn waits for an answer or a decision of a person in the chat |
| `parked` | A wake-up is scheduled or background work runs. It can also be `true` while a turn runs, so read `is_running` first |

When all three are `false` and the plan is `implementing`, no work runs: the
turn ended and the task is open. For a moment after an approval, all three are
also `false`, until the first turn starts.

#### `GET /api/tasks/{id}/plans`

All plans of the task, the highest `version` first, without a limit. The rows
have no `task_title` and no `impl_session`. A task that does not exist gives an
empty list, not `404`.

```json
Response: { "plans": [{ "id": "plan-3f9a1c2b", "version": 2, "parent_plan_id": "plan-7be204d1", "status": "pending", ... },
                      { "id": "plan-7be204d1", "version": 1, "parent_plan_id": null, "status": "superseded", ... }] }
```

#### `POST /api/plans/{id}/approve`

Approves a pending plan as the signed-in person, and starts a new session that
implements it.

```json
Request:  (no body)
Request:  { "backend": "codex", "model": "gpt-6-astra" }
Response: { "plan_id": "plan-3f9a1c2b", "impl_session_id": "impl-5c2e9a1f" }
```

Without a body, the session uses `agent.backend` and the default model of that
backend. To select a model, send `backend` and `model` together, as
[`GET /api/models`](#models) gives them. The selection is for this session only.

- **Plan**: `implementing`, with `impl_session_id`, `reviewed_at` and the
  reviewer.
- **Task**: `in_progress`, also when it was `done`, with a note that links to
  the plan and the session.
- **Notifications**: the pending notification of the plan becomes `dismissed`,
  without an event.
- **Chats**: a new session with the title `Implement: <task title>` and the
  `trigger` `plan`. The response comes before its first turn. The session that
  proposed the plan gets no message.

Two problems show only after the response:

- The first turn fails: the plan becomes `failed`. This is also the result of
  a Claude model that does not exist, because the server does not check it, and
  of a request without a body when `agent.backend` is not available.
- Nerve shuts down before the first turn: the plan is `pending` again, with
  `impl_session_id` `null`. The task stays `in_progress`, the notification stays
  dismissed, and no event goes out.

| Status | `detail` | When |
|---|---|---|
| `400` | `Select both a backend and a model.` | The body has only one of the two, or one is empty |
| `400` | Names the backend or the model | The backend does not exist, or Codex or Antigravity does not have the model |
| `404` | `Plan not found` or `Task not found` | There is no such plan, or its task does not exist |
| `409` | Names the status of the plan | The plan is not `pending`, for example because another person decided first |
| `503` | `<Backend> is unavailable: <reason>` | The selected backend is not available |
| `503` | `Nerve is shutting down and did not run this message. Send it again when Nerve is back.` | The engine drains |

A request that gets one of these errors changes nothing.

#### `POST /api/plans/{id}/revise`

Sends a request for changes to the session that proposed the plan.

```json
Request:  { "feedback": "Split the change in two PRs." }
Response: { "plan_id": "plan-3f9a1c2b", "task_id": "2026-03-01-dark-mode", "session_id": "a1b2c3d4", "status": "revision_requested" }
```

- **Plan**: stays `pending`, with the request in `feedback` and the person as
  the reviewer. All three decisions stay possible.
- **Task**: a note with the start of the request. The status does not change.
- **Notifications**: the notification of the plan stays `pending`.
- **Chats**: the session in `session_id` gets the request as a message and runs
  a turn, after a turn that already runs there. This is the session that
  proposed the plan. An archived session is unarchived first. When that session
  was deleted or is not recorded, it is `cron:task-planner`.

The agent answers with a new version, which is a new row with its own `id`. The
new row is `pending` and has the old `id` in `parent_plan_id`. The old row
becomes `superseded` and keeps the request in `feedback`. `change_note` of the
new row says what the agent changed. The task moves to `plan_review` (from
`pending`, `backlog` or `in_progress`), and a new notification replaces the old
one. To find the new version, look for the old `id` in `parent_plan_id` of
`GET /api/tasks/{id}/plans`. An agent can also end its turn without a new
version.

| Status | `detail` | When |
|---|---|---|
| `400` | `Feedback is required` | `feedback` is empty or has only spaces. Without the key: `422` |
| `404` | `Plan not found` or `Task not found` | As for the approval |
| `409` | Names the status of the plan | The plan is not `pending` |
| `503` | `Nerve is shutting down and did not run this message. Send it again when Nerve is back.` | The engine drains. The request is not stored |

#### `PATCH /api/plans/{id}`

Declines a pending plan and closes its task. `feedback` is the reason and is
optional.

```json
Request:  { "status": "declined", "feedback": "We do not need this now." }
Response: { "plan_id": "plan-3f9a1c2b", "updated": true }
```

- **Plan**: `declined`, with `reviewed_at`, the reviewer and the reason.
- **Task**: `done`, with a note that has the reason.
- **Notifications**: the pending notification of the plan becomes `dismissed`,
  without an event.
- **Chats**: no session gets a message.

`404` and `409` are the same as for the approval. A decline also works while the
engine drains.

Use this route only to decline. Another `status`, or `feedback` alone, is
written to the row as it is: the server does not check the value or that the
plan is `pending`, starts no session, does not change the task and sends no
event. It answers `409` only when the status changed during the request.

#### Events for plans

There is no event for a plan. Read the plan again after these events, which go
to every socket (see [Server → Client](#server--client)), and after a
reconnect:

| Event | What it can mean |
|---|---|
| `task_updated` with the plan's `task_id` in `task.id` | A proposal, a new version, a decision, a failed first turn, or a task that was closed or opened again. Other changes of the task send it too |
| `notification` with `plan_id` and `task_id` in `metadata` | A plan or a new version waits for review |
| `session_running`, `session_awaiting_input`, `wakeup_changed` or `session_agents` with the plan's `impl_session_id` in `session_id` | `impl_session` changed |

The plan is written before its event goes out.

Nerve dismisses the notification of a plan at an approval, at a decline, when a
new version comes and when the task is closed. It sends no
`notification_dismissed` event for this. An approval and a decline do it after
the `task_updated` event, so read the notifications again after the response.

The events `plan_update` and `plan_summary` are about the plan mode of a chat,
not about these plans.

### Workflow Runs

Budget-capped multi-agent jobs. See [workflow-runs.md](workflow-runs.md) for
semantics (engines, budget metering, lifecycle, journals). On the wire,
`spec.prompt` is trimmed to 500 chars.

#### `GET /api/workflow-runs?status=&limit=50&offset=0`
List runs, newest first. `status`: `active` (pending+running), an exact status (`pending`, `running`, `done`, `failed`, `killed`, `budget_exhausted`), or empty for all.

```json
Response: {
  "runs": [{
    "id": "wfr-a1b2c3d4", "engine": "claude-workflow", "title": "Sample batch audit",
    "spec": { "prompt": "Audit samples/batch-07/ for ..." },
    "status": "running", "budget_usd": 12.0, "spent_usd": 3.42, "warned_at": null,
    "session_id": "workflow:wfr-a1b2c3d4", "journal_dir": "/home/alice/.nerve/workflow-runs/wfr-a1b2c3d4",
    "created_by": "session:main",
    "created_by_actor_id": "…", "caused_by_actor_id": "…",
    "killed_by_actor_id": null, "killed_caused_by_actor_id": null,
    "error": null, "result": null,
    "created_at": "...", "started_at": "...", "finished_at": null, "updated_at": "..."
  }],
  "total": 1
}
```

`created_by` is the origin text. `created_by_actor_id` and
`caused_by_actor_id` name who created the run and on whose behalf; the run's
session is created with that cause. `killed_by_actor_id` and
`killed_caused_by_actor_id` name who killed it. All four are `null` on runs
from before attribution, and the kill pair is `null` when the kill names no
person (for example a `/stop` from a chat channel). See
[accounts.md](accounts.md#attribution).

#### `POST /api/workflow-runs`
Start a run. `engine` is `claude-workflow`, `codex-ultracode` or `antigravity-agent`; `budget_usd` is required unless `workflows.allow_unbudgeted` is set. Optional: `title`, `model`, `effort`, `cwd` (must be an existing directory), `sandbox` (`codex-ultracode` only: `read-only`, `workspace-write` or `danger-full-access`, equal to or stricter than `codex.sandbox`; see [workflow-runs.md](workflow-runs.md)). Returns the created run immediately (`pending`, or `running` once dispatched); execution happens in the background. The signed-in person is recorded as the run's actor and cause.

```json
Request:  { "engine": "claude-workflow", "prompt": "Audit samples/batch-07/ for ...", "budget_usd": 12, "title": "Sample batch audit" }
Response: { "id": "wfr-a1b2c3d4", "status": "pending", ... }
```

#### `GET /api/workflow-runs/{id}`
Run detail (same shape as the list items).

#### `POST /api/workflow-runs/{id}/kill`
Terminate a run. Scoped strictly to the run's own session/subprocess; idempotent on already-terminal runs. The kill that ends the run records the signed-in person in `killed_by_actor_id` and `killed_caused_by_actor_id`.

```json
Request:  { "reason": "superseded" }
Response: { "id": "wfr-a1b2c3d4", "status": "killed", ... }
```

#### `GET /api/workflow-runs/{id}/journal`
Journal contents from `<runs_dir>/<run-id>/`: the `run.json` snapshot, the parsed `events.ndjson` lifecycle events (created, started, budget_warning, terminal status, enforced_stop), and `result.md` when the run finished.

```json
Response: {
  "run_json": { "id": "wfr-a1b2c3d4", ... },
  "events": [
    { "ts": "...", "run_id": "wfr-a1b2c3d4", "event": "created", "engine": "claude-workflow", "budget_usd": 12.0, "created_by": "session:main" },
    { "ts": "...", "run_id": "wfr-a1b2c3d4", "event": "started", "session_id": "workflow:wfr-a1b2c3d4", "backend": "claude", "model": "..." }
  ],
  "has_result": false,
  "result": ""
}
```

### Skills

#### `GET /api/skills`
List all skills with aggregated usage statistics.

```json
Response: {
  "skills": [{
    "id": "my-skill", "name": "my-skill", "description": "Query database...",
    "version": "1.0.0", "source": "workspace",
    "enabled": 1, "user_invocable": 1, "model_invocable": 1,
    "allowed_tools": ["Bash", "Read"], "metadata": {},
    "created_at": "2026-03-01T10:00:00.000000+00:00", "updated_at": "2026-03-01T10:00:00.000000+00:00",
    "total_invocations": 5, "success_count": 5,
    "avg_duration_ms": 12.0, "last_used": "2026-03-06 21:00:00"
  }]
}
```

`enabled`, `user_invocable` and `model_invocable` are `1` or `0`. In the row of a
library skill with `failed` `true` (see below) they are `true` or `false`, and
`created_at` and `updated_at` are `null`. `allowed_tools` is `null` when the
skill names no tools. `metadata` has the keys of the frontmatter that Nerve does
not use. `avg_duration_ms` and `last_used` are `null` before the first use.

`source` is `workspace` for a skill in `workspace/skills/` and `platform` for a
read-only skill in `skills/` in the config directory
([platform skills](architecture.md#platform-skills)). Another read-only source
has its own name ([sources and ids](architecture.md#sources-and-ids)).

A skill of the source `library`
([skills from the MCP gateway](config.md#skills-from-the-mcp-gateway)) has
four more fields, from the last good library document:

```json
{
  "id": "@nerve/release-notes", "source": "library", "version": 3,
  "installed_by": "required", "locked": true,
  "managed_by": {"name": "Example Corp", "url": "https://console.example.com/tenants/6b0c1d2e-3f40-4a51-8b62-7c83d94ea5f1/library"},
  "failed": false
}
```

`installed_by` is how the skill got on the agent: `required`, `default`,
`console` (installed on this agent in the console) or `agent` (added on this
agent in Nerve). `locked` is true for a `required` skill:
`PATCH /api/skills/{id}/toggle` refuses it with HTTP 409. `managed_by` names
the organization that manages the library and the page of its console
(`null` when the document has none). `version`, `name`, `description` and
`digest` are of the release that Nerve serves; `version` of a library skill
is its version number (a JSON integer), and of another skill the text of
its frontmatter. `failed` is true for an item
of the document whose archive Nerve could not get: the list has a row for it
with no usage, and `GET /api/skills/{id}` answers 404. `GET /api/skills/{id}`
gives the same fields for the other library skills, all of one document, and
`changes_allowed` (false on a locked instance).

A library skill also has `pin` and `latest`:

```json
{
  "pin": {"version": 2, "in_effect": true, "reason": ""},
  "latest": {"version": 3, "digest": "sha256:...", "name": "Code review", "description": "..."}
}
```

`pin` is `null` when the skill follows updates. While the pin is in effect,
Nerve serves the pinned release. When it is not in effect, `reason` is
`withdrawn` (the library withdrew the pinned release) or `required` (the
organization requires the skill now), and Nerve serves the current release.
The organization keeps the pin until a person follows updates or removes the
install. `latest` is the current release when the pin is in effect and the
current release is higher; else `null`. Each `version` is a number.

The answer has `library` only while Nerve has a library document (external
mode with `mcp_gateway_url`, and a gateway that offers a library):

```json
"library": {
  "offered": true,
  "managed_by": {"name": "Example Corp", "url": "https://console.example.com/tenants/6b0c1d2e-3f40-4a51-8b62-7c83d94ea5f1/library"},
  "changes_allowed": true,
  "suspended": [
    {"id": "@org/escalation-guide", "name": "Escalation guide", "reason": "The on-call contacts are out of date."}
  ]
}
```

`offered` is true. `changes_allowed` is false on a locked instance, which
refuses an add, a remove, a pin, a follow and an own copy. `suspended` lists
the skills that the organization suspended, in id order, with the reason of
the organization: the agent would get them otherwise, and Nerve does not
serve them. They are not in `skills`. Without a library
document, the answer is `{"skills": [...]}`, as in local mode.

A skill id in a path is bare (`code-review`) or qualified
(`@acme/code-review`). The routes take an id with a `/`, as is or encoded
(`/api/skills/%40acme%2Fcode-review`). A string that is not a skill id gets
HTTP 400. `GET /api/skills/@<scope>/usage` gives the skill `@<scope>/usage`;
the usage of that skill is at `/api/skills/@<scope>/usage/usage`.

#### `GET /api/skills/{id}`
Get full skill content, metadata (including `source`), references, and usage stats.
`references` lists the files under `references/`, as paths relative to it.
`files` lists the files that `skill_get` names: each file of the skill
folder other than `SKILL.md` and the files under `scripts/`, as paths
relative to the skill folder, sorted. Names that start with a dot are left
out. The list has at most 200 paths, and Nerve looks at no more than 10000
files and folders of the skill folder.

#### `POST /api/skills`
Create a new skill.

```json
Request:  { "name": "code-review", "description": "Use when a person asks for a code review.", "content": "## Steps\n..." }
Response: { "id": "code-review", "name": "code-review", "created": true }
```

A description of more than 500 characters gets HTTP 400: that is what agents see of it.
When a platform skill has the id that the name gives, the request gets HTTP 403.
When `workspace/skills/` already has a folder for the id, the request gets HTTP
409 with `{"detail": "A skill with the id 'code-review' exists. Choose another name."}`,
and the existing skill does not change.

#### `PUT /api/skills/{id}`
Update a skill's SKILL.md content (full raw file including frontmatter).

```json
Request:  { "content": "---\nname: code-review\ndescription: ...\n---\n\n# Instructions\n..." }
Response: { "id": "code-review", "name": "code-review", "updated": true }
```

A platform skill gets HTTP 403 with
`{"detail": "This skill is provided by the platform and cannot be changed here."}`.

A frontmatter that Nerve cannot read gets HTTP 400 with a sentence that
names the problem, and the file does not change: a block with no closing
`---`, YAML that does not load or is not a mapping, a `name` or
`description` that is not text, or an empty name. A description that the
request changes to one of more than 500 characters gets HTTP 400 too. For example:
`{"detail": "The frontmatter has a name that is not text: YAML reads it as a list. Write the name as text, in quotes if necessary."}`.
The Skills page shows the sentence and keeps the edits. A text with no
frontmatter block is written: the name is the id, and the description is
empty. Nerve skips a byte-order mark at the start of a `SKILL.md`.

#### `DELETE /api/skills/{id}`
Delete a skill (removes the directory, the index row, the on or off choice and
the usage records). A platform skill gets HTTP 403, as for `PUT`.

#### `PATCH /api/skills/{id}/toggle`
Turn a skill on or off. The choice holds across a restart, a reload and a sync,
also when the skill is missing for one scan
([on and off](architecture.md#on-and-off)).

```json
Request:  { "enabled": false }
Response: { "id": "code-review", "enabled": false }
```

#### `GET /api/skills/{id}/usage?limit=50`
Get usage history and aggregate stats for a skill. Each row has `session_id`,
`source`, `version`, `digest` and `action` (`get`, `create` or `update`). The
stats count only `get` rows.

#### `GET /api/skills/stats`
Aggregate usage stats across all skills.

#### `POST /api/skills/sync`
Re-scan the `workspace/skills/` directory and the platform skills directory, and sync to DB. Discovers new skills and removes the index rows of deleted ones. The on or off choice and the usage records of a removed skill stay, so they apply again when it comes back.

### Skills library

External mode with an MCP gateway that offers a library
([skills from the MCP gateway](config.md#skills-from-the-mcp-gateway)). The
routes come before `/api/skills/{id}`. An item id in a path is
`@nerve/<slug>` (a skill of the platform) or `@org/<slug>` (a skill of the
organization), as is or encoded. An error has the body
`{"detail": {"code": "<code>", "message": "<sentence>"}}`, except the
lockdown refusal (HTTP 403, a string `detail`). Without a library, and while
Nerve has no current or last good library document (the gateway offers no
library, or no read succeeded), each route answers 404 `no_library` and
reads and changes nothing.

#### `GET /api/skills/library/browse?q=&tags=&page=`
One page of the items that the organization offers. `q` is the search text,
`tags` a filter of at most 5 tags joined by `,`, and `page` the page, 1 to
1000. An empty `page`, or any parameter name that is in the request twice,
is 400 `invalid_request`. Another parameter given once is ignored.
Nerve passes the query to the gateway and maps each failure of the gateway to
its own code: 400 `invalid_request`, 404 `no_library`, 429 `rate_limited`
(with `Retry-After: 1`), 502 `library_unavailable`.

```json
Response: {
  "items": [{
    "id": "@nerve/meeting-notes", "kind": "skill", "name": "Meeting notes",
    "description": "Write the notes of a meeting from its transcript.",
    "tags": ["meetings", "writing"], "availability": "available", "version": 1,
    "digest": "sha256:8282cea4282170c1d0c54fe855e5ccc149f5ab14d9d8d5b1dde1b1a038365bc5",
    "size": 2048, "agents": 1, "installed_by": "agent"
  }],
  "tags": [{"tag": "writing", "count": 2}, {"tag": "meetings", "count": 1}],
  "total": 2, "page": 1, "pages": 1
}
```

`installed_by` says how the item is in this agent's set (`null` when it is
not). `agents` is the number of agents of the organization whose last
report has the item on.

#### `GET /api/skills/library/items/{id}`
One item with its files: `id`, `name`, `description`, `tags`,
`version`, `digest`, `size`, `agents` (`null` for an item of the set, whose
detail has no use count), `installed_by`, and `files` (`SKILL.md` first,
then the other files in byte order of their paths). A text file (`.md`,
`.svg`) is `{"path": "SKILL.md", "content": "..."}`. An image (`.png`,
`.jpg`, `.jpeg`, `.gif`, `.webp`) is
`{"path": "assets/logo.png", "size": 70, "binary": true}`, with its size in
bytes and no content. For an item that is not in the
set, Nerve asks the gateway at each request whether the organization offers
it (`GET /library/browse?id=`), then fetches its archive by digest, checks
it and keeps it in the cache. The cache holds bytes only: an item that the
organization stops offering gets 404, also when its files are in the cache. 404 `not_found` when the library does not offer the item, 502
`library_unavailable` when Nerve could not get or check its archive.

#### `PUT /api/skills/library/installs/{id}`
Add (install) an item on this agent and turn it on. Nerve sends the write
through the MCP gateway to the control plane in the name of the person of
the request, and takes the answer, the new document, before it answers. The
organization must offer the item as `available`. A `PUT` again keeps the one
install of the control plane and turns the skill on.

```json
Response: { "id": "@nerve/meeting-notes", "installed_by": "agent", "enabled": true }
```

`installed_by` comes from the document after the write, and `enabled`
(whether the item is on now) from the on or off choice of the skill; both
are `null` when the item is not in the agent's set. Errors: 400
`invalid_item_id` for an id that is not `@nerve/<slug>` or `@org/<slug>`; 403 `not_a_person`
for a system or MCP token; 403 on a locked instance; for a refusal of the
gateway 403 `not_allowed`, 409 `not_offered`, 409 `too_many_skills`, 429
`rate_limited` (with the `Retry-After` of the gateway), 404 `no_library`,
or 502 `library_unavailable`; and 500 `installed_not_on` when the install
is done and Nerve could not turn the skill on (a `PUT` again turns it on).
See [adding and removing items](config.md#adding-and-removing-items).

#### `DELETE /api/skills/library/installs/{id}`
Remove the install of an item from this agent, from the console or from
Nerve, in the same way. The on or off choice of the item stays. When the
agent has no install of the item, the remove is done already: Nerve reads
the document again and answers as for a done remove. Until the gateway reads
the document of the control plane again (10 seconds by default), that
document can still show the install. The answer and the errors have the form
of `PUT`, without `installed_not_on`. The organization removes the pin of the
item with the install.

#### `PUT /api/skills/library/pins/{id}?version=&digest=`
Pin an item to its current release ("Pin this version"), or move the pin of
a pinned item to the current release ("Update"). `version` (the version
number in decimal digits, without a sign or a leading zero) and `digest`
name the release that the page showed. Nerve sends the write through the
MCP gateway in the name of the person of the request, as for an install.
The answer has the form of the install answer. Errors: as for an install
(without `installed_not_on`), and 400 `invalid_release` when `version` or
`digest` is missing or not valid, 409 `release_changed` when the current
release is another one now (the page loads the skill again), 409
`item_required` for a Required item.

#### `DELETE /api/skills/library/pins/{id}`
Remove the pin of an item ("Follow updates"): Nerve serves the current
release. When the item has no pin, the change is done already: Nerve reads
the document again. The answer and the errors have the form of the pin.

#### `GET /api/skills/library/offers/{id}`
The newer version of a pinned item (`latest` of the skill) and its changes:

```json
Response: {
  "id": "@nerve/code-review",
  "served": {"version": 2, "digest": "sha256:...", "name": "Code review", "description": "..."},
  "latest": {"version": 3, "digest": "sha256:...", "name": "Code review", "description": "..."},
  "files": [{"path": "SKILL.md", "status": "modified", "stats": {"additions": 3, "deletions": 1}, "hunks": [], "patch": "...", "truncated": false}]
}
```

`files` has a diff of each file of the two releases, in the form of
`file-diff` without `markdown_content`: `SKILL.md` first, then the other
paths. The diff of an image has `binary` true, its `status` (`unchanged`
when the bytes are the same), no counts, no hunks and no patch. Nerve fetches and checks the archive of each release when the cache
does not have it. 404 `no_offer` when the item has no pin in effect with a
higher current release; 502 `library_unavailable` when Nerve could not get
an archive.

#### `POST /api/skills/library/copies/{id}?version=&digest=`
Make an own copy: a skill `<slug>` of this agent in `skills/<slug>/` (the
slug of the item, for both scopes) with
the files of the release that Nerve serves, which `version` and `digest`
name as the page showed it (`version` as for a pin). Then the library skill is off; its install
stays. The Skills library offers Remove for an install from the console or from this agent
(`installed_by` is `console` or `agent`), when `changes_allowed` is true. Nerve writes the frontmatter of the copy
from the name, the description and the version of the release (the number
as a quoted string, such as `version: "3"`), and takes
the text of `SKILL.md` after its frontmatter block as it is, with its line
ends. The copy has no link to
the library, and the request sends nothing to the gateway.

```json
Response: { "id": "@nerve/code-review", "installed_by": "console", "enabled": false, "copy_id": "code-review" }
```

Errors: 400 `invalid_item_id`, 400 `invalid_release`, 403 `not_a_person`,
403 on a locked instance, 404 `no_library`, 404 `not_on_agent` (the item is
not on this agent), 409 `item_required` (a Required skill cannot be off),
409 `release_changed` (Nerve serves another release now), 409 `no_files`
(the files of the release are not in the cache), 409 `skill_exists`
(`skills/<slug>/` exists, or a platform skill has the id; Nerve does not
change it), 422 `copy_not_possible` (the name or the description cannot be
written as frontmatter, the id is one that another route of
`/api/skills/` answers, such as `stats`, or `skills/` is on another file
system than the workspace).

### MCP Servers

#### `GET /api/mcp-servers`
List all MCP servers with aggregated usage statistics.

```json
Response: {
  "servers": [{
    "name": "nerve", "type": "sdk", "enabled": true, "tool_count": 34,
    "total_invocations": 127, "success_count": 125, "avg_duration_ms": null,
    "last_used": "2026-03-14T19:00:00", "first_seen_at": "...", "last_seen_at": "..."
  }]
}
```

#### `GET /api/mcp-servers/{name}`
Get server detail including per-tool breakdown and recent usage.

```json
Response: {
  "name": "nerve", "type": "sdk", ...,
  "tools": [{ "tool_name": "task_list", "invocations": 42, "success_count": 42, "avg_duration_ms": null, "last_used": "..." }],
  "recent_usage": [{ "id": 1, "server_name": "nerve", "tool_name": "task_list", "session_id": "abc", "success": true, "created_at": "..." }]
}
```

#### `GET /api/mcp-servers/{name}/usage?limit=50`
Paginated usage history for a server.

#### `POST /api/mcp-servers/reload`
Re-read MCP server config from YAML files and refresh the in-memory cache. New sessions will use updated config.

```json
Response: { "reloaded": 2, "servers": [...] }
```

### MCP Apps

What the web UI needs to show the view of an MCP tool (see
[mcp-apps.md](mcp-apps.md)). A tool call that opens a view carries `mcp_app`
on its `tool_use` event and its stored block, and `mcp_app_result` once it
has a result (see [Server → Client](#server--client)).

Errors are `{"detail": "<code or message>"}`. While the feature is off, the
config route says so and the session routes answer 404 `mcp_apps_disabled`.
The session routes reach the MCP servers through the session's live Claude
CLI: without one they answer 409 `session_not_running`.

#### `GET /api/mcp-apps/config`
Whether this instance shows MCP Apps (and widgets). `enabled` is true only
when `mcp_apps.enabled` was set when the gateway started, in local mode. The
frame of a view loads `/mcp-app-sandbox.html?csp=<url-encoded JSON>` from
the address of this API.

```json
Response: { "enabled": true }
Response: { "enabled": false }
```

#### `GET /mcp-app-sandbox.html?csp=<url-encoded JSON>`
The sandbox document: the page of every view's and widget's frame (see
[mcp-apps.md](mcp-apps.md#security-model)). Not under `/api`, and without
authentication, like the files of the web UI: a frame's load carries no
token, and the document is static and holds nothing. `csp` is the
`_meta.ui.csp` of the view's resource, as the web UI passes it on; it is
optional. The gateway answers for this path while MCP Apps or the Preview
tab is on; `csp` counts only while MCP Apps is on (a preview sends none).

Every answer for this path carries the header that takes the document's
origin away, also the ones that are not the document:

```
Content-Security-Policy: sandbox allow-scripts allow-forms; default-src 'none';
  script-src 'unsafe-inline' 'unsafe-eval' blob: data: <resourceDomains>;
  style-src 'unsafe-inline' blob: data: <resourceDomains>;
  img-src data: blob: <resourceDomains>; font-src data: blob: <resourceDomains>;
  media-src data: blob: <resourceDomains>; connect-src <connectDomains>;
  worker-src blob: <resourceDomains>; frame-src <frameDomains>; object-src 'none';
  base-uri <baseUriDomains>; form-action <frameDomains>; frame-ancestors 'self'
Cache-Control: no-store
X-Content-Type-Options: nosniff
Referrer-Policy: no-referrer
```

(One line in the response; a directive without sources reads `'none'`.) A
declared source goes in only when it reads as an http(s) or ws(s) origin
and is not on Nerve's own host.

| Status | When |
|--------|------|
| 200 | `GET` or `HEAD`, MCP Apps or the Preview tab on |
| 404 | Both are off |
| 405 | Another method (`Allow: GET, HEAD`) |
| 503 | The web UI is not built: the document is missing |

#### `GET /api/sessions/{session_id}/mcp-apps/resource?server=<server>&uri=<ui://…>`
The document of a view. `html` is untrusted third-party HTML, for the sandbox
frame only. `csp` and `permissions` are the resource's `_meta.ui.csp` and
`_meta.ui.permissions` as the server sent them, `prefers_border` its
`_meta.ui.prefersBorder`; each is null when absent. `cached: true` means the
answer is the copy Nerve kept from an earlier read: the session has no live
CLI, or its read just failed. A copy is served only for a server that
`mcp_servers` has now, enabled.

```json
Response: {
  "uri": "ui://example/view.html",
  "mime_type": "text/html;profile=mcp-app",
  "html": "<!doctype html>…",
  "csp": { "connectDomains": ["https://api.example.com"], "resourceDomains": ["https://cdn.example.com"] },
  "permissions": { "clipboardWrite": {} },
  "prefers_border": true,
  "cached": false
}
```

| Status | `detail` |
|--------|----------|
| 400 | `bad_uri` (not a `ui://` URI, or longer than 2048 characters), `bad_server` |
| 404 | `session_not_found`, `server_not_found` (also for `nerve`), `resource_not_found` |
| 409 | `session_not_running`: no live CLI and no kept copy |
| 502 | The reason: the server or the CLI failed or did not answer in 30 seconds, the resource is not one `text/html;profile=mcp-app` document, or it is larger than 5 MiB |

#### `GET /api/sessions/{session_id}/mcp-apps/tools?server=<server>`
The tools of an MCP server. `read_only` is the tool's `readOnlyHint`
annotation. `visibility` is `_meta.ui.visibility` (`["model", "app"]` when the
server does not say). `resource_uri` is the view the tool is linked to.

```json
Response: {
  "tools": [
    { "name": "show_counter", "read_only": true, "visibility": ["model", "app"], "resource_uri": "ui://example/view.html" },
    { "name": "bump", "read_only": false, "visibility": ["app"], "resource_uri": "ui://example/view.html" },
    { "name": "plain", "read_only": false, "visibility": ["model", "app"], "resource_uri": null }
  ]
}
```

400 `bad_server`; 404 `session_not_found`, `server_not_found`; 409
`session_not_running`; 502 when the server is not connected or the CLI
fails; 504 when the CLI does not answer in 5 seconds.

#### `POST /api/sessions/{session_id}/mcp-apps/tool-call`
Call a tool for a view, with no model turn. `tool` is the tool's own name,
not `mcp__<server>__<tool>`. `arguments` may be left out. The answer is the
MCP `CallToolResult`, also when the tool reports an error (`isError`). A
result over 2 MiB loses its `structuredContent` and gets
`"_meta": {"nerve/truncated": true}`.

```json
Request:  { "server": "example-server", "tool": "bump", "arguments": { "by": 2 } }
Response: { "content": [{ "type": "text", "text": "counter is 2" }], "structuredContent": { "n": 2 } }
Response: { "content": [{ "type": "text", "text": "the tool says no" }], "isError": true }
```

| Status | `detail` |
|--------|----------|
| 400 | `bad_json`, `bad_server`, `bad_tool`, `bad_arguments` (not an object), `body_too_large` (over 1 MiB) |
| 403 | `tool_not_app_visible`: the tool's visibility lacks `app` |
| 404 | `session_not_found`, `server_not_found` (always for `nerve`), `tool_not_found` |
| 409 | `session_not_running` |
| 502 | The reason: the server is not connected, or the CLI could not make the call |
| 504 | The reason: the tool ran longer than 60 seconds, or the CLI did not answer |

The route checks that the tool is for views. It cannot tell the views apart:
that a view calls only its own server, and that a tool which changes
something has the person's consent, is the web UI's part.

### Widgets

What a ```` ```widget ```` block saved in its `localStorage`, kept with the
chat (see [widgets.md](widgets.md#what-a-widget-keeps)). The web UI reads
the states of a chat's widgets before it draws the first of them, and writes
a widget's keys and values when they change. The agent reads them with its
tool `widget_state`.

A widget is named by its id: the first 32 hex digits of the SHA-256 of its
source (of the text's UTF-16 code units, low byte first). Its state is
`items`: a list of `[key, value]` pairs of texts, each key once, in the
order the widget first set the keys. `size` is the number of characters of
the keys and values together, in UTF-16 code units, as a script counts
them. The texts are the widget's own: any character, also half a surrogate
pair, comes back as it went in.

Errors are `{"detail": "<code>"}`. The routes need authentication like the
other session routes. They answer 404 `widgets_disabled` while this instance
draws no widgets (`mcp_apps` is off, or the gateway runs in external mode), and
404 `session_not_found` for a session that does not exist. No route answers
with the state of a chat other than the one in its path.

#### `GET /api/sessions/{session_id}/widget-states`
The saved state of every widget of the chat in one answer, the widget that
changed last first, and the limits the server holds. A widget that saved
nothing is not listed.

```json
Response: {
  "widgets": [
    { "id": "fedcba9876543210fedcba9876543210", "items": [["n", "7"]], "size": 2, "updated_at": "2026-01-02T03:05:00+00:00" },
    { "id": "0123456789abcdef0123456789abcdef", "items": [["ticks", "[\"tent\",\"map\"]"], ["tab", "gear"]], "size": 26, "updated_at": "2026-01-02T03:04:05+00:00" }
  ],
  "limits": { "widget_chars": 65536, "widget_keys": 1024, "chat_chars": 1048576, "chat_widgets": 200 }
}
Response: { "widgets": [], "limits": { "widget_chars": 65536, "widget_keys": 1024, "chat_chars": 1048576, "chat_widgets": 200 } }
```

`limits`: one widget keeps at most `widget_chars` characters in at most
`widget_keys` keys; the widgets of one chat keep at most `chat_chars`
characters together, and at most `chat_widgets` of them have state.

#### `PUT /api/sessions/{session_id}/widget-states/{widget_id}`
Replace what one widget saved with `items`. The last write wins. An empty
list forgets the widget, like the delete below: the answer then has `size`
0 and `updated_at` null.

```json
Request:  { "items": [["ticks", "[\"tent\",\"map\"]"], ["tab", "gear"]] }
Response: { "id": "0123456789abcdef0123456789abcdef", "size": 26, "updated_at": "2026-01-02T03:04:05+00:00" }
Request:  { "items": [] }
Response: { "id": "fedcba9876543210fedcba9876543210", "size": 0, "updated_at": null }
```

| Status | `detail` |
|--------|----------|
| 400 | `bad_widget_id` (not 32 lowercase hex digits), `bad_json` (the body is not a JSON object), `bad_items` (not a list of pairs of texts with each key once) |
| 404 | `session_not_found`, `widgets_disabled` |
| 413 | `body_too_large` (over 512 KiB), `widget_too_large` (over 65,536 characters), `too_many_keys` (over 1,024 keys), `chat_full` (the widgets of the chat would keep more than 1,048,576 characters together), `too_many_widgets` (200 widgets of the chat have state, and this one has none) |

A write that is refused changes nothing.

#### `DELETE /api/sessions/{session_id}/widget-states/{widget_id}`
Forget what one widget saved (Reset in the web UI). `deleted` says whether
there was something. 400 `bad_widget_id`; 404 `session_not_found`,
`widgets_disabled`.

```json
Response: { "deleted": true }
Response: { "deleted": false }
```

### Workspace Files

Read-only browsing for the Files page. Paths are relative to the workspace root.
Paths matched by `files.exclude` (see [config.md](config.md#files-page)), paths
outside the workspace, and symlinks that lead to either get 404. There is no
write route: saves go through `PUT /api/memory/file/{path}`.

#### `GET /api/workspace/list?path=<dir>`
One directory's visible children, directories first. `path` is empty for the root.

```json
Response: {
  "path": "drafts",
  "entries": [
    { "name": "plan.md", "path": "drafts/plan.md", "type": "file", "size": 812,
      "modified": "2026-11-10T01:00:00+00:00",
      "read_only": true, "read_only_reason": "not_memory" }
  ],
  "total": 1,
  "truncated": false
}
```

`read_only_reason` is `not_memory` (only memory markdown is writable) or
`lockdown` (a reviewed file on a locked instance), and `null` for a file that
`PUT /api/memory/file` would save. Directories carry no write state. Past
`files.max_entries`, `truncated` is true and `total` counts every entry.

#### `GET /api/workspace/file?path=<file>`
A file's text, as UTF-8. A binary or non-UTF-8 file comes back with
`binary: true`, and a file over `files.max_file_bytes` with `too_large: true`.
Either way `content` is empty.

```json
Response: { "path": "TOOLS.md", "name": "TOOLS.md", "size": 17325, "content": "...",
            "binary": false, "too_large": false,
            "read_only": false, "read_only_reason": null }
```

#### `GET /api/workspace/download?path=<file>`
The file itself, as `application/octet-stream` with
`Content-Disposition: attachment`, under the name the path asks for. The same
404s as the read route apply, and `files.max_file_bytes` does not: this is how
the Files page offers binary and oversized files. A link can't send a header,
so the page passes the session token as `?token=`.

With `?inline=1`, a raster image (by extension: `.png`, `.jpg`/`.jpeg`, `.gif`,
`.webp`, `.avif`, `.bmp`) comes back under its own type with
`Content-Disposition: inline`, `X-Content-Type-Options: nosniff` and
`Content-Security-Policy: default-src 'none'; img-src 'self' data:; sandbox`, for
the Files page preview. Any other file ignores the flag and stays an attachment.

#### `GET /api/files/uploads/{id}`
A file uploaded to a chat, or the copy of an image that `send_file` kept
(see [web-ui.md](web-ui.md#tool-call-rendering)). A raster image (PNG, JPEG, GIF, WebP, AVIF, BMP, by
its stored type) is sent inline with the headers above, so it opens in a tab
instead of downloading. Any other type, SVG and HTML included, is an
attachment, because opened as a page of the panel's origin a script in it could
read the session token. `?download=1` makes an image an attachment too.

### Preview

What the Preview tab of the web UI reads (see
[Preview](web-ui.md#preview)). `path` is the path of a bundle: relative to
the workspace, or an absolute path below it. Errors are
`{"detail": {"code": "<code>", "message": "<sentence>"}}`, and a text as
`detail` for a refusal of the sign-in. The routes exist
only with `artifacts.preview` on; the web UI learns of them from
[`GET /api/auth/me`](#get-apiauthme).

#### `GET /api/preview/bundle?path=<path>`
The description of the bundle of `path`. `files[].path` is relative to the
root of the bundle, `type` comes from the file extension. `fingerprint`
changes when a file of the bundle is added, removed or written. `modified`
is the newest modification time of a file, in milliseconds since the epoch.

```json
Response: {
  "path": "decks/demo/index.html",
  "root": "decks/demo",
  "root_path": "/home/alice/workspace/decks/demo",
  "kind": "folder",
  "entry": "index.html",
  "files": [
    { "path": "index.html", "size": 2048, "type": "text/html" },
    { "path": "style.css", "size": 512, "type": "text/css" }
  ],
  "size": 2560,
  "fingerprint": "<64 hexadecimal digits>",
  "modified": 1767225600000
}
```

`kind` is `folder`, `page`, `image`, `markdown` or `csv`. The bundle of a
Markdown or CSV file has a generated `index.html`, the source file as
`source.md` or `data.csv`, and the kit files that the page names (see
[the artifact kit](artifact-kit.md)); its `root` is the folder of the file.
The entry page of any bundle that names a kit file (`nerve-kit/<name>`,
found as text in its first 1 MiB) gets that file in `files`. A refused path: 403 `outside_workspace`; 404 `not_found`;
422 `invalid_path`, `workspace_root`, `hidden`, `link`, `special_file`,
`unsupported`, `no_entry`, `file_too_large`, `too_many_files`,
`path_too_long`, `reserved_path` (a folder with its own `nerve-kit/`
folder), `kit_missing` (the web UI is not built), `not_text` (a Markdown or
CSV file that is not UTF-8 text), `source_too_large` (a Markdown or CSV file
above 5 MiB, or a CSV file with more than 10,000 rows, 200 columns or
200,000 cells). 409 `stale_description` when a file changed while it was
described (the entry page or the Markdown or CSV file is opened again after
the walk): read the description again.

#### `GET /api/preview/file?path=<path>&file=<file>&fingerprint=<fingerprint>`
The bytes of the file `file` (relative to the root of the bundle of `path`).
Only a file of the description: any other is 404 `not_in_bundle`.
`fingerprint` is the one of the description that the bundle route answered.
The gateway keeps at most 64 descriptions (by path and fingerprint, so two
states of one path can be kept). One goes when it was not used for one
minute (a successful read here uses it), or when it is the one used least
recently and a new one needs its place. This route never walks the bundle. 409 `stale_description` when the description is not
kept (or `fingerprint` is missing), or when the opened file is not the
described one (its size, modification time, status change time, inode or
device differ, or it changes during the read): read the bundle again. Each
read opens the file below the workspace without following a link on any
name, and refuses a file that is not a regular file. A file
above the limit of one preview is 413 `too_large`. A file that cannot be
opened any more is 404 `not_found`, or 422 with a code of the bundle route.
The answer has the type
of the description and these headers, so that it is never a page of this
address:

```
Content-Disposition: attachment
Content-Security-Policy: sandbox; default-src 'none'
X-Content-Type-Options: nosniff
Cache-Control: no-store
```

### Artifacts

#### `POST /api/artifacts/publish`
The **Publish** button of the Preview tab: publish the bundle of `path` (see
[Preview](web-ui.md#preview)) to the platform as an artifact, for the
members of this agent. The route runs the handler of the tool
`publish_artifact` with the person of the request as the actor, and names
that person to the platform as the publisher. With `artifact_id`, the
publish is a new version of that artifact. It exists only in external mode
with `artifacts.publish` on (see [Artifacts](config.md#artifacts)).

```json
Request: { "path": "decks/q3/index.html", "title": "Q3 review", "artifact_id": null }
Response: {
  "artifact_id": "7d1c2b3a-4e5f-4a6b-8c7d-9e0f1a2b3c4d",
  "version": 1,
  "viewer_url": "https://artifacts.example.test/t/<tenant>/a/7d1c2b3a-4e5f-4a6b-8c7d-9e0f1a2b3c4d",
  "expires_at": "2026-12-25T10:00:00Z",
  "title": "Q3 review",
  "changed_after": false
}
```

The version is exactly the bytes that the publish read and hashed.
`changed_after` is `true` when a file of the bundle changed after the
publish read it: the version has the earlier state, and the next publish
sends the newer one.

Errors are `{"detail": {"code": "<code>", "message": "<sentence>"}}`. The
`message` is a sentence for a person. 400 `invalid_arguments`; 404
`not_found` (no artifact `artifact_id` of this agent: publish without
`artifact_id` to make a new artifact); 409 `server_missing`
(the catalog of the MCP gateway has no `nerve-artifacts` server for this agent),
`server_refused` (the gateway did not let the agent use the server: the
policy of the tenant, or no working credential) and
`upload_origins_missing` (`artifacts.upload_origins` is empty); 502
`upload_failed` (an upload did not end: the message names the file and the
HTTP status; also bytes that differ from the hashed ones when they are
sent), `upload_origin_refused` (the platform returned an upload address
outside `artifacts.upload_origins`; nothing was sent to any link of that
answer) and `platform_error` (also an answer of the platform that is not
valid: a field that is not of its type, an `artifact_id` that is not the
one of the version; the message then has no text of the answer); 503
`platform_unavailable` and `platform_busy`; 422 for every
other code: a refusal of the bundle (the codes of
[`GET /api/preview/bundle`](#get-apipreviewbundlepathpath), also its
`not_found` for a path that does not exist, and `changed` for a file that
is not the described file when it is opened for the upload) or a refusal
reason of the platform (for example
`restricted_egress` or `limit_tenant_storage`). With `version_not_pending`, the
platform removed the version before the publish ended, and the artifact stays.
With `limit_version_count`, the artifact takes no more versions: publish without
`artifact_id`. No answer holds an upload link.

Some errors have another `detail`. It is the list of the validation errors for
a 422 of a body that is not JSON or does not have the fields of the request. It
is a text for a 400 of a body that cannot be decoded, and for a refusal of the
sign-in (401, 403 or 503).

#### `GET /api/artifacts?path=<path>`
The artifacts that this agent published with `POST /api/artifacts/publish` or
with the tool `publish_artifact`, the last publish first. This is a list of what
this agent published, not of what the platform still has: an artifact that was
removed there stays in the list until the next publish of it is refused with
`not_found`. The route exists only where `POST /api/artifacts/publish` exists.

```json
Response: { "artifacts": [{
  "artifact_id": "7d1c2b3a-4e5f-4a6b-8c7d-9e0f1a2b3c4d",
  "path": "decks/q3/index.html",
  "title": "Q3 review",
  "version": 2,
  "viewer_url": "https://artifacts.example.test/t/<tenant>/a/7d1c2b3a-4e5f-4a6b-8c7d-9e0f1a2b3c4d",
  "expires_at": "2026-12-25T10:00:00Z",
  "published_at": "2026-12-11T10:00:00.123456+00:00",
  "session_id": "3f2a9c1e"
}] }
```

With `path` (relative to the workspace, or an absolute path below it), only the
artifacts of that bundle. A folder and its `index.html` are the same bundle. A
path that can have no bundle gives an empty list. To publish a new version of a
file, take the first artifact of its path.

- Each artifact has the values of its highest version. `path` is the `path` of
  the bundle of that version (see
  [`GET /api/preview/bundle`](#get-apipreviewbundlepathpath)), so a new version
  from another path moves the artifact to that path.
- `session_id` is the session in which the tool published the version, and
  `null` for the **Publish** button. The session can be deleted.
- An artifact past `expires_at` is not in the list: the platform does not know
  it any more.
- The [shares of chats](#chat-shares) are not in the list, and neither are the
  artifacts from before Nerve kept it, until their next version.

### Chat shares

A person shares a chat, or one answer of it (the assistant message and
the nearest user message before it), as an artifact. The runtime exports
the chat as data for the kit page `nerve-kit/chat.js`: the texts, one line
for each tool call (the name and the state, never the input or the
output), the images of the uploads and of `send_file`, a line for each
other file, and SVG pictures of the diagrams and charts that the browser of
the person drew. Thinking is never in a share. The routes exist only where
`POST /api/artifacts/publish` exists. Any member of the agent may share any
chat, and may list the shares. Only a person prepares and makes a share: a
system or MCP token gets 403 `person_required`. `message_id` is `null` for
the whole chat. Errors are as for `POST /api/artifacts/publish`, and also
404 `session_not_found`, 400 `invalid_scope` (the message is not an
assistant message of this chat), 400 `invalid_arguments` (a body that is
not JSON, or a title that is empty, longer than 200 characters, or has a
control character), 413 `too_large` (a share body above 33 MiB or a
prepare body above 64 KiB: refused by its `Content-Length` before it is
read, or when a body without a length passes the limit; a request that is
not of a person gets 403 before its body is read) and 422 `too_large`
(more than 500 images, where each image of a message counts, more than
200 MiB of image files together, more than 200 diagrams and charts, pictures
of more than 32 MiB together, or more than 20 MiB of data).

The images are the images of the uploads of the chat and the images that
`send_file` sent from below the workspace: the copy that `send_file` kept,
when its result names one, else the file at its path. An image that `files.exclude`
hides (see [Files page](config.md#files-page)) is not in a share, as the download route
refuses it; the uploads are not checked against `files.exclude`, as their
route does not check them.

#### `GET /api/sessions/{session_id}/shares`
The shares of a chat, with the last version of each.

```json
Response: { "shares": [{ "message_id": null, "artifact_id": "7d1c2b3a-...", "version": 2,
  "viewer_url": "https://artifacts.example.test/t/<tenant>/a/7d1c2b3a-...", "title": "Q3 review",
  "updated_at": "2026-12-09T10:00:00+00:00" }] }
```

#### `POST /api/sessions/{session_id}/shares/prepare`
What a share holds, before the person shares. `existing` is the earlier
share of the same chat or answer, or `null`. `warnings` counts the texts
that look like a credential (GitHub, AWS, Anthropic, OpenAI and Slack keys
and tokens, private keys, JSON Web Tokens); no value is in the answer.
`pictures` are the diagrams and charts for the browser to draw as SVG.

```json
Request: { "message_id": null }
Response: {
  "title": "Q3 review",
  "existing": { "artifact_id": "7d1c2b3a-...", "version": 2, "viewer_url": "https://...", "title": "Q3 review" },
  "counts": { "messages": 12, "images": 3, "pictures": 2, "tool_calls": 40 },
  "left_out": { "files": 1, "images": 0, "widgets": 1 },
  "names": ["Alice", "Bob"],
  "warnings": [{ "kind": "github_token", "label": "GitHub token", "count": 1 }],
  "pictures": [{ "kind": "mermaid", "source": "graph TD; A-->B" }],
  "limits": { "max_pictures": 200, "max_picture_bytes": 2097152, "max_picture_total_bytes": 33554432 }
}
```

#### `POST /api/sessions/{session_id}/shares`
Share the chat or the answer. The export runs again, so a message that
came after the prepare is in the share. A picture goes into the share only
when its `kind` and `source` are those of a diagram or chart of this
export, and its `svg` starts with `<svg` (after white space and an XML
declaration) and has at most 2 MiB; else the diagram shows as code. With an
earlier share, the share is a new version of that artifact; when the
platform does not know that artifact any more (unpublished or expired),
the share is a new artifact and `new_artifact` is `true`. One share of a
chat or answer runs at a time: a second request waits for the first. The
person is named to the platform as the publisher.

```json
Request: { "message_id": null, "title": "Q3 review", "pictures": [{ "kind": "mermaid", "source": "graph TD; A-->B", "svg": "<svg ...>" }] }
Response: { "message_id": null, "artifact_id": "7d1c2b3a-...", "version": 3, "viewer_url": "https://...",
  "expires_at": "2026-12-25T10:00:00Z", "title": "Q3 review", "changed_after": false, "new_artifact": false }
```

### Memory Files

#### `GET /api/memory/files`
List the memory files: markdown files at the workspace root and under `memory/`.

#### `GET /api/memory/file/{path}`
Read a memory file. Any other path gets 403.

#### `PUT /api/memory/file/{path}`
Write a memory file. Any other path gets 403. On a locked instance, the
reviewed root files (`SOUL.md`, `AGENTS.md` and the others) also get 403.

```json
Request: { "content": "# Updated content..." }
```

### memU Semantic Memory

#### `GET /api/memory/memu`
Get memU categories, items, and indexed resources.

```json
Response: {
  "available": true,
  "categories": [{ "id": "...", "name": "preferences", "description": "...", "summary": "..." }],
  "items": [{ "id": "...", "memory_type": "profile", "summary": "User works at Acme Corp", "resource_id": "...", "created_at": "...", "happened_at": "..." }],
  "resources": [{ "id": "...", "url": "/path/to/file.md", "modality": "document", "caption": "...", "created_at": "..." }],
  "category_items": { "category_id": ["item_id_1", "item_id_2"] }
}
```

#### `POST /api/memory/memu/categories`
Create a new category.

```json
Request:  { "name": "travel", "description": "Travel plans and logistics" }
Response: { "name": "travel", "created": true }
```

#### `PATCH /api/memory/memu/categories/{id}`
Update a category's summary or description. Re-embeds the category after update.

```json
Request:  { "summary": "Updated summary text", "description": "New description" }
Response: { "id": "...", "updated": true }
```

#### `PATCH /api/memory/memu/items/{id}`
Update a memory item's content, type, or category assignments.

```json
Request:  { "content": "New text", "memory_type": "knowledge", "categories": ["work"] }
Response: { "id": "...", "updated": true }
```

#### `DELETE /api/memory/memu/items/{id}`
Delete a memory item.

```json
Response: { "id": "...", "deleted": true }
```

#### `GET /api/memory/memu/health`
memU service health metrics and operation stats.

```json
Response: {
  "initialized_at": "...", "service_available": true,
  "operations": { "recall": { "call_count": 5, "avg_duration_s": 0.8, "error_count": 0 }, ... },
  "in_flight": [],
  "database": { "total_items": 2924, "total_categories": 24, "db_size_mb": 132.97, "type_distribution": { "profile": 671, ... } }
}
```

#### `GET /api/memory/memu/audit?action=&target_type=&limit=100&offset=0`
Paginated audit log of memU mutations.

```json
Response: {
  "logs": [{ "id": 1, "timestamp": "...", "action": "item_deleted", "target_type": "item", "target_id": "abc123", "source": "agent_tool", "details": {} }],
  "offset": 0, "limit": 100
}
```

### GitHub

#### `GET /api/github/pulls?url=...&url=...`
Summaries of 1 to 10 GitHub pull requests, for the PR cards in the chat. Each
`url` must be exactly `https://github.com/<owner>/<repo>/pull/<number>`. Any
other value refuses the whole request with 400. The server runs
`gh pr view <number> --repo github.com/<owner>/<repo> --json ...` with its own
`gh` login. No shell runs, and the URL parts go to `gh` as separate arguments.
The server keeps each result (also an error) for 60 s, and requests for one URL
in that time share one `gh` call. At most 4 `gh` calls run at the same time,
and a call stops after 15 s.

The response has one result per distinct `url`, in request order, with `pull`
or `error`. `state` is `draft`, `open`, `merged` or `closed`. `review` is
`approved`, `changes_requested`, `review_required` or `null`. `error` is
`no_access` (`gh` could not read the pull request: no login, no permission or
no such pull request) or `gh_unavailable` (`gh` is not installed, gave no JSON,
or did not answer in time).

```json
Response: {
  "pulls": [
    {
      "url": "https://github.com/example/repo/pull/12", "error": null,
      "pull": {
        "repo": "example/repo", "number": 12, "title": "Fix the flaky login test",
        "state": "open", "review": "approved",
        "checks": { "passed": 12, "failed": 0, "running": 3, "cancelled": 0 },
        "head_ref": "alice/fix-login", "base_ref": "main"
      }
    },
    { "url": "https://github.com/example/repo/pull/13", "pull": null, "error": "no_access" }
  ]
}
```

A check run that ends as success, neutral or skipped counts as passed. A check
run that ends as cancelled or stale counts as cancelled: it gave no result (a
newer run replaced it, a fail-fast matrix stopped it, someone cancelled it), and
it is not a failure. Every other conclusion counts as failed. A check run that
has not completed counts as running. A commit status counts as running while it
is pending or expected.

A cancelled check run that a newer run of the same job replaced is not counted.
A job is the pair `workflowName` and `name`; a newer run is one that started
later (`startedAt`) or has not started yet. The head commit of a pull request
often carries two runs of one workflow — a second trigger fired within seconds
and the workflow's concurrency group cancelled the first — and the card then
counts only the second. A run with a result always counts, whichever run is
newer, and so does a cancelled run that no newer run of its job replaced.

### Diagnostics

#### `GET /api/diagnostics`
System health and status, including task/FTS index health.

```json
Response: {
  "system": { "hostname": "...", "commit": "9f2c4e1a7b3d5f60812c4e6a8b0d2f4618a3c5e7", "memory_mb": 65.2, "disk_free_gb": 180.5 },
  "tasks": { "total": 92, "active": 16, "done": 76, "fts_indexed": 92, "fts_ok": true },
  "sync": { "github": { "cursor": "...", "last_run": "...", "records_fetched": 3, "records_processed": 3, "error": null } },
  "recent_cron_logs": [...],
  "usage": {
    "last_7d": { ... }, "daily": [...], "by_model": [...], "by_source": [...],
    "by_cron_job": [ { "job_id": "daily-digest", "runs": 7, "sessions": 7, "turns": 9, "input_tokens": 120, "cache_read": 410000, "cache_creation": 95000, "output_tokens": 5400, "cost_usd": 1.84, "estimated_cost_usd": 0.0, ... } ]
  }
}
```

`system.commit` is the git commit of the code the process runs. It is read
once at start (`git rev-parse HEAD` in the checkout Nerve runs from), so it
stays the same after a later `git pull` until the restart. It is `null` when
unknown: the install is not a git checkout, or there is no `git` to ask.

In every usage row, `input_tokens` counts only uncached input. Cache reads
(`cache_read`) and cache writes (`cache_creation`) are separate fields, so
the total input is the sum of the three.

`usage.by_cron_job` attributes each turn to the cron job that caused it:
turns in the job's own sessions (`cron:<job>`, `cron:<job>:<run>`), and
turns of workflow runs that the job started, either as a workflow-run job
or through a `workflow_run_start` call in one of its sessions (review-loop
legs and runs started from another workflow run are not attributed).
Workflow-run turns have source `workflow` in `by_source`, so the per-job
totals can be larger than the `cron` row there. `runs` counts the job's
runs in the same 7-day window that did agent work: runs linked to a cron
session, and workflow runs that began execution. Missed and skipped runs,
and workflow runs that were cancelled while still queued, are not counted,
so `cost_usd / runs` is the average cost per run. Jobs without usage are
omitted.

#### `GET /api/cron/jobs`
The cron jobs and source runners, with their schedule and next run. The list is
empty when the cron service does not run. Each job also has:

| Field | Meaning |
|---|---|
| `type`, `kind` | `cron` with `agent` or `workflow` (a workflow-run job), or `source` with `source` |
| `source` | The file of the job: `system` (`system.yaml`) or `user` (`jobs.yaml`). Not on a source |
| `next_run` | The time of the next run, or `null` when none is scheduled |
| `session_mode`, `lock`, `prompt_file` | As in the job's file. `prompt_file` is `""` for a job without one. Not on a source |
| `gates` | A list of texts: the [run gates](cron.md#run-gates) of the job in words. Not on a source |
| `last_session_id` | The chat with the latest activity among the newest 20 of the job, or `null`. Always `null` on a source |
| `prompt_workspace_path` | The job's `prompt_file` as a path from the workspace root, or `null` when the Files page cannot open it (no prompt file, a missing file, a file outside the workspace, or one that `files.exclude` hides). Not on a source |
| `last_run` | `{status, started_at, finished_at, session_id}` of the latest run, or `null`. `status` is `null` while the run goes on, and `stopped` when somebody stopped the run (see [Stopped runs](cron.md#stopped-runs)). `session_id` is the chat of the run, or `null` when the run has no chat that still exists |
| `running` | The run that goes on, or `null`: `{runs, started_at, session_id}`. `runs` is how many runs of the job go on (a run that somebody starts can overlap a scheduled one); `started_at` and `session_id` are of the one that started last. It tells what the cron service has in progress. `last_run` does not tell it: of two runs that overlap, the later one can end first, and a run that a process left without a result when it stopped has `status` `null` for good |
| `last_finished` | The latest run that has a result (`success` or `error`), or `null`: `{status, started_at, finished_at, summary, error, session_id}`. While a run goes on, this is the run before it; a run that was stopped or missed is not one. `summary` is the result of the run in one line (see [Logging](cron.md#logging)). `finished_at` is `null` when no end is recorded, and `session_id` when the chat of the run was deleted |
| `failures` | How many runs in a row have failed; `0` when the latest result is a success |
| `stats_7d` | `{runs, success, error, missed}`: the runs that started in the last 7 days |

```json
Response: { "jobs": [ { "id": "daily-digest", "type": "cron", "kind": "agent", "enabled": true,
  "schedule": "0 8 * * *", "next_run": "2026-03-02T08:00:00+00:00",
  "last_run": { "status": "success", "started_at": "2026-03-01 08:00:00", "finished_at": "2026-03-01T08:00:41+00:00",
    "session_id": "cron:daily-digest:20260301-080000-0a1b2c3d" },
  "running": null,
  "last_finished": { "status": "success", "started_at": "2026-03-01 08:00:00", "finished_at": "2026-03-01T08:00:41+00:00",
    "summary": "Sent the digest with 4 items", "error": null, "session_id": "cron:daily-digest:20260301-080000-0a1b2c3d" },
  "failures": 0,
  "stats_7d": { "runs": 7, "success": 6, "error": 1, "missed": 0 }, ... } ] }
```

#### `GET /api/cron/jobs/{job_id}/chats?limit=5`
The chats of a job, newest first: one for each session that its runs ran in
and that still exists. `limit` is clamped to 1–50. A chat is its latest run
(`id`, `status`, `started_at`, `finished_at`, `summary`, `error`, `going`,
`interrupted`) with `session_id`, `runs` (the runs in the session),
`first_started_at` (the start of the earliest of them) and `cost_usd` (what
the session has cost so far). `going` is true while the cron service has
that run in progress. `interrupted` is true for a run that has no result and
never will: it was opened before the cron service started, so its process
stopped during it. A run with `status` `null` that is neither has no result
yet: another process can be running it (`nerve cron <job>` in a terminal). A
job with a session per run has one run in each chat. A persistent job has all
the runs of one generation in one chat. A missed run has no session and is
left out. The session list shows these chats under the job (see
[In the session list](cron.md#in-the-session-list)).

```json
Response: { "job_id": "daily-digest", "chats": [ { "id": 12, "job_id": "daily-digest",
  "session_id": "cron:daily-digest:20260301-080000-0a1b2c3d", "status": "success",
  "started_at": "2026-03-01 08:00:00", "finished_at": "2026-03-01T08:00:41+00:00",
  "summary": "Sent the digest with 4 items", "error": null, "going": false, "interrupted": false,
  "runs": 1, "first_started_at": "2026-03-01 08:00:00", "cost_usd": 0.12 } ] }
```

#### `PUT /api/cron/jobs/{job_id}/enabled`
Switch a cron job on or off. Writes `enabled` into the job's YAML file and
reloads the cron jobs (see
[Switching a job on and off](cron.md#switching-a-job-on-and-off)). A person's
action: a system or MCP token gets `403`. Only the job's `enabled:` line
changes. `404` for an unknown job or a source; `409` with the reason under
lockdown, for a file in the workspace's `config/` while workspace sync is on,
for a file that Nerve cannot write, and for a layout where one line
cannot make the change; `400` when the reload refuses the files, which then
get their old text back.

```json
Request:  { "enabled": false }
Response: { "job_id": "daily-digest", "enabled": false }
```

#### `GET /api/cron/logs?job_id=&limit=50&offset=0&hide_empty=0&session_id=`
Get cron job execution logs, newest first. `limit` is clamped to 1–200;
combine with `offset` for pagination. Each log row carries the
`session_id` of the chat session the run executed in (null for source
runners and missed runs), and `records`: the records that a source run
fetched, stored plus dropped by the inbox guardrail (null for other runs). `hide_empty=1` leaves out the source runs
that found nothing new (`records = 0`, status `success`); `total` counts
the rows that the filter keeps. `empty` is the number of those source runs,
with or without the filter.

`summary` is the result of an agent run that succeeded, in one line (see
[Logging](cron.md#logging)); it is `null` for every other run. `going` and
`interrupted` tell of a run with `status` `null` what the cron service knows
(see the chats of a job above): it has the run in progress, or the run was
left without a result when its process stopped. With neither, the run has no
result yet.

`session_id=<id>` keeps the runs in that session: the runs of one chat of a
persistent job. `total` and `empty` then count the runs of that session.
Each log row has `session_cost_usd`: what the session of the run has cost so
far, or `null` when the run has no session that still exists. For a job with
a session per run, that is the cost of the run. The runs of a persistent job
share a session, and so its cost.

Each log row also carries `actor_id` (who started the run) and
`caused_by_actor_id` (on whose behalf). Both are the system actor for a
scheduled run, and the person for a run that a person started with
`POST /api/cron/jobs/{job_id}/trigger`. Both are `null` on older rows. See
[Attribution](accounts.md#attribution).

`status` is `success`, `error`, `stopped`, `missed`, or `null` without a result.
`output` is the end of all text of an agent run (about 2000 characters), also of
the text between its tool calls, while `summary` comes from its last answer. For
a source or workflow run, `output` says what the run did. `error` says why a run
did not succeed. A source run that failed can have the reason only in `output`,
such as `0 ingested, error: timeout`. `output` and `error` can be `null`.

`as_of` is set on the catch-up of an agent or workflow job: the moment, in
UTC, that its gates were asked about (see
[`agent_activity`](cron.md#agent_activity)). It is `null` for every other run.

```json
Response: {
  "logs": [ { "id": 12, "job_id": "...", "status": "success", "session_id": "cron:...", "records": null, "actor_id": "…", "caused_by_actor_id": "…", ... } ],
  "total": 234,
  "empty": 5400,
  "limit": 50,
  "offset": 0
}
```

#### `POST /api/cron/jobs/{job_id}/trigger`
Run a cron job or a source runner now, and wait until the run ends. The run
log records the signed-in person as actor and cause. A session that the run
creates (an isolated run, or a new generation of a persistent job) has the
person as its cause; a persistent job's current session keeps its cause. The
workflow run that a workflow-run job starts is the system actor's, for the
person. Returns 404 for an unknown job.

```json
Response: { "job_id": "morning-briefing", "triggered": true }
```

#### `POST /api/cron/jobs/{job_id}/rotate`
Close the current chat of a persistent job and start an empty one, which the
next run uses. The old chat stays in the history. Returns 404 for an unknown job
and for a job that is not persistent.

```json
Response: { "job_id": "monitor", "rotated": true, "session_age_hours": 5.25,
  "old_session_id": "cron:monitor:20260301-080000-0a1b2c3d", "new_session_id": "cron:monitor:20260301-131500-4e5f6a7b" }
```

When the job has no chat yet, `rotated` is `false` and the two ids are `null`.
`session_age_hours` is `null` when the chat was never connected.

#### `GET /api/cron/schedule`
The next moment the instance will start work on its own, and what each job's
gates forecast for its next run, judged from what is known now. `next` is the
earliest, within 7 days, of: the first run of each enabled cron job that its
gates forecast will happen (its next run, or one of its next few runs when a
gate that reasons about the time skips the next one), the next run of each
source runner, except one whose source reads a buffer only the running
instance writes (`Source.push_fed`: the hosted GitHub source, the channel
drains) while nothing delivered waits in it, and the
earliest pending session wakeup — never the cleanup job or the wakeup sweep;
`null` when nothing is due. `at` is UTC, and can be a
little in the past for a session wakeup that came due but has not fired yet;
`kind` is `cron`, `source` or `wakeup`; `name` is the job id, `source:<name>` or
`wakeup:<first 8 characters of the session id>`, limited to `[A-Za-z0-9._:-]`
(`_` takes the place of another character) and 64 characters, so it can differ
from the `id` in `jobs`. `jobs` has the jobs of
`GET /api/cron/jobs`: `forecast` is `run` or `skip` for a job with a next run and
`null` otherwise, and `reason` says why a skip (for a `Source.push_fed` source
with nothing waiting in its buffer, the scheduled run still fires but is not
counted in `next`). See [What runs next](cron.md#what-runs-next).

```json
Response: {
  "next": { "at": "2026-03-02T09:00:00+00:00", "name": "digest", "kind": "cron" },
  "jobs": [
    { "id": "planner", "next_run": "2026-03-02T08:00:00+00:00", "forecast": "skip",
      "reason": "gate 'tasks' not satisfied (pending tasks exist)" },
    { "id": "digest", "next_run": "2026-03-02T09:00:00+00:00", "forecast": "run", "reason": null }
  ]
}
```

### Health

#### `GET /health`
No auth required.

```json
Response: { "status": "ok", "version": "0.1.0", "generation": "6f1a0c2b9e4d7a31" }
```

`generation` is a random value fixed when the process started. It is what
tells the new process from the old one still answering as it shuts down,
which is what makes `POST /api/system/restart` observable: the setup page
polls `/health` until the value changes. Deliberately opaque — an uptime or
a counter would tell an anonymous caller how long the box has been up.

For the same reason, `/health` does not say which build runs: `version` is
fixed, and the commit is reported only to signed-in callers, as
`system.commit` of [`GET /api/diagnostics`](#get-apidiagnostics).

## WebSocket Protocol

Connect to `ws[s]://host:port/ws?token=<jwt>` (the `nerve_token` cookie works
too). The token is resolved to an actor at admission. A credential that names
nobody is refused with close code `4001`. The actor stays fixed until the socket
reconnects. Disabling the account closes the socket with code `1008`.

Unlike REST, a WebSocket never hands back a refreshed token — it has no
response headers. The browser's ordinary REST traffic keeps the stored token
fresh.

### Client → Server

```typescript
// Send a chat message. client_msg_id (optional) identifies it: a resend
// with the same id runs once, and the queue entry and started turn carry it.
// mode "steer": while a turn that a message of this WebSocket started runs
// on a runtime that can steer (AgentCapabilities.steer), the message goes
// into that turn. The model reads it at its next step. It is listed in
// queue_update.steering until then, and steer_delivered marks where it went
// in. A turn that the instance starts itself in a chat of the web UI takes
// the message in the same way: a scheduled wakeup, a "Run later" message,
// the continuation after a restart, the wake-up when a session that the
// chat started ends a turn, the first turn of a chat for a plan or a task.
// Where the turn cannot take it (a turn from a
// channel, POST /api/chat or a cron job, whose reply goes to its own
// sender; a turn that the instance starts in a session that is not a chat
// of the web UI; a compact; a stop that started; a refusal), it is queued,
// as with mode "queue" (the default). A steered message that its turn
// did not read (the turn was interrupted first) is queued when the turn
// ends. A steer without client_msg_id gets one from the server ("srv_…"),
// in its echo and its delivery.
// skill (optional): the id of a skill that the message starts. The model gets
// the skill's instructions with the message, as skill_get gives them; the
// stored message is content alone. A skill that is off, or that the session
// does not have, gets an error event, and the message does not run.
{ type: "message", content: "Hello", session_id: "main", file_ids?: [], model?: "…", client_msg_id?: "4b6f…", mode?: "steer" | "queue", skill?: "release-notes" }

// Stop the session's turn; background agents keep running (records a
// stop_requested session event for the connection's person). The web UI
// stops over REST (POST /api/sessions/{id}/stop) to get the structured result.
{ type: "stop", session_id: "main" }

// Switch active session (drops this socket's agent subscriptions). A session
// that does not exist, or a session_id that is no string, answers
// { type: "session_not_found", session_id } and changes nothing: the socket
// stays open and follows the session it followed.
{ type: "switch_session", session_id: "abc123" }

// Follow one agent's live transcript (agent_event frames) / stop following.
// At most 8 per socket: subscribing to a 9th drops the oldest. An unknown
// agent, or one not in the active session, answers
// { type: "error", session_id, error: "agent_not_found" }. That error is
// about the subscription only, not the turn: the web UI ignores it.
{ type: "agent_subscribe", session_id: "s-1234", agent_id: "ag_3f9a1c2b7d4e" }
{ type: "agent_unsubscribe", session_id: "s-1234", agent_id: "ag_3f9a1c2b7d4e" }

// Fork a session
{ type: "fork", session_id: "main", at_message_id: "msg-42", title: "My Fork" }

// Resume a stopped/idle session (records a created session event with
// reason "resume" for the connection's person)
{ type: "resume", session_id: "abc123" }

// Answer an interactive tool (AskUserQuestion, plan approval, an ask_form
// form). denied: true refuses it, and message reaches the agent verbatim as
// the refusal: for ExitPlanMode that is "Request changes" — the agent stays in
// plan mode, revises the plan and calls ExitPlanMode again (a new
// interaction). For ExitPlanMode, result: null approves the plan as it is, and
// result: { plan: "<text>" } approves the person's edit of it: the CLI saves
// the text to the plan file and tells the agent the plan was edited.
// For a form (interaction_type "form"), result: { answers: { <question id>:
// "text" | ["item", …] } }: a string for choice, text and url questions, a
// list for multi, list and repos (choice: the option's label, or the Other…
// text; multi: the labels, with the Other… text as one more item). Leave out
// an optional question the person left empty; "", [] and blanks count as
// left empty too. The server trims every value, drops blank and repeated
// items, cuts a value to 4000 characters, and leaves out what breaks the
// question's rules (a repos item that is not owner/name, a url that is not
// http(s)://host, a value that is not an option when allow_other is false)
{ type: "answer_interaction", session_id: "main", interaction_id: "uuid", result?: { … }, denied?: false, message?: "" }

// Keep-alive
{ type: "ping" }
```

### Server → Client

Session events go to the sockets bound to that session; the client drops
those for another session. Events marked *global* go to every socket.
[openapi.json](openapi.json) has the models of most events under
`components.schemas`, and `LiveEvent` is their union. Some events have no
model, for example `agent_update`, so a client must skip a `type` that it does
not know.

```typescript
// Streaming token, thinking, tool calls and results of the orchestrator's
// turn. Sub-agent work never appears here (see agent_event). tool_use_id is
// null when the runtime gives none, also in tool_output.
{ type: "token", session_id: "main", content: "Hello" }
{ type: "thinking", session_id: "main", content: "Let me check..." }
{ type: "tool_use", session_id: "main", tool: "Read", input: { file_path: "..." }, tool_use_id: "toolu_..." }
{ type: "tool_result", session_id: "main", tool_use_id: "toolu_...", result: "...", is_error: false }
// With MCP Apps on, the call of a tool that is linked to a view names it
// (server as configured, the tool's own name), and its result comes also as
// an MCP CallToolResult (content is always a list). The stored tool_call
// block of the message carries the same two keys. A call that the person
// stopped or refused has no mcp_app_result: the tool gave no result.
{ type: "tool_use", session_id: "main", tool: "mcp__example-server__show_counter", input: {}, tool_use_id: "toolu_...", mcp_app: { server: "example-server", tool: "show_counter", resource_uri: "ui://example/view.html" } }
{ type: "tool_result", session_id: "main", tool_use_id: "toolu_...", result: "{\"n\":0}", is_error: false, mcp_app_result: { content: [{ type: "text", text: "{\"n\":0}" }], structuredContent?: { n: 0 }, isError?: true, _meta?: { … } } }
// In a synced Codex thread: message_id is the stored message of the call
{ type: "tool_result", session_id: "codex:…", message_id: 42, tool_use_id: "call_...", result: "...", is_error: false }
// Live output of a running command (Codex)
{ type: "tool_output", session_id: "main", tool_use_id: "toolu_...", content: "..." }

// The model read a steered message (mode "steer"). The reply before this
// point is one assistant message, then this user message, then the rest of
// the turn: the stored rows are in the same order. retracted_text is reply
// text that was streamed just before and that is not in the conversation
// (the runtime stopped that answer): remove it from the end of the reply.
{ type: "steer_delivered", session_id: "main", client_msg_id: "4b6f…", content: "also check the logs", blocks: null, actor_id: "…", retracted_text: "" }

// The context use after one model call of the running turn (Codex): the
// context bar shows it before the turn ends. max_context_tokens is null when
// the model's window is not known.
{ type: "context_usage", session_id: "main", context_tokens: 20662, max_context_tokens: 272000 }

// Turn complete (context usage). max_context_tokens is the context window:
// the one the runtime reports (Claude is asked at the end of the turn and
// names the window that it compacts at), else the model's window.
// context_tokens is how full the context is: what the runtime measured at
// the end of the turn (Claude), or the input tokens of the turn's last model
// call (Codex). After a compact, Claude's number is in usage, and Codex's is
// its estimate of the new context. The context bar shows it;
// without it, the bar shows an estimate from the turn's usage.
{ type: "done", session_id: "main", usage?: { input_tokens: 1234, output_tokens: 567, cache_read_input_tokens: 890, cache_creation_input_tokens: 0, context_tokens?: 20662 }, max_context_tokens?: 400000, num_turns?: 1, context_tokens?: 20662 }

// Turn stopped by a user / error
{ type: "stopped", session_id: "main" }
{ type: "error", session_id: "main", error: "..." }
// A message refused because Nerve is shutting down, sent to its sender only.
// With client_msg_id, a tab that queued the message behind a running turn
// puts the text back in the composer and keeps streaming that turn.
{ type: "error", session_id: "main", error: "...", client_msg_id: "4b6f…" | null }
// A message for a session that does not exist is refused the same way, with
// the session_id of the message, and the socket stays open.

// An autonomous turn starts (the runtime resumed after background work
// settled). triggers names the agents that settled since the last turn
// (at most 5; more counts the rest); both are absent when nothing did.
{ type: "auto_turn", session_id: "main", triggers?: [{ agent_id: "ag_…", label: "build-chart", kind: "agent", status: "completed" }], more?: 0 }

// A turn fired by a scheduled wakeup starts
{ type: "wakeup", session_id: "main" }

// Another client of this session sent a message (the sender sees its own
// optimistically; actor_id is who sent it, matching the stored row)
{ type: "user_message", session_id: "main", content: "Hello", blocks: null, actor_id: "…", client_msg_id: "4b6f…" | null }

// Sent on every bind (connect and switch_session): running state, lifecycle
// status (created, active, idle, stopped, archived, error, or unknown for a
// session with no row), the model that answers in place of the session's own
// (null while its own does; the web UI names it in the chat header), whether the agent
// no longer has the chat's earlier messages (history_expired: the backend
// deleted the conversation; the web UI says so above the composer and offers
// no fork), the agent snapshot, and, when a turn runs, its last buffered
// events (at most 10,000: the start of a long turn is not in them)
{ type: "session_status", session_id: "abc123", is_running: true, status: "active", serving_model: null, history_expired: false, buffered_events?: [...], agents: AgentSnapshot }
// The session that this socket follows: at connect, and after a switch_session
{ type: "session_switched", session_id: "abc123" }
// The answer to a switch_session that names a session that does not exist: a
// link that outlived its session, or a session deleted in another tab. The
// web UI shows a notice in place of the chat. It names the session again at
// every connect, as it does for any session on screen, and a session_status
// for it ends the notice.
{ type: "session_not_found", session_id: "abc123" }

// A new session that the session list does not have yet (global): a session
// that another session started with session_create. The web UI reads the
// list again. parent_session_id is null for a session at the top level. The
// event for a synced Codex thread has no parent_session_id, and it is not
// global.
{ type: "session_created", session_id: "def456", parent_session_id?: "abc123" | null }

// Turn boundary (global): is_running is the orchestrator's turn only;
// has_background_tasks / background_count are live agents
{ type: "session_running", session_id: "abc123", is_running: false, pending_wakeup_at: null, pending_wakeup_created_by_actor_id: null, pending_wakeup_caused_by_actor_id: null, has_background_tasks: true, background_count: 2 }

// Agents (see "Agents" above for the shapes)
// Changed records, coalesced per session: creation, status and attention changes go out after 50 ms,
// progress updates at most once a second (every two seconds above 20 live agents); never buffered.
// Keep the view with the highest rev per agent.
{ type: "agent_update", session_id: "s-1234", agents: [AgentView], summary: AgentSummary }
// One transcript item, only to sockets that subscribed to the agent
// (channel agent:<session_id>:<agent_id>). A seq gap means items were
// dropped under load: refetch with after_seq.
{ type: "agent_event", session_id: "s-1234", agent_id: "ag_3f9a1c2b7d4e", item: AgentEventItem }
// Live-agent counts changed between turns (global, debounced 1 s)
{ type: "session_agents", session_id: "s-1234", background_count: 5, has_background_tasks: true }
// The running calls that can be moved to the background changed (the full
// list, as the snapshot's foreground; 50 ms after the change, never buffered).
// Keep the list with the newer generated_at (this event's or the snapshot's).
{ type: "agent_foreground", session_id: "s-1234", tool_use_ids: ["toolu_01…"], generated_at: "2026-02-27T02:06:01.000Z" }
// The turn queue: the full queue, the steered messages that the model has
// not read yet, plus what just left the queue (never buffered)
{ type: "queue_update", session_id: "s-1234", queue: [QueueEntryView], steering: [SteeringEntryView], removed?: [{ queue_id: "q_9c1d2e3f" | null, client_msg_id: "4b6f…" | null, reason: "started" | "cancelled" | "duplicate" | "refused" }] }
// "refused": Nerve is shutting down and did not run the message (an error event follows)
// Kept for one release for tabs from before the agent roster (ignored by
// the current UI): status is running | done | failed
{ type: "background_tasks_update", session_id: "s-1234", tasks: [{ task_id: "a1b2…", label: "build-api", tool: "Agent", status: "running" }] }

// Workflow progress tree of a Workflow tool call
{ type: "workflow_progress", session_id: "main", tool_use_id: "toolu_...", workflow: { name: "…", status: "running", summary?: "…", phases: [...], agents: [...], totalTokens: 0, totalToolCalls: 0, agentCount: 0 } }

// Session title updated (AI-generated)
{ type: "session_updated", session_id: "abc123", title: "Italy Vacation Planning" }

// Session forked
{ type: "session_forked", source_id: "main", fork_id: "fork-a1b2c3d4", title: "My Fork" }

// Session resumed
{ type: "session_resumed", session_id: "abc123" }

// Plan file updated (Write/Edit to the CLI's plans directory — ~/.claude/plans/,
// or $CLAUDE_CONFIG_DIR/plans/ — also by a sub-agent)
{ type: "plan_update", session_id: "main", content: "# Plan\n..." }

// The serving model changed (a capacity fallback and back). downgrade: true
// = another model answers in place of the session's own (to_model, what a
// later session_status carries as serving_model), false = its own again
{ type: "model_changed", session_id: "main", from_model: "…", to_model: "…", downgrade: true }

// Backend status (Codex rate limits, retryable errors)
{ type: "backend_status", session_id: "main", subtype: "codex_rate_limits" | "codex_status" | "codex_error", data: { … } }

// Workflow run created / status or spend changed (global; session_id is the
// run's own session, null before dispatch)
{ type: "workflow_run_update", session_id: "workflow:wfr-a1b2c3d4", run: { id: "wfr-a1b2c3d4", status: "running", spent_usd: 3.42, budget_usd: 12.0, ... } }

// Review loop changed (global). session_id is the chat of the loop. message:
// what the loop wrote into that chat
{ type: "review_loop_update", session_id: "…" | null, loop: { … }, message?: { role: "assistant", content: "…", channel: "review-loop", created_at: "…" } }

// A run of a cron job started or is over (global). Sent once the run log has
// the fact: at the start with the run's chat, at the end with session_id null.
// A workflow job's run sends only the end: it is over as soon as the workflow
// run is started. Source polls send none.
{ type: "cron_run", session_id: "cron:daily-digest:20260301-080000-0a1b2c3d", job_id: "daily-digest", running: true }

// Task board row changed (global; session_id is null)
{ type: "task_updated", session_id: null, event: "created" | "updated" | "moved" | "done" | "commented" | "comment_deleted", task: { … }, move?: { rule, from_status } }

// File modified by the agent or a sub-agent (Edit/Write/NotebookEdit succeeded).
// operation is "edit", "write" or "notebookedit". path is the path of the tool
// call. A shell command that writes a file sends no event.
{ type: "file_changed", session_id: "main", path: "/home/user/project/foo.py", operation: "edit", tool_use_id: "toolu_..." }

// Interactive tool waiting for user input (AskUserQuestion, ExitPlanMode,
// Nerve's ask_form and library_offer_install tools, Codex approvals;
// EnterPlanMode never waits). agent names the sub-agent that asked; null for the orchestrator (always null for
// ask_form: an MCP call does not say which agent made it). agent_id is null
// when no record is known.
// For ExitPlanMode the Claude CLI puts the plan into tool_input: plan (the
// plan file's text, read again at every call) and planFilePath.
// For ask_form (interaction_type "form", tool_name "ask_form"; the chat's
// tool block names it mcp__nerve__ask_form) tool_input is the form,
// normalized, every key present: { title: "" | "…", intro: "" | "…" (Markdown,
// at most 1500 characters, shown above the card), questions: [{ id (as the
// agent sent it), kind: "choice" | "multi" | "text" | "list" | "repos" |
// "url", label (at most 40 characters), question, help, placeholder,
// required, options: [{ label, description }] (2–8 for choice and multi, []
// otherwise), allow_other (false unless choice or multi), default: null |
// "…" | ["…"] }] } — 1 to 6 questions, unique ids and option labels. The tool
// result the agent gets is one line per question, "<label>: <answer>" (a list
// joined with ", ", "(skipped)" for none, continuation lines indented by two
// spaces), after the line "The person answered the form.", then a blank line
// and the answers as one line of JSON: {"answers": {<id>: "…" | ["…"]},
// "skipped": [<id>]}. A refusal, a stop, no answer within the hour (the
// interaction's timeout), a channel without forms and an invalid call are
// error results without JSON
{ type: "interaction", session_id: "main", interaction_id: "uuid", interaction_type: "question" | "form" | "library_install" | "plan_exit" | "command_approval" | "file_approval" | "permission_approval", tool_name: "AskUserQuestion", tool_input: { ... }, agent: { agent_id: "ag_…" | null, task_id: "a1b2…", label: "build-api" } | null }
// ... for a plan_exit interaction, once: a short summary of tool_input.plan for
// the decision card, written by agent.title_model after the interaction event
// (within about 20 s; the pause never waits for it). ok: up to six plain
// sentences of at most 25 words each. unavailable, with no bullets: no
// credential the server's own model client can use, an empty plan, an error or
// a timeout. Replayed with the interaction in a running turn's buffered_events;
// not stored.
{ type: "plan_summary", session_id: "main", interaction_id: "uuid", bullets: ["Scans org/repo-a for new pull requests every 30 minutes.", "…"], status: "ok" | "unavailable" }
// ... and settled (any client answered, or it was cancelled)
{ type: "interaction_resolved", session_id: "main", interaction_id: "uuid" }
// A session waits for input, or no longer does (global)
{ type: "session_awaiting_input", session_id: "main", awaiting: true }

// A person cancelled the pending wakeup of a session. The fields are the ones
// of session_running, and the event says nothing about the session's turn.
{ type: "wakeup_changed", session_id: "main", pending_wakeup_at: null, pending_wakeup_created_by_actor_id: null, pending_wakeup_caused_by_actor_id: null }

// Notifications (global). silent: true (else absent) during quiet hours for an item that is not urgent: show it without sound
// option_labels: the button text of each option of an approval. target_kind, target_id: what an approval acts on. metadata: what the sender gave, for example plan_id and task_id
{ type: "notification", notification_id: "…", notification_type: "notify" | "question" | "approval", session_id: "…", title: "…", body: "…", priority: "normal", options: [...] | null, option_labels?: { approve: "Approve" }, target_kind?: "library-install", target_id?: "@org/ci", metadata?: { … }, silent?: true }
// ... with redelivered and redelivery_count: a snoozed approval that comes back
// ... with silenced and the rule: a silence rule keeps the item from the other channels. Show it without a toast and without sound
{ type: "notification", …, redelivered: true, redelivery_count: 1 }
{ type: "notification", …, silenced: true, silenced_by: "sil-…", silence_reason: "…", silence_pattern: "…" }
{ type: "notification_answered", notification_id: "…", session_id: "…", answer: "…", answered_by: "…", answered_by_actor?: "…", answered_at?: "…" | null, actor_id: "…" | null, approval_status?: "answered" | "snoozed", dispatch_ok?: boolean, dispatch_error?: "…", snooze_until?: "…" }
// answered_at: the stored answer time (ISO 8601). answered_by_actor: the user of the chat channel that answered, as the channel names it.
// The answer to an approval has approval_status, dispatch_ok and dispatch_error: why its action failed, or "". A snoozed one has snooze_until and no
// answered_at. When a review loop closes its own card, the event has none of these fields.
{ type: "notification_expired", notification_id: "…", session_id: "…", notification_type: "question", title: "…" }
// One row was dismissed. actor_id: the person who dismissed it
{ type: "notification_dismissed", notification_id: "…", session_id: "…", notification_type: "question", title: "…", actor_id: "…" }
// An answer was relayed into the session as a message. client_msg_id: the
// server's id for that message. While a turn runs, the message is listed by
// it in queue_update: in steering when it went into the turn (steer_delivered
// marks where the model read it), else in queue until its own turn starts.
{ type: "answer_injected", session_id: "…", notification_id: "…", title: "…", answer: "…", answered_by: "…", answered_by_actor?: "…", content: "…", actor_id: "…" | null, client_msg_id: "4b6f…" }

// Keep-alive response
{ type: "pong" }
```

# External MCP server

Nerve can expose its full tool registry to external MCP clients (Codex,
Claude Code, Cursor, custom agents) over **Streamable HTTP**. Every tool
the in-process agent uses — `task_create`, `memory_recall`, `notify`,
`plan_propose`, `skill_get`, and so on — is reachable from outside the
process, attributed to a Nerve "satellite session" so external tool
calls show up in the UI alongside native ones.

With `memory.backend: loom` the endpoint serves no memory tools (no
`memory_recall`, `memorize` or `session_context`): memory is Loom's, and an
external client uses Loom's own MCP server if it has one. The bundles that
`external_agents` writes for Codex and Claude Code say so in place of the
`session_context()` first action.

## Enabling

Add to `config.yaml` (or override in `config.local.yaml`):

```yaml
mcp_endpoint:
  enabled: true
  path: /mcp/v1          # default
  include_hoa: false     # set true to expose the deprecated hoa_* stub tools (houseofagents was retired)
```

Restart Nerve. The endpoint is mounted at `https://<host>:<port><path>/`.

## Authentication

The endpoint reuses Nerve's existing JWT — same one the web UI uses.
Issue a token via `POST /api/auth/login` and present it on every MCP
request as either:

* `Authorization: Bearer <jwt>` header, **or**
* `?token=<jwt>` query parameter (handy for clients that don't let you
  set headers, e.g. some Codex configs).

There is no unauthenticated mode. If `auth.jwt_secret` is unset, the
gateway generates a signing secret on its first start and keeps it in
`nerve.db`; tokens from `POST /api/auth/login` (and `nerve codex token`)
are signed with it, and the endpoint checks against it. See
[Accounts and identity](accounts.md).

In external mode, the endpoint reads a token only from the `Authorization`
header. A token in `?token=` gets `401`. A person's client in external mode
sends no token: see
[Calls from a person in external mode](#calls-from-a-person-in-external-mode).

## Configuring Codex CLI

In Codex's MCP config (`~/.codex/config.toml` or your Codex instance's
equivalent):

```toml
[[mcp_servers]]
name = "nerve"
url  = "https://your-nerve-host:8900/mcp/v1/?token=<your-jwt>"
```

Codex will discover Nerve's tools at `initialize` time and surface them
in the conversation like any other MCP toolset.

The `?token=` form works in local mode only. In external mode, use
`bearer_token_env_var` (see
[Agent backends](config.md#agent-backends-claude--codex--antigravity)), which sends the token in the
`Authorization` header.

## Satellite sessions

Every MCP connection creates a row in `sessions` with
`source = "external"` and a `metadata` JSON carrying the client name
and MCP session id. The id format is
`external:<client_name>:<mcp_session_id>` (or
`external:<client_name>:<client_session_id>` if the client supplies a
stable id). The session shows up in the Nerve UI session list, and
every tool call is recorded in `session_events` as an
`external_tool_call` event for audit and diagnostics. The event records the
system actor as actor and the session's cause as cause (none for a satellite
session). The session of a person's client in external mode has a different
ID and belongs to the person: see
[Sessions and attribution](#sessions-and-attribution).

External `ask_user` calls are **fire-and-forget**: the user is notified
on Telegram / web as usual, but Nerve does **not** try to inject the
answer back into the external client's conversation (Codex owns its
own thread). If the external agent really needs blocking input, use
the client's native input mechanism instead of `ask_user`. An
external client's `ask_form` call fails at once, because only a session
in Nerve's web chat can show a form; the error says to ask in a plain
message or with `ask_user`.

## Calls from a person in external mode

In external mode (`NERVE_AUTH_MODE=external`), a gateway in front of Nerve
signs people in and names the person behind each request in the
`X-Nerve-Actor-Context` header (see [External mode](accounts.md#external-mode)).
The gateway removes the `Authorization` header of each request from outside,
so a request from outside carries no Nerve token. On the main listener, the
endpoint serves a request with the header as the person that the header names.

### Who can call

The endpoint serves a request with the header as the person when all of
these are true:

- `auth.external.gateway_jwks_file` is set. Nerve checks the header when the
  request arrives, as for each other path. See
  [Actor context verification](config.md#actor-context-verification).
- The header passes that check on this request. With
  `auth.external.verification: log`, the web API also uses a header that
  fails the check, or that Nerve cannot check because no usable key set is
  loaded. This endpoint refuses such a header with `403`, before it reads the
  person from it: the header adds or renames no actor.
- The person signed in at the gateway with a personal API token: the header
  has `source` `api` and `authentication_method` `api_token`. A browser
  session (`web`, `gateway_session`) is refused. A header that names another
  agent has its own pair: see [Calls from another agent](#calls-from-another-agent).

| Request | Response |
|---|---|
| The header passes the check, and names an API token | Served as the person, with the tools that the header names (see [The tools](#the-tools)) |
| The header passes the check, names an API token, and the method is not `POST` | `405` |
| The header passes the check, and names a browser session | `403` |
| The header fails the check, or the request has more than one header | `401` |
| The header fails the check, or no usable key set, with `verification: log` | `403` |
| The header names an API token, and its `mcp_tools` or `mcp_client` has another form | `401` |
| No usable key set of the gateway | `503` |
| A header, and no `auth.external.gateway_jwks_file` | `403` |
| No header, a token in `Authorization` | Served as the system actor, with all the tools |
| No header, a token only in `?token=` | `401` |

When the header is present, Nerve does not read a token. The gateway decides
who can reach the agent. Nerve does not check the access of the person. In
local mode, the header has no effect.

### The tools

The gateway names the tools of a person's client in the header: the member
`mcp_tools` of the payload is a JSON array of tool names, for example
`["task_list", "task_read", "agent_send"]`. Nerve keeps no list of its own
for a person. In `tools/list` and in `tools/call`, the client gets each tool
for which all of these are true:

- The header of the request names the tool in `mcp_tools`.
- Nerve has the tool: a tool of the registry, a hand-off tool (see
  [The hand-off tools](#the-hand-off-tools)), or `session_search` (see
  [Session search](#session-search)).
- The configuration does not leave the tool out. A tool that the
  configuration leaves nothing to serve stays out, and so does a HoA tool
  without `mcp_endpoint.include_hoa`.

Each request has its own list, so the gateway can name other tools in the
next request. Without `mcp_tools`, or with an empty array, the client gets
no tool. A call of a tool that is not in the list does not run: it returns
the tool error `Unknown tool` for a name that Nerve does not have, and
`Tool not available` for each other name.

`mcp_tools` must be a JSON array of at most 64 different strings, and each
string must match `[A-Za-z0-9_.-]{1,128}`. A header with an `mcp_tools` of
another form gets `401`, as a header that fails the check. The gateway sets
`mcp_tools` only on a person's request to the MCP endpoint, and Nerve reads
it only there.

Name only tools that act as the caller. For example, `nerve_api` makes a
system token, so its calls act as the agent and not as the person: do not
name it. `plan_approve` and `plan_decline` act as the caller: they record
the person as the reviewer of the plan (see
[Plans](plans.md#database)). With `implement_here=true`,
`plan_approve` names the person's satellite session as the session that
does the work.

### The hand-off tools

With `agent_send` and `agent_session`, a person gives the agent work from
their client and reads the result. Only a person's client gets them, and
only the ones that the header names in `mcp_tools`: they are not tools of
the agent's own sessions (Claude or Codex), the system prompt does not name
them, and a token client and local mode do not get them. A token client that
calls one gets `Unknown tool`.

`agent_send(message, session_id?, idempotency_key?)` sends `message` as the
person, as a message in the web chat does: the same model, budgets and rules.
It returns at once, with JSON: `session_id` and `status` (`running`).

- Without `session_id`, a new session starts. It is a session of the web chat
  that the person creates and causes. It shows in the session list, with the
  origin `external` (`origin_detail`: `client` and `tool` `agent_send`), and
  the person can continue it there.
- With `session_id`, the message continues that session, as a message in the
  web chat does. The tools accept each session that the web chat accepts:
  each session that exists, of each source (the web chat, a plan, a cron job,
  a workflow run, Slack, ...) and of each creator (the person, another
  person, the agent). An archived session opens again, as for a message in
  the web chat. A deleted session and an unknown ID get
  `No session '<id>'`. The ID of a session shows in the web panel's address
  (`/chat/<id>`), and `agent_send` and `session_search` return it. Decode the
  address part once: `/chat/cron%3Amail%3A1` is the session `cron:mail:1`. An
  ID from `session_search` or `agent_send` goes to the tools as it is.
- While a turn of the session runs, the message waits in the session's queue
  behind it (the queue shows it with the label `mcp`), as in the web chat.
- When the agent waits for the person, the message answers it:
  - An open `ask_user` question takes the message as its answer, as an
    answer in the web UI does: the answer goes to the session after the
    [note](notes.md) `question <id> answered` and the question's title as a
    quote. Unlike an answer in the web UI,
    it never goes into a turn that runs: it waits for that turn to end. The notification records the
    person and `answered_by` `mcp`. In a satellite session (source
    `external`), the client outside runs the conversation and reads the
    answer itself: Nerve stores the answer and runs no turn. The delivery
    of the answer ends at once, and `agent_send` returns the status of the
    session now: `done`, or `waiting_for_answer` when another question of
    the session is open.
  - A pause of the turn (an `ask_form` form, a question of the runtime, a
    plan, an approval) closes without an answer ("The person sent a message
    instead of an answer"), and the message runs as the next turn. An
    approval is thus declined.
- `idempotency_key` is a key of the client for the message: 1 to 128
  characters of `A-Z`, `a-z`, `0-9` and `_.:-`. The client gives each new
  message a new key, and the same key when it sends the same message again
  after an error or a lost answer. A message whose key `agent_send` took
  already does not run again; the answer is the `session_id` and the
  session's `status` now (`running`, `waiting_for_answer`, `done` or
  `failed`).
  - With `session_id`, the key of the person goes to the engine with the
    message, as the web chat's message ID (`mcp:<actor ID>:<key>`): a
    message with a key that a turn of the same person in the session took
    runs nothing while the engine keeps the key. The engine keeps the last
    64 message IDs of each session (of each sender), each for at most 10
    minutes, in the memory of the Nerve process. After a restart of Nerve,
    read the session with `agent_session` before you send again. The same
    key of another person is a different message. An answer to an
    `ask_user` question takes the key too.
  - Without `session_id`, the session that `agent_send` started for the same
    person with the same key is the session of the message (Nerve writes the
    key once, in `origin_detail` `idempotency_key`, when it creates the
    session). Its message is not sent again when a turn of it ran or runs.
    The key of another person does not match.
  - Two sends of one person with one key run one after the other.

`agent_session(session_id, wait_seconds = 0)` waits at most `wait_seconds`
(0 to 45) for the turn to end or to wait for the person, and returns JSON.
The limit stays below the time that a relay on the way waits for an answer to
start. Call it again while the status is `running`.

| Field | Value |
|---|---|
| `status` | `running` (a turn runs or waits in the queue, the turn of a message or an answer that `agent_send` gave has not started yet, or the end of the latest turn is not stored yet), `waiting_for_answer` (an open question), `done` or `failed` |
| `answer` | The agent's last answer in the session, at most 20,000 characters: its last message with text. A tool call that the Codex thread import stored is not an answer (its text is the name or the output of the tool) |
| `answer_truncated` | `true` when the answer is cut |
| `question` | For `waiting_for_answer`: `tool` (`ask_user`, `ask_form`, ...), `kind`, `text` (at most 4,000 characters; for a pause, the tool input as JSON), `truncated`, and `options` for `ask_user` |
| `error` | For `failed`: how the latest turn of the session ended (`turn failed: ...`, `turn interrupted: ...`), or the error of the session's runtime |

The same sessions as for `agent_send` are accepted. Nerve records how each
turn of each session ended, in the session event `turn` (see
[Session changes](accounts.md#session-changes)), and `agent_session` reads
the record of the latest turn of the session. So `agent_session` gives the
same status after a restart, and can be called again at any time. Nerve
reads and compares these records in the order in which it wrote them, never
by their time. The latest
turn is the one whose first record is the newest, from `agent_send`, the web
chat or another sender, or the agent's own continuation after background
work: a later message in the web chat takes the place of a message of
`agent_send`, and a continuation that fails or is stopped makes the status
`failed`. A message that ends in the queue (the person cancels
it, or a stop of Nerve ends it) is later than the turn in front of it, also
when that turn ends after it with an answer; the status is then `failed`
(`turn interrupted: ...`). When the process ended during the turn, Nerve
records the turn as interrupted when it starts again, and the status is
`failed` with the error `turn interrupted: the agent restarted during the
turn`.

Before `agent_send` gives a message or an answer to a session, it records the
session event `agent_send_delivery`. Until the run of a message starts after
it (a turn that stores a user message, or a message that ends before its
turn, for example in the queue), the turn of the message has not started: an
answer to an `ask_user` question, for example, starts its turn a moment after
`agent_send` returns. A turn that stores no message (the agent's own
continuation after background work, a wakeup) does not count. While the
process that recorded the delivery runs, the status is then `running`, and
`agent_session` waits for that turn as for a turn that runs. A delivery whose
message starts no run (the answer is refused, the session is closed, the run
ends before the engine records it) ends at once: Nerve records it as a run
that ended before it started, and the status is `failed` with the reason.
An answer in a satellite session also ends at once, and the status is the
status of the session now (`done`, or `waiting_for_answer` for another open
question).
While the question of a refused answer stays open, the status is
`waiting_for_answer` first. After a restart,
a delivery with no such run after it started no turn: the status is
`failed` with the error `turn interrupted: the message started no turn: the
agent restarted, or it could not start the turn`.

### Session search

With `session_search`, a person finds a session to continue with
`agent_send` or to read with `agent_session`. As the hand-off tools, only a
person's client gets it, and only when the header names it in `mcp_tools`. A
token client that calls it gets `Unknown tool`.

`session_search(query?, include_archived = false, limit = 20)` returns the
sessions that the web panel lists, the most recently updated first
(`updated_at`): the sessions of each person and of each source (the web chat,
channels, plans, workflow runs, and the system sessions of cron jobs and
hooks), also the satellite sessions of MCP clients. An archived session is in
the result only with `include_archived: true`. Then the result also has the
archived cron and hook sessions, which the archived list of the web panel
leaves out: they open by their ID, in the web panel and with `agent_send` and
`agent_session`.

- `query` (1 to 200 characters without the spaces at the start and at the
  end; Nerve refuses a query of only spaces, and a query with the character
  U+0000): a session matches when its title contains the query, or the text
  of one of its messages from a person (`user`) or from the agent
  (`assistant`) does. `A`-`Z` and `a`-`z` are equal, other letters are not
  (as SQLite `LIKE`), and `%`, `_` and `\` are plain characters. Without
  `query`, each session matches.
- `limit` (1 to 50): the most sessions in the result.

The result is JSON: `sessions` (a list), and `truncated` (`true` when more
sessions match than `limit`). Each entry of `sessions` has these fields:

| Field | Value |
|---|---|
| `session_id` | The ID, for `agent_send` and `agent_session` |
| `title` | The title of the session |
| `source` | The source of the session (`web`, `cron`, `slack`, ...) |
| `trigger` | Where the session comes from: the `trigger` of the session API (see [Sessions](api.md#sessions)) |
| `created_by` | The name of the person or actor that created the session (the display name, else the login name), or `null` |
| `updated_at` | When the session changed last |
| `message_count` | The number of messages |
| `archived` | `true` for an archived session |
| `running` | `true` when a turn runs or waits in the queue |
| `waiting_for_answer` | `true` when a question is open, as for the status `waiting_for_answer` of `agent_session` |
| `match` | With `query` only: `title` when the title matches, else `message` |
| `excerpt` | For `match` `message` only: at most 200 characters of the newest matching message, around its first match |

The search uses no index of the message text: a query that matches nothing
reads the text of each message once.

### Sessions and attribution

Each tool call runs as the person. The changes of the call (a task that it
creates, a comment, a status change) and its `external_tool_call` event
record the person as actor and as cause.

A person's request has no MCP session. The endpoint serves each `POST` of a
person on its own (a stateless MCP server): it checks the header of each
request, the answer to `initialize` has no `Mcp-Session-Id`, and Nerve does
not read an `Mcp-Session-Id` that the request sends. A `GET` (a stream from
the server) and a `DELETE` (the end of an MCP session) get `405`, with
`Allow: POST`. A request does not need an `initialize` before it.

Each person has one open satellite session for each client name, with the
ID `external:<client_name>:<actor ID>:<generation>`. The client name is the
member `mcp_client` of the header's payload, for example `claude-code`: the
gateway sets it, from the name that the client gives itself, on the requests
that have `mcp_tools`. Without `mcp_client`, the client name is `external`.
The name is for display only and grants nothing. `mcp_client` must be a
string that matches `[A-Za-z0-9_.-]{1,64}`; a header with an `mcp_client` of
another form gets `401`. The person creates the session at the first tool
call and is its cause. Each request of the person uses the same session, also
when the client starts again: Nerve finds the session again for each request,
from the person and the client name, in the database (it keeps no session in
memory). Two processes of one client of a person use the same session. The
session shows in the session list, with the client name and the person's name
in its title. A session that `agent_send` starts has the client name in its
origin (`origin_detail.client`).

The generation of the first session is 1. A call uses the open session (not
archived, not deleted) with the highest generation, also an older one that
the person restores. When the person archived or deleted each session of the
client, the next call starts a new session, with a generation above every
earlier one, deleted ones too. A call never writes into an archived or
deleted session, does not bring one back, and does not start a second open
session.

### Calls from another agent

The gateway can also admit another agent on the MCP endpoint, over what it
calls an agent link. The header then names that agent instead of a person:

| Member | Value |
|---|---|
| `actor_kind` | `agent` |
| `source`, `authentication_method` | `agent_link`, `agent_token` |
| `principal_id` | The ID of the calling agent |
| `profile.display_name` | The name of the calling agent (no email) |
| `mcp_tools` | The tools that the calling agent may use |
| `mcp_client` | A short name of the calling agent, for its satellite session |

The other members, and the check of the header, are as for a person. Nerve
stores the caller as an actor of kind `agent`, with no account. It is served
as a person's client is, with these rules:

1. The check of the header accepts `actor_kind` `human` and `agent`, and
   nothing else. An `agent` header passes only with `source` `agent_link`
   and `authentication_method` `agent_token`, and a `human` header never
   with that pair.
2. Only the MCP endpoint serves another agent. Every other route answers a
   header that names an agent with `403`, and a WebSocket upgrade with such
   a header is refused. Nerve writes no actor row for it. A hosted channel
   event that names the ID of another agent has no actor.
3. On the MCP endpoint, the credential must fit the kind: a person's pair
   (`api`, `api_token`) with the kind `agent`, or the agent pair with the
   kind `human`, gets `403`, before Nerve writes the actor. The agent gets
   the tools of `mcp_tools` that Nerve has and that the configuration does
   not turn off, and no tool without the member. Its calls run as the agent, in one satellite session
   for each calling agent and client name, with the title
   `<display_name> (agent)`.
4. `agent_send` and `agent_session` work for another agent when the header
   names them. Its `session_id` must name a session that this agent created
   (one that its `agent_send` started, or its satellite session): any other
   ID gets `No session '<id>'`, as an ID that does not exist. A session that
   its `agent_send` starts has the agent as its creator and cause. A message
   that runs as a turn starts with the [note](notes.md)
   `written by agent <display_name>`, then the message, so that the model can
   tell another agent from its own people. Another agent never answers or closes what a
   session waits on for the agent's people (an open `ask_user` question, a
   form, a plan, an approval): its message goes in as an ordinary message,
   behind a turn that waits as behind any running turn, the question stays
   open, and the result has a `note` that says so.
5. `session_search` refuses another agent, also when the header names it.

Beyond these rules, the tools that the header names in `mcp_tools` are the
only limit on what a calling agent can call, and it calls them as itself. So
whoever signs the assertions for agents names only tools that are meant for
an agent: tools that decide for the agent's people (`plan_approve`,
`plan_decline`, `plan_revise`, `review_loop_kill`) and `nerve_api`, which
calls the API as the system actor, do not belong among them.

A task and a session that another agent created show
`From <display_name> (agent)` in the web panel.

### Other callers

Callers that do not send the header keep their behavior:

- Codex sessions and their Ultracode workers send the session's token in
  the `Authorization` header and act as the system actor in their session.
  When the main listener serves plain HTTP on `127.0.0.1`, they call the
  main listener (see
  [Agent backends](config.md#agent-backends-claude--codex--antigravity)). Else they call
  the loopback listener of the Codex backend, which refuses each request
  with the header with `403`.
- A process on the machine with a token in the `Authorization` header (a
  Codex started with `nerve codex token`, the agent configs that
  `external_agents` writes) acts as the system actor, with all the tools.

## Out of scope (for now)

* **SSE resumability**: the endpoint runs with no `EventStore`, so a
  stream that a network failure cuts is not resumed. `agent_session` waits
  at most 45 seconds, and a client can call it again after a failure:
  Nerve stores how each turn ended (see
  [The hand-off tools](#the-hand-off-tools)). A client that sends an
  `agent_send` again after a lost answer gives it the same
  `idempotency_key`, so that the message runs once (with `session_id`,
  within the same Nerve process).
* **Per-client scopes / token revocation** — single JWT, full access.
  Only a person's client in external mode gets a limited list of tools: the
  tools that the gateway names (see [The tools](#the-tools)). A future
  revision can add per-token scopes if multi-tenant or fine-grained access
  becomes a real need.
* **AGENTS.md sync** — keeping `~/.codex/AGENTS.md` etc. in lockstep
  with Nerve's memory files. Tracked separately.

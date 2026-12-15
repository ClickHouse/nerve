# Observability — Langfuse

Nerve has an optional Langfuse integration for tracing the agent loop.
When configured, every Claude Agent SDK turn and tool call, and every
direct Anthropic SDK call, becomes a span in your Langfuse project. Agent
turns are tagged with `session_id`, `source` (`web` / `cron` /
`telegram` / `hook`), `model`, and `channel`.

When the keys aren't set, the integration is a complete no-op — Nerve
runs identically with zero observability overhead.

By default every session is traced. With `sessions: opt_in` nothing is
sent until you turn tracing on for a session, and you can turn it on and
off while the session works: see [Tracing chosen sessions](#tracing-chosen-sessions-sessions-opt_in).

## What gets captured

| Surface                                  | Source                                       | Tags                                              |
|------------------------------------------|----------------------------------------------|---------------------------------------------------|
| Agent turns + tool calls (Claude backend) | `claude_agent_sdk` via LangSmith integration | `source:*`, `model:*`, `channel:*` (when present) |
| memU chat / summarize on Bedrock or with `memory.chat_api: messages` | `anthropic` SDK via `AnthropicInstrumentor`  | `component:memu`, `purpose:summarize`             |
| Other direct Anthropic calls (session titles, prompt rewrite, source condensing, image analysis, memU date resolution) | `anthropic` SDK via `AnthropicInstrumentor` | none (no session id) |

Not captured:

- **Codex turns.** Langfuse tracing covers the Claude backend only.
- **memU with `memory.chat_api: chat_completions` (the default) on
  providers other than Bedrock.** memU's own client uses the OpenAI SDK,
  which Nerve does not instrument, so memU extraction and recall calls do
  not appear.

Trace-level attributes (`session_id`, `metadata.parent_session_id`,
`metadata.fork_from`) are propagated to every span emitted inside a turn
through the in-process OpenTelemetry context.

## Setup

### 1. Get a Langfuse project

Two options:

- **Langfuse Cloud** — sign up at <https://cloud.langfuse.com> and create
  a project. Region picks: `https://cloud.langfuse.com` (EU, default),
  `https://us.cloud.langfuse.com` (US),
  `https://jp.cloud.langfuse.com` (JP).
- **Self-hosted** — follow the upstream deployment guide at
  <https://langfuse.com/self-hosting/deployment/docker-compose>, then
  point Nerve at the resulting host URL. The server must be Langfuse
  v4.59.0 or later (see [Server version](#server-version)).

### 2. Get API keys

In the Langfuse UI: *Project Settings → API Keys → Create new API keys*.
Copy the public (`pk-lf-...`) and secret (`sk-lf-...`) keys.

### 3. Configure Nerve

Add to `config.local.yaml` (gitignored):

```yaml
langfuse:
  public_key: pk-lf-...
  secret_key: sk-lf-...
  host: https://cloud.langfuse.com
```

Restart Nerve. On startup Nerve checks the keys with
`GET <host>/api/public/projects` and logs one of:

- `Langfuse: enabled (host=..., project=...)` — keys valid, tracing active.
- `Langfuse: disabled (no public_key/secret_key in config)` — keys absent.
- `Langfuse: ... rejected the key pair (HTTP 401)` — keys present but
  rejected. Tracing is off until you fix the keys and restart.
- `Langfuse: could not verify the keys against ...` — the host did not
  answer. Tracing stays on, and spans are sent when the host answers.

Visit the diagnostics page (`/diagnostics`) to confirm the live status.

The keys go only to the Langfuse client inside the Nerve process. Nerve
does not export them to the environment, so the Claude CLI, the agent's
shell tools and Codex do not inherit them. An agent that can read
`config.local.yaml` can still read them there.

## Configuration reference

| Field             | Default                          | Notes                                                           |
|-------------------|----------------------------------|-----------------------------------------------------------------|
| `public_key`      | `""`                             | `pk-lf-...` — required to activate.                             |
| `secret_key`      | `""`                             | `sk-lf-...` — required to activate.                             |
| `host`            | `https://cloud.langfuse.com`     | Region endpoint or self-hosted URL.                             |
| `redact_patterns` | (built-in secret regexes)        | List of regexes — matched substrings are replaced with `[REDACTED]`. |
| `sessions`        | `all`                            | `all`: every session is traced. `opt_in`: only the sessions whose tracing switch is on. Any other value counts as `opt_in`. See [Tracing chosen sessions](#tracing-chosen-sessions-sessions-opt_in). |

All five fields are read once at startup; change them and restart.

The default `redact_patterns` strip common secret formats: Anthropic API
keys, Langfuse keys, and bcrypt hashes. Add more for any project-specific
secret formats you don't want to leave the host. An explicit empty list
(`redact_patterns: []`) turns redaction off.

Nerve applies the patterns to text in the attributes of every exported
span: prompts, completions, tool inputs and outputs, tags and metadata.
This includes UTF-8 bytes and nested mappings and sequences. The
patterns match each value as text. If the text is JSON, Nerve also decodes
it and matches each string, key, number and boolean in it, so a secret
that the JSON text shows with an escaped character is redacted too. A
pattern that matches JSON syntax, for example a quote, can leave text
that is not valid JSON in the attribute. If such a match makes the JSON
text invalid and the decoded value also has a match, the whole value
becomes `[REDACTED]` (a metadata value becomes the JSON string
`"[REDACTED]"`). The default patterns do not match JSON syntax, so
prompts and completions stay valid JSON with them. Bytes that are not
valid UTF-8 are replaced with `[REDACTED]`.

The metadata attributes (`langfuse.trace.metadata.*` and
`langfuse.observation.metadata.*`) hold JSON text, and they stay valid
JSON after redaction:

- For a string value, the SDK adds quotes. Nerve decodes the string and
  redacts it with the rules above, so the patterns do not match the
  quotes that the SDK adds.
- For an object, array, number or boolean, the patterns match the
  attribute text with the rules above, as for other attributes. If the
  result is not valid JSON, Nerve sends it as a JSON string. If a
  pattern matches that JSON string form, the value becomes
  `"[REDACTED]"`.
- A pattern match on a number or boolean in the text makes the JSON
  text invalid, so the whole value becomes `"[REDACTED]"`.
- A metadata value that is not JSON text is redacted as plain text.

Masking runs before the Langfuse SDK extracts media for upload. A matching
data URI is redacted before it can enter the upload queue. This uses the
exporter layout of Langfuse Python SDK 5 and OpenTelemetry 1.45; if
masking cannot be installed, tracing stays off. If masking raises, the
batch is dropped before media processing or export. Span names and span
events (for example exception messages) are not redacted. Patterns do not
inspect the contents of encoded images or other media.

## Langfuse SDK 5: server version, compression and metadata

Nerve uses the Langfuse Python SDK 5.

### Server version

Langfuse Cloud works. A self-hosted Langfuse server must be v4.59.0 or
later. SDK 5 does not support Langfuse v3 or a v4 server older than
v4.59.0. Upgrade the server before you upgrade Nerve.

### Compression

The SDK sends each span batch gzip-compressed. If a proxy between Nerve
and `host` rejects compressed requests, set `LANGFUSE_OTEL_COMPRESSION=none`
in the environment of the Nerve process (for example `Environment=` in a
systemd unit, or `docker run -e`) and restart Nerve. The SDK also reads
`OTEL_EXPORTER_OTLP_TRACES_COMPRESSION` and `OTEL_EXPORTER_OTLP_COMPRESSION`
when `LANGFUSE_OTEL_COMPRESSION` is not set.

### Metadata values

The SDK sends each metadata value as JSON text, strings included. For
example, `metadata.parent_session_id` goes out as `"<id>"`, with the
quotes. Langfuse decodes these values for spans from SDK 5. A saved
metadata filter that you wrote for data from SDK 4 may not match new data.

## Privacy note

When enabled, **prompt content, tool inputs, and model outputs leave the
host** to whichever Langfuse instance you point at. The `host` field is
the boundary — make sure it points where you want the data to go. For
strict data residency, self-host Langfuse on infrastructure you control.

`redact_patterns` is a defensive layer — useful even with trusted
endpoints in case a secret leaks into a prompt accidentally. It only
removes text that matches a pattern; everything else is sent as is.

## Tracing chosen sessions (`sessions: opt_in`)

```yaml
langfuse:
  public_key: pk-lf-...
  secret_key: sk-lf-...
  sessions: opt_in
```

With `sessions: opt_in`, Nerve sends nothing to Langfuse until you turn
tracing on for a session. Every session starts with it off: new chats,
cron runs, forks, plan implementations and workflow runs. Spans that
belong to no session are never sent, for example those of session titles
and memU calls.

Turn tracing on or off for a session:

- with the **Langfuse** switch in the chat header (shown with
  `sessions: opt_in` only), or
- with `PATCH /api/sessions/{id}` and `{"langfuse_trace": true}` or
  `{"langfuse_trace": false}`. A Codex chat has no switch: the request
  gets 400.

The switch is saved with the session (session metadata
`langfuse_trace`) and survives restarts. Every open web client sees a
change at once.

**On applies from the next turn, off at once.**

- A turn that starts with the switch off builds no spans at all: its
  client reads the SDK's message stream without the LangSmith
  instrumentation. So an untraced session costs nothing, and turning the
  switch on during a turn starts tracing with the session's next turn.
- Turning it off takes effect at once, span by span: a span is sent only
  when the switch is on at the moment the span ends. A tool call's span
  ends when the tool finishes. A turn's model calls and its root span (the
  prompt and the final answer) end together when the turn ends: LangSmith
  finishes them then. So turning tracing off during a traced turn drops
  the tool calls that finish from then on, every model call of the turn,
  and its root. Tool calls that finished before it was turned off have
  been sent.

Why a turn that starts untraced builds nothing, rather than building its
spans and dropping them: LangSmith keeps every model call's span, with
the conversation it read, until the turn ends, so a long turn holds
hundreds of MB of span data (measured: a turn of 834 messages and 294
tool calls peaked at 736 MB of process memory, against 80 MB without
Langfuse).

How it works: the Langfuse client's span filter (`should_export_span`)
decides for each span when it ends, before redaction, media upload and
export, so a dropped span never reaches any of them. A span belongs to
the session in its `session.id` attribute. LangSmith starts the child
spans of a turn (model calls, tools, sub-agents) on its background thread,
outside the context that carries the session id, so Nerve copies the id
from the parent span to each child span when it starts. In `all` mode
nothing of this runs, and spans are as before.

`/api/observability/status` shows what the filter did since start:

| Field             | Meaning                                                    |
|-------------------|------------------------------------------------------------|
| `mode`            | `all` or `opt_in`                                          |
| `traced_sessions` | sessions whose switch is on                                |
| `spans_sent`      | spans the filter passed on for export                      |
| `spans_dropped`   | spans the filter dropped: of a turn whose switch was turned off, or with no session |

To check that nothing is sent, run a turn in a session with the switch
off: `spans_sent` does not grow, and Langfuse has no trace of the session.

## Disabling

Remove or empty the `public_key` / `secret_key` fields and restart. No
feature gates — the lack of keys is the off switch. To keep the keys and
send only what you choose, use `sessions: opt_in` (see above).

## Session links

When the startup key check succeeds, the chat header shows a **Langfuse**
link to `<host>/project/<projectId>/sessions/<sessionId>`. With
`sessions: opt_in` the link shows while the session's switch is on. Nerve gets the
project id from the key check. If the host did not answer at startup,
there is no link until the next successful check, which happens at the
next restart.

## Cost cross-check

Langfuse computes its own cost based on token counts and a price model
maintained by Langfuse. Nerve's `db/usage.py` computes cost in-process
via a hardcoded `MODEL_PRICING` dict and the SDK's
`ResultMessage.total_cost_usd`. Expect minor mismatches between the two —
they're independent calculations. Treat Langfuse as a second source of
truth for catching local cost-tracking bugs.

### Prompt-cache pricing (usage rewriter)

The LangSmith `claude-agent-sdk` integration reports usage in
LangSmith's canonical format: `input_tokens` *includes* prompt-cache
reads and writes, with the breakdown only in `input_token_details`.
Langfuse's OTEL ingestion doesn't read that detail field, so without
correction it prices every cached token at the full uncached input rate
— a ~5-10x cost overcount on agent sessions, which are typically >95%
cache reads billed at 10% of the input price.

Nerve fixes this at export time: `init_langfuse` wraps the Langfuse
OTLP exporter with `nerve/observability/usage_rewrite.py`, which
rewrites each agent span's `gen_ai.usage.*` attributes from the
accurate `langsmith.metadata.usage_metadata` payload into the same
shape `opentelemetry-instrumentation-anthropic` emits (uncached input +
explicit cache-read / cache-creation counts). Langfuse then applies its
managed per-model cache prices.

The diagnostics status block reports this as `usage_rewriter: true`.
If it's `false` while `enabled` is `true`, the SDK layout probably
changed underneath the installer — agent costs in Langfuse will be
inflated until it's fixed. Known approximation: 1-hour cache writes are
priced at the 5-minute rate (Langfuse's OTEL mapping has no separate 1h
key).

## Troubleshooting

- **Spans aren't appearing.** Check `/api/observability/status`:
  - `enabled: false` with keys set: the host rejected the keys, or the
    `langfuse` package failed to import. The startup log says which; for
    an import error, run `uv sync` to refresh.
  - `enabled: true` with `auth_ok: false`: the host did not answer the
    startup check. Spans are sent when it answers; check the network path
    to `host`.
  - `enabled: true` with `auth_ok: true` on a self-hosted server: check
    that the server is v4.59.0 or later, and that no proxy rejects
    gzip-compressed requests (see [Compression](#compression)).
  - `mode: opt_in`: only sessions whose switch is on are traced. Turn it
    on in the chat header; `traced_sessions` counts them.
- **No Langfuse link in the chat header.** The link needs `project_id`
  from a successful startup check. Restart Nerve once the host answers.
- **The host runs out of memory under heavy load.** The Langfuse SDK
  buffers spans and ships them async. If memory is tight you can drop
  the Anthropic instrumentation by editing `init_langfuse`, or deploy
  Langfuse self-hosted on a separate machine.

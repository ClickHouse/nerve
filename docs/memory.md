# Memory System

## Overview

Nerve uses a dual-layer memory system:
1. **File-based** — Markdown files as the curated source of truth (identity, preferences, notes)
2. **memU** — Semantic index over conversations and files (SQLite-persisted)

The .md files are what you browse to see the agent's organized memory. memU is what the agent searches when it needs to find something from the past.

`memory.backend: loom` replaces the second layer with a Loom memory service, reached through the MCP gateway; see [Loom backend](#loom-backend). The file layer stays as it is.

## File Memory

### Workspace Structure

```
workspace/
├── SOUL.md          # Agent personality and values
├── IDENTITY.md      # Agent identity and capabilities
├── USER.md          # User profile and preferences
├── AGENTS.md        # Agent behavior guidelines
├── TOOLS.md         # Tool usage notes
├── MEMORY.md        # HOT memory — L1 cache (loaded into system prompt every session)
└── memory/contexts/<slug>.md  # warm workstream files, read on demand (not injected)
```

### MEMORY.md

HOT memory — the agent's L1 cache. Loaded into the system prompt of every session, so size directly impacts token cost. Contains only frequently accessed, currently relevant context: active projects, upcoming deadlines, operational lessons. Each entry carries a lifecycle tag (`[added YYYY-MM-DD]`, `[updated YYYY-MM-DD]`, `[stable]`, `[dormant YYYY-MM-DD]`) or a provenance tag such as `[operator directive YYYY-MM-DD]` for human rulings. Stale entries (>2 weeks, not accessed) get moved to memU via `memorize` and removed.

The file has a budget, `memory.hot_budget_bytes` (16 KB by default). Nerve loads the whole file into every session, also when it is larger, and then adds one line after it that gives the file's size and the budget. `nerve doctor` warns about it, and the built-in `memory-maintenance` job trims the file by the rules in its header: stubs of at most five lines, long bodies moved word for word to `memory/contexts/<slug>.md`, finished entries saved to long-term memory and removed, human directives and operational lessons kept.

Day-to-day conventions for the tiers — keeping the hot file lean with annotation stubs, warm `memory/contexts/<slug>.md` workstream files read on demand, recall before work and memorize as you go — are in [Personal Best Practices](personal-best-practices.md) and [Worker Best Practices](worker-best-practices.md).

## memU Integration

memU provides semantic search over conversations and workspace files. It runs embedded as a Python library with SQLite persistence at `~/.nerve/memu.sqlite`.

### How it works

1. **Conversation indexing** — When a session closes (daily rotation, shutdown, crash recovery), all context messages are indexed into memU
2. **Explicit memorize** — The agent can use the `memorize` tool to save specific facts on demand
3. **Recall** — The agent uses `memory_recall` for semantic search, `conversation_history` for event-date queries, and `memory_records_by_date` for creation/update-date queries
4. **Pre-recall** — When a session starts, relevant memories are recalled (frozen in session metadata and reused on every client rebuild) and delivered in the block of a `context` [note](notes.md) at the top of the session's first message — kept out of the system prompt so its bytes stay identical across sessions and prompt-cacheable (`agent.static_system_prompt`)

### Session Lifecycle

- **Main session** rotates daily at midnight UTC: messages are indexed into memU, the session is archived (renamed to `main-YYYYMMDD-HHMMSS`), and a fresh `main` session is created
- **Other sessions** are indexed when their SDK client is discarded (error or shutdown)
- **Crash recovery** — On startup, sessions with a `connected_at` marker in metadata (meaning they had an active client that wasn't cleanly closed) are detected, indexed into memU, and archived

### Categories

Memory items are organized into categories defined in `<workspace>/config/settings.yaml`
(the shareable layer — `config.yaml` can still override them per machine).
Categories are seeded on startup — only missing ones are created, so adding new entries is safe.

```yaml
memory:
  categories:
    - name: work
      description: "Work projects, PRs, on-call, reviews"
    - name: personal
      description: "Personal tasks, errands, finances"
```

### Knowledge Quality Filtering

Knowledge extraction is filtered at three levels to prevent generic programming/CS facts from polluting memory:

1. **Custom extraction prompt** — The knowledge memory type uses custom rules (same mechanism as event date resolution) that instruct the LLM to only extract project-specific, environment-specific, or non-obvious knowledge. General CS/DevOps facts that any experienced engineer would know are explicitly forbidden.

2. **Post-extraction relevance filter** (opt-in, `memory.knowledge_filter: true`) — After memorize completes, newly created knowledge items are batch-evaluated by a fast model (Haiku). Items identified as generic knowledge are auto-deleted. Disabled by default because it adds an extra API call per memorize and can be overly aggressive.

3. **Semantic deduplication** — See below.

### Deduplication

memU deduplicates at two levels:

1. **Content hash** — When a new memory's normalized text matches an existing one exactly, it increments `reinforcement_count` on the original instead of creating a duplicate.

2. **Semantic similarity** — When no exact hash match exists, cosine similarity is checked against all items of the same memory type. If the top match exceeds the threshold (`memory.semantic_dedup_threshold`: 0.85 by default, 0.96 with `embedder: local` unless set) and both texts carry the same numbers, IDs and dates, the existing item is reinforced instead of creating a near-duplicate. This prevents items saying the same thing with different wording from proliferating, without merging "3 failures" into "4 failures" or one PR into its sibling cherry-pick. The local threshold is higher because bge-small rates related facts closer than OpenAI's model does: on 5.8K real memories the median item's nearest neighbour is at 0.854, so 0.85 would merge half of all new facts.

Reinforced items rank higher in search results via salience-aware ranking: `similarity × log(reinforcement + 1) × recency_decay`.

### Configuration

memU uses two or three LLM profiles depending on configuration:
- **Chat** — Anthropic API for recall routing (claude-sonnet-5-6)
- **Fast** — Anthropic API for fact extraction and categorization (claude-haiku-5-5)

The Chat and Fast profiles use the endpoint's OpenAI-compatible chat completions API by default, or the Anthropic Messages API with `memory.chat_api: messages` (always on Bedrock).
- **Embedding** *(optional)* — where vectors come from, set by `memory.embedder`: a local fastembed model (`local`, see [Local embeddings](#local-embeddings)) or an OpenAI-compatible embeddings endpoint (`openai`): OpenAI text-embedding-3-small by default, or another endpoint such as an LLM gateway with `memory.embed_base_url` (default `https://api.openai.com/v1`). `openai` needs an embeddings key, `memory.embed_api_key` or `openai_api_key`. Unset, it is `openai` when an embeddings key is set and none otherwise. Nerve's hybrid recall and the background embedding of stored rows run when `memory.embedder` is set, or with `extraction: none` on whichever embedder is in effect; otherwise, unset, recall works as before.

With an embedder, recall is a [hybrid search](#hybrid-recall) with no model call. Without one, memU uses **LLM-based recall** — the Fast profile ranks every item of the top categories in one prompt, requiring no embeddings. That costs Anthropic tokens on every recall and fails once those categories outgrow the model's context; a failure is reported as one, not as an empty memory.

Unless `memory.embedder` is set, memories are embedded when they are stored, and nothing embeds them later: memories stored without an embeddings key have no vector, so vector search does not find them after embeddings are turned on, and vectors from another embedding model with a different dimension are skipped too. With `memory.embedder` set, a background pass embeds them at startup (see [Local embeddings](#local-embeddings)). Keep the same `memory.embed_model` when you move to another endpoint.

### Local embeddings

`memory.embedder: local` runs the embedding model inside Nerve with [fastembed](https://github.com/qdrant/fastembed) (ONNX Runtime on the CPU): no API key, and no memory text leaves the machine. fastembed is an optional extra, since ONNX Runtime has no wheel for Intel macOS or macOS before 14: install it with `uv sync --extra local-embeddings`. Without it, config validation refuses `embedder: local`. The Docker image installs no extras, so in a container `embedder: local` is refused until fastembed is installed into it (for example `uv sync --extra local-embeddings` in a derived image). `memory.local_model` picks the model, with the same aliases as Loom's local embedder: `bge-small` (`BAAI/bge-small-en-v1.5`, 384-d, the default), `bge-base` (`BAAI/bge-base-en-v1.5`, 768-d) or `minilm` (`sentence-transformers/all-MiniLM-L6-v2`, 384-d). The first start downloads the model into `~/.nerve/models/fastembed` (65 MB for bge-small); later starts read it from there.

- **Rows without a vector** — everything stored before an embedder was set — get one in a background pass at startup. Measured on 14 Apple cores: 5.8K memories in under 20 s. The pass writes `embedding_json` only, so `memory_records_by_date(updated=true)` does not report the rows as changed. The `embedder` section of `GET /api/memory/memu/health` shows its progress, and `database.items_with_embeddings` how many rows have a vector.
- **Memory:** bge-small adds ~170 MB for the loaded model plus ~30 MB of ONNX working memory (texts are embedded in batches of 4, shortest first, on half the CPUs, at most 8 threads).
- **Switching models** changes the vector space. The pass records the model in memU's database (`nerve_memu_meta`) and re-embeds every row when it changes; with `local`, a row of another width is re-embedded as well.

### Hybrid recall

With an embedder, `memory_recall` (and the startup recall) skips memU's retrieve workflow and searches the stored rows directly; recall takes a few milliseconds.

1. **Vector leg** — the question's vector against every item's (the persistent `_VectorIndex`).
2. **Keyword leg** — the question's words against an FTS5 table of item summaries (`memu_items_fts`, kept in step with the items table by triggers), ranked by BM25. Common words and generic verbs are left out, and each word is quoted, so IDs like `#4100` or `0c1d2e3f` match as written.
3. **Fusion** — reciprocal rank fusion of the legs, then two mild tie-breakers from memU's salience: reinforced facts gain up to ~25 %, recent ones up to ~33 % over years-old ones.

memU writes facts about "the user", while a question names them ("what makes Alice angry"); searched as written, the name pulls up rows that merely state it. Recall learns the user's name from rows that state it twice ("The user's name is …"), searches such a question a second time with the name written as "the user", and leaves the name out of the keyword leg. Category breadcrumbs are ranked by the categories' vectors.

### Memory without a model

`memory.extraction: none` (with an embedder, so recall works without a model either) turns memory into storage and search only: nothing in memory calls a language model, so with `embedder: local` no memory text leaves the machine. The agent still runs on its own model; what it writes with `memorize` is the distilled fact.

- **`memorize`** stores the fact as written: one item of the given type, embedded, linked to the category whose vector is closest. A near-identical fact of the same type is reinforced instead (the semantic dedup above). An event's date comes from the tool's optional `date` (`YYYY-MM-DD`), else from its own words ("On November 3, 2026", "Nov 3", ISO dates, "today", "yesterday"), else today; other types stay timeless.
- **Conversations** — at session close, rotation and in the sweep — are stored as the transcript itself, in `conversation` chunks of about 1,500 characters (about a screen), each dated by its first message in the configured timezone. The conversation's resource keeps its first user message as its caption.
- **Workspace files** are stored as `document` chunks.
- **Recall** labels a chunk with where it is from (`(2026-11-03 14:19, session 3f9a1c07) …`, or the file name) and gives chunks at most 30 % of an answer, more only when the facts run out.
- **`conversation_history`** lists the facts dated in the range plus one line per session that day (start time, session id, first message); the chunks themselves are left out. `memory_records_by_date` and the web UI's Facts and Timeline tabs list facts only.
- **`memory_update`, `memory_delete`** write directly, without memU's model-written category summaries; summaries stay as they are, and `category_update` still edits them.
- **No fallback to a model:** memU's chat profiles get a client that refuses every call, and the event-date resolver and the knowledge filter are off.

`memory.skip_sessions` (session-id globs, any extraction mode) keeps sessions out of memory altogether — for example `cron:nightly-report*` for a cron job whose runs are routine. A skipped conversation counts as handled, so the sweep does not offer it again.

Config in `<workspace>/config/settings.yaml`:
```yaml
memory:
  recall_model: claude-sonnet-5-6         # recall routing
  memorize_model: claude-sonnet-5-6       # writing memories back
  fast_model: claude-haiku-5-5            # extraction & categorization
  embedder: local                         # local | openai | none (unset: openai with an embeddings key, else none)
  local_model: bge-small                  # bge-small | bge-base | minilm (embedder: local)
  extraction: none                        # llm (default) | none: no model anywhere in memory
  skip_sessions: ["cron:nightly-report*"]       # never indexed
  # embed_model: text-embedding-3-small   # embedder: openai
  # embed_base_url: https://llm-gateway.example.com/v1   # embedder: openai, optional, default OpenAI
  # embed_api_key: ${EMBED_API_KEY}       # embedder: openai, optional, default openai_api_key
  categories: [...]  # see Categories section above
```

> On a **Bedrock** install the three model keys are machine-local instead:
> `nerve init` writes region-scoped inference-profile IDs into `config.yaml`,
> which shadows `settings.yaml`. The prefix must match the configured region
> or every call 400s, so they can't be shared. `categories` stays portable.

On Bedrock, memU sends no `temperature` for any model: the Anthropic SDK has
no sampling parameters. On the other providers, memU's OpenAI client does not
send `temperature` to Claude 5 and later models, which reject it. Nerve reads
the generation from the model ID. An ID with no generation in it, such as a
gateway alias, gets `temperature` until the model rejects it with a 400. Nerve
then sends the request again without it, and omits it for that ID until the
next restart.

On Bedrock, the three model keys must name Claude 4.7 or a later model (see
[Amazon Bedrock](config.md#amazon-bedrock)).

### Event Date Resolution

After a conversation is indexed, Nerve resolves temporal context for extracted event items. Event items get their `happened_at` field set via an LLM call (using `fast_model` / Haiku) that parses dates from the content. Non-event items (profiles, knowledge, behavior) stay timeless.

Date resolution runs regardless of whether the `memorize_file` call succeeded — on timeout, memU may have partially persisted items before the pipeline was cancelled, so those orphan items still need `happened_at` populated.

This uses the `anthropic` Python SDK directly (not the OpenAI-compatible endpoint) since it runs synchronously in a thread. The `anthropic` package must be installed — see `pyproject.toml`.

### Performance Optimizations

- **Vector cache** *(with an embedder)* — All item and category embeddings are preloaded into memory at startup, eliminating repeated SQLite JSON parsing (~2s per search saved)
- **Fast model** — Extraction and category summary updates use Haiku instead of Sonnet
- **Disabled pipeline steps** — Route intention, sufficiency checks, and resource retrieval are disabled in the retrieve pipeline (saves 3+ LLM calls per recall)
- **Category embedding reuse** *(with an embedder)* — Category ranking uses stored embeddings instead of re-embedding summaries on every recall
- **LLM-based fallback** — When no embedding provider is configured, retrieval and memorization work without embeddings; semantic deduplication falls back to content-hash only
- **Client warmup** — Anthropic LLM clients are pinged during startup to force HTTP/2 connection establishment (avoids a cold-start hang on the first memorize call)
- **Memorize timeout** — Each memorize call is capped at 300s; if it hangs, it is cancelled, LLM clients are evicted (cache cleared + HTTP transport closed), a fresh client is created, and one retry is attempted
- **Per-call LLM timeout** — Base LLM client `.chat()` methods are wrapped with a 120s `asyncio.wait_for()` at init time (instance attribute shadowing). A single dead HTTP/2 connection fails fast instead of consuming the entire 300s pipeline budget. Hung calls log `memU LLM HUNG [profile]: no response after 120s (prompt=N chars)`
- **LLM call instrumentation** — Uses memU's `LLMInterceptorRegistry` (before/after/on_error hooks on `LLMClientWrapper`) to log every LLM call with profile, step ID, call type, prompt size, latency, and response size. Log format: `memU LLM call [profile/step_id]: kind, prompt=N chars` / `memU LLM done [profile/step_id]: Nms, response=N chars`
- **Concurrency guard** — Only one memorize operation runs at a time; concurrent sweeps are skipped to prevent SQLite deadlocks

### Agent Tools

Nine tools for interacting with memory (memU only; with the [Loom backend](#loom-backend) the agent uses Loom's tools instead):

```
memory_recall(query="user's work preferences", limit=10)
```
Semantic search across all indexed content (files + conversations). Best for topic-based queries. Results also carry related-topic breadcrumbs (`cat:<id>`).

```
memory_expand_category(category_id="abc123", query="", limit=20)
```
Expand a `cat:<id>` breadcrumb from a recall result into its constituent memory items, most recent first; `query` keyword-filters them.

```
conversation_history(date="2026-02-25", end_date="2026-02-26", limit=30)
```
Date-based lookup of event items by `happened_at`. Best for temporal queries like "what did I do yesterday?" Only returns items where `happened_at` is set (events), not profiles/knowledge/behavior.

```
memory_records_by_date(date="2026-03-02", end_date="2026-03-02", limit=100, updated=true)
```
Lists ALL records created or updated on a date, regardless of memory type. Queries by `created_at`/`updated_at`, not `happened_at`. Best for memory maintenance and auditing — "what was saved yesterday?"

```
memorize(content="User prefers dark mode in all apps", memory_type="profile")
```
Explicitly save a fact to memU. Use when told "remember this" or when learning something important mid-conversation.

```
memory_update(memory_id="abc123", content="Updated fact", memory_type="knowledge", categories="work,infrastructure")
```
Update an existing memory item's content, type, or category assignments. Re-embeds and regenerates category summaries automatically.

```
memory_delete(memory_id="abc123")
```
Delete a memory item. Use for wrong, duplicate, or stale memories.

```
category_update(category_id="abc123", summary="Updated summary", description="New description")
```
Update a category's summary and/or description. Re-embeds the category after update to keep vector search in sync (when an embedding provider is configured).

```
session_context(topic="what I am about to work on", memory_limit=15, include_skills=true)
```
Dynamic startup context: recalled memU priors biased by `topic`, a summary of the active skills, and session metadata (id, source, time, workspace). External MCP clients (Codex, Claude Code) call it first in a fresh thread; Nerve-owned sessions get the same priors automatically at session start.

All recall and history results include memory IDs (`id:abc123...`), enabling the agent to target specific items for update or deletion.

### Audit Log

All memU mutations are logged to a `memu_audit_log` table in nerve.db:
- **Actions**: `item_created`, `item_updated`, `item_deleted`, `category_created`, `category_updated`, `conversation_indexed`, `file_indexed`
- **Sources**: `bridge` (automatic), `web_ui` (web interface), `agent_tool` (agent actions)

Accessible via `GET /api/memory/memu/audit` and the Log tab in the web UI.

### Migration from OpenClaw

```bash
nerve migrate-openclaw              # index all OpenClaw conversations into memU
nerve migrate-openclaw --dry-run    # preview without indexing
nerve migrate-openclaw --timeout 180  # longer per-session timeout
```

Resumes automatically — skips sessions already indexed in the database.

## Loom backend

With `memory.backend: loom` ([configuration](config.md#loom-memory-backend)), long-term memory is kept in a Loom memory service instead of memU. Nothing of it runs in the Nerve process.

- **The agent uses Loom's tools.** The MCP gateway's catalog lists Loom as the server `loom`, so its tools reach the agent as `mcp__loom__<tool>`: `loom_search` to recall (memory, profile, knowledge and past conversations in one call), `loom_memory_set` to save one fact under a readable key, `loom_memory_update` to correct one, and the rest of Loom's default tool list. An operation that list does not carry, such as `memory.list`, `memory.related`, the working-memory operations or `namespace.list_mine`, runs through the listed `loom_op` tool as `{"op": "<name>", "arguments": {...}}`. The nine tools above are not offered. Catalog servers reach the agent in [external mode](config.md#mcp-servers-in-external-mode) only; a session without the `loom` server is told that memory cannot be used. Switch an instance to Loom only once its catalog lists `loom`.
- **Levels.** Writes land in the agent's home namespace. Team and org namespaces are shared: `loom_search` reads them too, and their memories are read-only for the agent, which proposes a change (or tells the human) instead of editing one. The system prompt says so, along with how to read Loom's write verdicts (`clear`, `merge`, `duplicate`, `conflict`, `refines`, `rejected`) and a search that abstains.
- **Memory types.** The system prompt tells the agent to leave `memory_type` unset when it saves: Loom keeps a memory typed `episodic` or `profile` out of search, so the agent could not recall it.
- **What Nerve still does.** It recalls a new session's starting memories from Loom (`context.pack` in startup mode, frozen into the session as with memU, each memory on one line with Loom's escaping kept) and sends each closed or rotated conversation to Loom, waiting while Loom extracts its facts (`memory.set_from_messages`), so a conversation Loom could not take is offered again. A new session that gets Loom's tools is also told which code indexes the agent may read (`code.repos`) and how to search one, unless `memory.loom.code_index_notice` is off. A health probe (`namespace.summary`) feeds the Diagnostics card. These calls go through the same gateway, as the same agent.
- **When Loom cannot answer**, a new session is told that no memories could be recalled, and the sweep keeps its watermark so the conversation is offered again.
- **Text Loom was told to forget.** Loom 1.4 refuses to store again what `loom_memory_delete` removed, and with it a conversation batch that quotes that text. Nerve narrows the batch to the messages that quote it and leaves those out (the memory audit log names each one, not its text), so the rest of the conversation is extracted. A batch too large for Loom to check against that text goes again with fewer messages, and a message Loom cannot check alone is cut shorter (the audit row of the conversation counts such messages); when Loom refuses it even at 256 bytes, the conversation is offered again at the next sweep.
- **Wording.** A workspace, its bundled skills and its built-in jobs set up while Loom is the backend (or by `nerve init --memory-backend loom`) name Loom's tools in place of Nerve's; the `memory-maintenance` job runs Loom's integrity report on the home namespace instead of deduplicating (Loom merges duplicates itself), also from a `system.yaml` written for memU while its prompt is the shipped one.
- **Web UI.** The Memory page says memory is kept in Loom and links Loom's dashboard when `memory.loom.dashboard_url` is set; the memU edit routes answer 409. The setup page's Memory step has nothing to ask.

Implementation: `nerve/memory/loom.py` (`LoomMemory`, the lifecycle calls), `nerve/mcp_gateway.py` (`McpGatewayServer`, tool calls through the gateway) and `nerve/memory/loom_prompts.py` (what agents are told).

## xmemory (optional structured layer)

[xmemory.ai](https://xmemory.ai) is an optional **schema-backed** memory store that can run alongside memU. memU keeps free-form facts in a semantic index; xmemory keeps typed objects/relations defined by a schema and answers natural-language queries from that knowledge graph. The two are complementary and run side by side — xmemory never replaces memU.

It is inert unless both `xmemory.api_key` and `xmemory.instance_id` are configured (see [config reference](config.md#xmemory-optional-alongside-memu)). The instance and its schema are created out of band on xmemory's side; Nerve only binds to an existing instance.

When active:

- **`memorize` dual-writes** — the fact goes to memU (file + extraction, as always) **and** is enqueued to xmemory via async `write_async`. xmemory failures are swallowed (logged) so the tool never fails on them. The result message shows `(+ xmemory)` when the xmemory enqueue succeeded.
- **`memory_recall` adds xmemory read output** — alongside memU's N items + category breadcrumbs, recall runs xmemory **concurrently** and appends a `[xmemory]` section holding the read result serialized as JSON. Read behavior is controlled by `xmemory.read_mode` (`single-answer` by default, a synthesized answer envelope; `raw-tables` returns table columns + rows, `xresponse` returns objects + relations). The bridge does not parse the result — the shape differs per mode, so it serializes whatever the reader returns. When xmemory is disabled or returns nothing, recall output is byte-for-byte the memU-only shape.
- **The memorization sweep stays memU-only by default** — session-close / cron indexing goes through the bridge directly, not the `memorize` tool handler. Setting `xmemory.index_conversations: true` additionally mirrors every message window the sweep indexes into memU to xmemory as a **text-only transcript**: each message contributes role + content (+ timestamp) only — thinking and tool blocks/results never leave the machine, exactly like the memU sweep payload. Transcripts are chunked (~64 KB per write) and enqueued with **fast** extraction regardless of `xmemory.extraction_logic` (which still governs `memorize`-tool writes), as a fire-and-forget background task that never blocks or fails the memU pass. Delivery is best-effort: the sweep watermark belongs to memU, so a window whose xmemory write fails is not retried.

Implementation: `nerve/memory/xmemory_bridge.py` (`XmemoryBridge`), wired into `ToolContext.xmemory_bridge` next to `memory_bridge`. Backed by the `xmemory-ai` SDK (`AsyncXmemoryClient`).

## Web UI

- **Files tab** (`/files`) — File browser with markdown editing for workspace files
- **Memory tab** (`/memory`) — memU semantic memory browser (with the Loom backend, a note and a link to Loom's dashboard instead) with four sub-tabs:
  - **Facts** — Category-organized facts with editable category summaries (click to edit inline, saves + re-embeds)
  - **Timeline** — Chronological events with 6-month heatmap calendar (click a day to filter)
  - **Sources** — Resources grouped by day with expandable cards showing extracted items
  - **Log** — Full audit trail of all memU mutations with action/type filters

## API

- `GET /api/memory/files`: List the memory files: markdown at the workspace root and under `memory/`
- `GET /api/memory/file/{path}`: Read a memory file (403 for any other path)
- `PUT /api/memory/file/{path}`: Write a memory file (403 for any other path)
- `GET /api/memory/memu` — Get memU categories, items, and resources for the UI (with the Loom backend: `available: false`, `backend: "loom"` and `dashboard_url`)
- `POST /api/memory/memu/categories` — Create a new category
- `PATCH /api/memory/memu/categories/{id}` — Update a category (summary, description; re-embeds)
- `PATCH /api/memory/memu/items/{id}` — Update a memory item (content, type, categories)
- `DELETE /api/memory/memu/items/{id}` — Delete a memory item
- `GET /api/memory/memu/health` — memory backend health metrics and operation stats; `backend` says which (`memu` or `loom`, the latter with the gateway, org, namespace and last error under `loom`)
- `GET /api/memory/memu/audit` — Audit log (filterable by action, target_type; paginated)

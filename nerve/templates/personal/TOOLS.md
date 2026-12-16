# TOOLS.md — Nerve platform and local notes

## Nerve platform

Call tools as `mcp__nerve__<name>`; each session gets them with their descriptions.

### Features

- **Channels**: web UI; Telegram bot (pair with `nerve pair` and `/pair <code>`); Slack via Socket Mode (`/nerve help` lists subcommands).
- **Sync sources (inbox)**: `telegram`, `gmail:<account>`, `imap:<label>`, `github`, `github_events`, `github_repos`, `linear` (only where the channel gateway provides Linear and `sync.linear` is on), `slack:observed`, `telegram:observed`; allow/deny guardrails drop records before storage; `nerve sync <source|all>` runs one now.
- **Skills**: Nerve's `skill_*` tools work on every backend; the Claude Code harness's own `Skill` tool and plugins are separate (Claude backend only).
- **Workflow runs**: start one with `workflow_run_start`, `nerve workflow …` or a cron `workflow:` block.
- **Agent sessions**: `session_create` starts a session on any backend and model; `session_send` continues it, `session_wait` reads each answer (`docs/agent-sessions.md`).
- **Crons**: `config/cron/jobs.yaml` (yours) and `system.yaml` (built-ins `memory-maintenance`, `inbox-processor`, `task-planner`, `skill-extractor`, `skill-reviser`, `machine-maintenance`); `schedule`, `prompt`/`prompt_file`, `session_mode` (`isolated`/`persistent`/`main`), `run_if` gates (`tasks`, `messages`, `agent_activity`, `plans_in_review`, `github_pr_activity`, `clickhouse_query`, plugins in `config/cron/gates/`) or a `workflow:` block; `nerve cron <id>` runs one now.
- **External agents**: Codex as session backend (`agent.backend`; `agent.cron_backend` for crons and hooks; sticky per session). The external MCP endpoint (`mcp_endpoint`, `/mcp/v1`, token via `nerve codex token`) serves these tools to other agents as satellite sessions. Codex thread sync ingests local transcripts; `external_agents` renders memory bundles into other agents' home dirs; Claude Code plugins add their MCP servers (Claude backend only).
- **Config, workspace sync, lockdown**: settings layers `workspace/config/settings.yaml` < `config.yaml` < `config.local.yaml`. `nerve config init-repo` makes the workspace a config repo; `workspace_sync` pulls, validates and reloads it. The reviewed surface is `config/`, `skills/` and the root instruction files; under lockdown it is read-only locally and `propose_config_change` is the only route (see the `nerve-workspace` skill). `nerve reload` applies most edits live.
- **Pages to show** (Preview tab, `artifacts.preview`): a folder with an `index.html`, an `.html` file, an image, or a `.md`/`.csv` file (drawn as a Markdown page or a table page). Send one with `send_file` to show it in the chat; the person opens it in the Preview tab from there. A deck: one entry page (`index.html` of its folder, or a single `.html` file) with `<section class="slide">` slides of 1280x720 px, `<link rel="stylesheet" href="nerve-kit/deck.css">` and `<script src="nerve-kit/deck.js"></script>` after the slides; the helper adds keys, slide numbers (`data-slide-number`), present and print. Relative addresses for your own files; nothing loads from another host (`docs/artifact-kit.md`).
- **Backups**: `nerve backup` (`--state-only`, `--no-secrets`) bundles databases, secrets, cron and workspace; `nerve restore <bundle>` verifies first; scheduled `backup.*` is opt-in; `nerve db prune|vacuum` for retention.
- **Accounts**: local accounts with stable actor ids; autonomous work (crons, impl sessions, `nerve_api`, workflow runs) acts as the system actor.
- **CLI**: `nerve init|start|stop|restart|status|logs|doctor|reload|upgrade|sync|cron|pair|backup|restore|migrate|setup-telegram|setup-transcription|config|codex|workflow|db|migrate-openclaw|backfill-timestamps`.

## Local notes

This host's specifics, date-stamped: hosts and aliases, device names, CLI paths and quirks, shell traps (one line, one fix), and where a skill's recipe differs here.
For a credential, record where it lives, its file mode and how to use it without echoing it; never the value (this file is injected and may be tracked).
When a tool breaks, keep its section with a `STATUS:` line (what is broken, why, how to revive) instead of deleting it.

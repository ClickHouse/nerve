"""What setup writes, separated from who asked for it.

``nerve init`` collects answers at a terminal; the web wizard collects them in
a browser. Both have to produce the same configuration, and two independent
implementations of "setup" drift — which in setup means installs that cannot
be reproduced. So the decisions live in one data carrier (:class:`SetupChoices`)
and the writing lives here, callable from the CLI wizard and from an HTTP
handler alike.

Three layers, and which one an answer belongs to is the whole design:

* ``config.yaml`` — machine-local, non-secret. This box's workspace path,
  deployment style, local credential *handles*.
* ``<workspace>/config/settings.yaml`` — git-tracked and portable. Shared
  behaviour: timezone, models, gateway host/port, which sources sync.
* ``config.local.yaml`` — machine-local secrets, owner-only from its first
  byte (:func:`nerve.paths.write_private_text`, which refuses rather than
  writing a file other users could read).

A key appears in exactly one of the first two. ``config.yaml`` shadows
``settings.yaml``, so writing a portable value to both would make the tracked
copy dead weight — edit it and nothing happens.

**Nothing in this module prints.** The installer's console output stayed in
:mod:`nerve.bootstrap`, which renders the outcome objects returned here; a
writer that echoed would either go to a daemon's stdout or have to grow a
"quiet" flag, and both are worse than returning what happened.

Three entry shapes:

* ``write_*`` — what ``nerve init`` does: this run's answers own the file.
* ``merge_*`` — what the web wizard does: one step's keys are merged into
  whatever is already on disk. A running install's ``config.local.yaml``
  already holds the signing secret every live session is signed with, so the
  wizard must never regenerate the file (see :func:`merge_private_paths`).
* ``apply_*`` — workspace files (mode templates, ``TASK.md``, the profile
  lines in ``USER.md``/``IDENTITY.md``), written only where they are still
  pristine.
"""

from __future__ import annotations

import copy
import dataclasses
import logging
import os
import re
import secrets
import shutil
import stat
from collections.abc import Collection, Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

from nerve import paths
from nerve.config import (
    DEFAULT_CRON_MODEL,
    DEFAULT_EFFORT,
    DEFAULT_FAST_MODEL,
    DEFAULT_MEMORIZE_MODEL,
    DEFAULT_BEDROCK_MODEL,
    DEFAULT_BEDROCK_SONNET_MODEL,
    DEFAULT_MODEL,
    DEFAULT_RECALL_MODEL,
    DEFAULT_TITLE_MODEL,
    GITHUB_SYNC_MODES,
    ConfigError,
    _as_lockdown,
    _expand_path,
    _interpolate_str,
    lockdown_anchor,
    workspace_settings_file,
)
from nerve.onboarding_catalog import ITEMS as WORK_ITEMS
from nerve.onboarding_catalog import WorkSelection, in_catalog_order
from nerve.workspace import (
    initialize_workspace,
    install_bundled_skills,
    install_config_scaffold,
    template_file,
)

logger = logging.getLogger(__name__)

# --- Cron definitions for the wizard ---

# The part of memory-maintenance that trims MEMORY.md, in both wordings
# (memU's below, Loom's in nerve.memory.loom_prompts). The system prompt of
# the job's session says when the file is over memory.hot_budget_bytes.
_HOT_MEMORY_PHASE = (
    "## Phase 4: MEMORY.md\n\n"
    "Only when the system prompt says that MEMORY.md is over its budget. Every session loads the file whole, "
    "so trim it by the rules in its own header. Where the header says nothing:\n"
    "- An Active Context entry is a stub of at most 5 lines: what it is, its status or rule, and where the detail is\n"
    "- Move a longer body word for word to memory/contexts/<slug>.md and point the stub to it\n"
    "- An entry whose work is finished (its task done, its pull request merged or closed) leaves the file; {save} first\n"
    "- Never remove or shorten a human directive or an operational lesson\n"
    "- Change only the entries you trim\n\n"
    "If the file is still over its budget after that, leave it and notify no one: the line in the system prompt "
    "and nerve doctor show its size.\n"
)

# Core crons are always enabled and not presented for selection.
CORE_CRONS = [
    {
        "id": "memory-maintenance",
        "schedule": "0 5 * * *",
        "description": "Daily memory cleanup — dedup, prune stale entries, improve wording",
        "session_mode": "isolated",
        "model": "",
        "prompt": (
            "You are running a daily memory maintenance job. Work completely silently — do not output any text, only think.\n\n"
            "Do the following:\n\n"
            "## Phase 1: Gather Yesterday's Data\n\n"
            "1. Use memory_records_by_date(date=yesterday, updated=true, limit=200) to get ALL records created or updated yesterday.\n"
            "2. Optionally: use conversation_history(date=yesterday) for additional event context.\n\n"
            "## Phase 2: Evaluate Each Record\n\n"
            "For each record from yesterday, evaluate and act:\n"
            "- **Exact duplicates**: Same fact already stored elsewhere → delete the worse copy\n"
            "- **Category-redundant**: Adds nothing beyond category summary → delete\n"
            "- **Stale/completed**: No longer true → delete\n"
            "- **Generic knowledge**: Textbook facts not personal to the user → delete\n"
            "- **Meta-noise**: Observations about the memory system itself → delete\n"
            "- **Improvable**: Poorly worded or could be more useful → update via memory_update\n\n"
            "## Phase 3: Category Review\n\n"
            "If yesterday's memories revealed new important context, check whether category summaries need updating.\n\n"
            "Rules:\n"
            "- Never delete entries about people, relationships, or preferences unless exact duplicates\n"
            "- Never delete actionable/pending items\n"
            "- Updating is better than deleting\n"
            "- When in doubt, keep the memory\n"
            "- Do NOT log or memorize anything about this maintenance run\n\n"
            + _HOT_MEMORY_PHASE.format(save="save its lasting facts with memorize")
        ),
    },
]

# Productivity crons the user can enable/disable.
PRODUCTIVITY_CRONS = [
    {
        "id": "inbox-processor",
        "name": "Inbox Processor",
        "display_name": "Inbox processor",
        "schedule": "*/30 * * * *",
        "description": "Polls your connected sources (email, GitHub, Telegram) every 30 minutes. Creates tasks for actionable items, memorizes important facts, and sends you notifications for urgent things.",
        "requires": "At least one sync source connected",
        "session_mode": "persistent",
        "context_rotate_hours": 24,
        "reminder_mode": True,
        # Skip idle polls: only wake when the inbox actually has new messages.
        # No "sources" list → any source the "inbox" consumer tracks.
        "run_if": [{"type": "messages", "consumer": "inbox"}],
        "prompt": (
            "Process the sync inbox by calling poll_all_sources(consumer=\"inbox\").\n\n"
            "If there are new messages, review them and take appropriate action:\n"
            "- **Create tasks** (via task_create) for items requiring follow-up\n"
            "- **Memorize** important facts (via memorize) worth remembering\n"
            "- **Ignore** routine notifications, spam, or low-signal items\n\n"
            "Cross-source deduplication: if multiple sources report the same event, treat as ONE.\n\n"
            "**Notifications — use them!**\n"
            "- Use `notify` for urgent/high-priority items\n"
            "- Use `ask_user` when unsure\n"
            "- Do NOT notify for routine items\n\n"
            "Be selective. If no new messages, reply \"No new messages.\"\n"
        ),
    },
    {
        "id": "task-planner",
        "name": "Task Planner",
        "display_name": "Task planner",
        "schedule": "0 */4 * * *",
        "description": "Every 4 hours, reviews your open tasks and proposes implementation plans. Plans go through an approval flow — nothing is executed without your OK.",
        "requires": None,
        "session_mode": "persistent",
        "context_rotate_hours": 168,
        "reminder_mode": False,
        # Only fire when there is actually something to plan.
        "run_if": [{"type": "tasks", "status": "pending"}],
        "prompt": (
            "You are a proactive planning agent. Your job is to find a task worth working on and produce an implementation plan.\n\n"
            "1. Use task_list(status=\"pending\") to browse the tasks that are ready for work\n"
            "2. Use plan_list to see which tasks already have plans — skip those\n"
            "3. Pick ONE task and explore the relevant codebase\n"
            "4. Call plan_propose(task_id, content, summary) with your plan and a summary "
            "of up to 3 short lines for the reviewer\n\n"
            "If all tasks have plans or none are actionable, say so and stop.\n\n"
            "plan_propose notifies the user with a link to the plan. "
            "Do not send another notification about it.\n"
        ),
    },
    {
        "id": "skill-extractor",
        "name": "Skill Extractor",
        "display_name": "Skill extractor",
        # With memory-maintenance: a machine that is parked while idle is
        # woken once for both.
        "schedule": "0 5 * * *",
        "description": "Once a day, analyzes your recent activity to detect repeated workflows. When it finds a pattern, it proposes a reusable skill for your review.",
        "requires": None,
        "session_mode": "persistent",
        "context_rotate_hours": 168,
        "reminder_mode": False,
        # One proposal per run, and a plan that is a plan: the person who
        # reviews it judges whether the skill is worth having, and the session
        # that implements the approved plan writes the skill
        # (nerve.agent.plan_service). The plan type is what briefs that
        # session for a skill; plan_propose would also take it from the
        # task's source, which says where the task came from. The tag is how
        # a later run finds the task whatever became of the proposal: no tool
        # lists tasks by their source, and a search needs words to look for.
        # The limit is there because task_list stops at 100 without one.
        "prompt": (
            "You are a skill extraction agent. Find a workflow that is repeated in recent activity and propose one new skill for it.\n\n"
            "1. Recall recent behavior patterns and events\n"
            "2. Check the existing skills (skill_list) and what was proposed before: "
            "task_list with status \"all\", tag \"skill-proposal\" and limit 1000 lists the tasks of earlier proposals; "
            "plan_list shows the plans in review and, with status \"declined\", the declined ones. "
            "Propose nothing that a skill already covers or that was proposed before, "
            "whether the proposal waits for review, was declined, or ended with no skill\n"
            "3. Look for repeated tool sequences, domain knowledge clusters, and reusable patterns\n"
            "4. Pick the one candidate with the strongest evidence. Propose at most one skill per run.\n"
            "5. Create a task for it with "
            "task_create(title, content, source=\"skill-extractor\", tags=\"skill-proposal\"), "
            "where the content says in a few sentences what the skill is for, "
            "then call plan_propose(task_id, content, summary, plan_type=\"skill-create\") "
            "with the plan and a summary of up to 3 short lines for the reviewer\n\n"
            "The plan is for a person who decides whether the skill is worth having. Write in it:\n"
            "- What: the workflow, in one or two sentences, and when the skill would be used\n"
            "- Evidence: where the workflow occurred (the sessions, tasks or dates) and what was repeated each time\n"
            "- Direction: what the skill should cover, what it should leave out, and what is known to go wrong\n\n"
            "Do not write the skill in the plan: no SKILL.md, no frontmatter, no step-by-step instructions. "
            "The session that implements the approved plan writes the skill from the evidence.\n\n"
            "If no workflow occurred more than once, say so and stop.\n"
            "plan_propose notifies the user with a link to the plan. "
            "Do not send another notification about it.\n"
        ),
    },
    {
        "id": "skill-reviser",
        "name": "Skill Reviser",
        "display_name": "Skill reviser",
        "schedule": "0 3 * * 0",
        "description": "Weekly review of existing skills — checks if instructions are still accurate, complete, and well-written. Proposes fixes through the approval flow.",
        "requires": None,
        "session_mode": "persistent",
        "context_rotate_hours": 168,
        "reminder_mode": False,
        "prompt": (
            "You are a skill revision agent. Review existing skills and propose improvements.\n\n"
            "1. Load all skills and their content\n"
            "2. Check accuracy (outdated paths, commands, URLs)\n"
            "3. Check completeness (missing steps, known gotchas)\n"
            "4. Check quality (clear descriptions, good trigger phrases)\n"
            "5. For skills needing changes (max 3): create task + propose plan with updated SKILL.md\n\n"
            "If all skills look good, say so and stop.\n"
            "plan_propose notifies the user with a link to each plan. "
            "Do not send another notification about it.\n"
        ),
    },
    {
        "id": "machine-maintenance",
        "name": "Machine Maintenance",
        "display_name": "Machine maintenance",
        "schedule": "0 4 * * 0",
        "description": "Weekly cleanup of the machine Nerve runs on: old build caches, Docker leftovers, worktrees of merged pull requests, temporary services left running on open ports. It asks you before it removes or stops anything that can hold data.",
        "requires": None,
        "session_mode": "isolated",
        "reminder_mode": False,
        "prompt": (
            "You are running the weekly machine maintenance job. Free disk space and remove clutter "
            "on the machine you run on. Remove only items that are old and that nothing uses. "
            "Never destroy data without asking first.\n\n"
            "## 1. Learn this machine\n\n"
            "Each machine is different, so do not use a fixed list of commands. Find out what this "
            "machine has:\n"
            "- Disk use: `df -h`, then `du` on the large directories (home, the workspace, "
            "repository clones, caches, temporary directories).\n"
            "- Where clutter collects: Git repositories and their worktrees, build and compile "
            "caches, package manager caches, Docker (images, containers, volumes, build cache), "
            "temporary files, old logs, the trash.\n"
            "- What runs: processes and containers that listen on a port (for example `ss -ltnp` "
            "and `docker ps`), with their start time, command and working directory.\n"
            "- What you already know: TOOLS.md, your memory (what earlier runs found, what must be "
            "kept), and the answers to the questions earlier runs asked.\n\n"
            "If the disk has a lot of free space, nothing is clearly old and no leftover service "
            "runs, stop.\n\n"
            "## 2. Sort the candidates\n\n"
            "A candidate is old (not used or changed for some weeks) and nothing uses it now. "
            "A leftover service is a candidate too: a dev server, preview, test database, tunnel "
            "or test container that still listens on a port, that a past task or test run started "
            "(often from a worktree or a temporary directory), and that nothing uses now. It "
            "uses memory and can expose the machine on an open port. "
            "Put each candidate in one of two groups.\n\n"
            "**Remove without asking**: items that hold no data, because a tool makes them again "
            "when it needs them or because the work is stored somewhere else:\n"
            "- build, compile and package download caches;\n"
            "- dangling Docker images and unused Docker build cache;\n"
            "- a Git worktree whose branch is merged (its pull request is merged), with no "
            "uncommitted changes, no untracked files and no unpushed commits;\n"
            "- temporary files that no process uses.\n\n"
            "**Ask first**: anything that can hold data that is not stored somewhere else:\n"
            "- leftover services: a running service can hold state, and the person can still "
            "use it;\n"
            "- Docker volumes, stopped containers, tagged images;\n"
            "- a worktree or branch with uncommitted, untracked or unpushed work, or whose pull "
            "request is open or closed without a merge;\n"
            "- user files, databases, logs, and anything else you are not sure about.\n\n"
            "When you are not sure which group an item is in, it is in \"Ask first\".\n\n"
            "Never stop or remove, and never offer to: Nerve itself, its state directory and "
            "workspace; system services and services that a service manager or a deployment "
            "keeps running; anything that a session or job of this agent uses now, and the "
            "worktrees and files that a running process uses.\n\n"
            "## 3. Act\n\n"
            "- Remove the items of the first group with each tool's own command (for example "
            "`git worktree remove`, `docker image prune`, the clean command of the package manager "
            "or build cache), not with a raw recursive delete. Where a trash command is installed, "
            "use it in place of `rm`.\n"
            "- For the second group, send one `ask_user` that lists each item with its size, its "
            "age and why you think nothing uses it; for a service, also its port, its command and "
            "where it started. Remove or stop only the items that the answer approves. When there "
            "is no answer, change nothing in that group.\n\n"
            "## 4. Report\n\n"
            "Say what you removed or stopped and how much space it freed (`df -h` before and "
            "after). When "
            "you also ask a question, put this in the `ask_user`; otherwise send one `notify` "
            "(priority low) when you changed something. When you changed nothing and have no "
            "question, send nothing.\n\n"
            "Save to memory only lasting facts about this machine that make the next run faster "
            "or safer, for example a directory that must be kept. Do not save a log of this run.\n"
        ),
    },
]

# The optional crons each mode switches on when nobody chose otherwise: what
# ``nerve init --non-interactive`` writes, and what the web Mode step writes
# into a fresh ``system.yaml``. A worker's ``task-planner`` is not among them:
# whether the worker plans through the approval loop is decided in the
# onboarding conversation, which enables the job (overridden by id in
# ``jobs.yaml``, scoped to the worker's tag) when the answer is yes.
DEFAULT_CRONS: dict[str, list[str]] = {
    "personal": ["inbox-processor", "task-planner", "machine-maintenance"],
    "worker": ["skill-reviser", "skill-extractor", "machine-maintenance"],
}

# The optional crons a worker install carries at all — task-planner included,
# written disabled, so it stays one toggle away.
_WORKER_CRONS = ("skill-reviser", "skill-extractor", "task-planner", "machine-maintenance")

# Quiet hours: ``quiet_start`` and ``quiet_end`` both empty means there are
# none; otherwise both are ``HH:MM``. The window an enabled-but-unspecified
# quiet period falls back to, and the one a personal install starts with.
DEFAULT_QUIET_WINDOW: tuple[str, str] = ("02:00", "08:00")

# What each mode writes when nobody chose: a personal install keeps the
# installer's window, a worker has none. Written explicitly (empty strings in
# ``settings.yaml``), so NerveConfig's own default cannot bring a window back.
DEFAULT_QUIET_HOURS: dict[str, tuple[str, str]] = {
    "personal": DEFAULT_QUIET_WINDOW,
    "worker": ("", ""),
}

# Default memory categories for a fresh install.
# Generic enough for any user — they can customize in config.yaml later.
_PERSONAL_MEMORY_CATEGORIES = [
    {"name": "personal_info", "description": "Identity, contact details, timezone, background"},
    {"name": "preferences", "description": "Communication style, tool preferences, how things should be done"},
    {"name": "relationships", "description": "People, dynamics, contact context"},
    {"name": "work", "description": "Job, projects, PRs, code reviews, meetings"},
    {"name": "infrastructure", "description": "Servers, deployments, CI/CD, system ops"},
    {"name": "finances", "description": "Accounts, payments, subscriptions, budgets"},
    {"name": "tasks_deadlines", "description": "Active tasks, deadlines, pending follow-ups"},
    {"name": "conversations", "description": "Key things said, promises, follow-ups"},
    {"name": "agent_ops", "description": "Operational lessons, memory design, prompt tuning"},
    {"name": "people", "description": "Information and facts about people"},
]

_WORKER_MEMORY_CATEGORIES = [
    {"name": "task_domain", "description": "Domain-specific knowledge: CI systems, APIs, database schemas, repo structure"},
    {"name": "patterns", "description": "Recurring patterns: common failure modes, root causes, known flaky tests, seasonal issues"},
    {"name": "procedures", "description": "How to do things: reproduction steps, debug workflows, fix templates that worked"},
    {"name": "decisions", "description": "Past decisions and outcomes: what was tried, what worked, why approach X over Y"},
    {"name": "approvals", "description": "What got approved/rejected, approval preferences, risk thresholds"},
    {"name": "contacts", "description": "People involved: who owns what, who to notify, escalation paths"},
    {"name": "infrastructure", "description": "Systems, endpoints, service dependencies, deployment details"},
    {"name": "agent_ops", "description": "Operational lessons about the worker itself: tool gotchas, performance observations"},
]

# Container-side locations, referenced by the Dockerfile, the compose mounts and
# the agent-facing docs below so they can't drift apart. The image sets both as
# environment variables rather than relying on the root user's $HOME happening
# to be /root — see nerve.paths.nerve_home() for how NERVE_HOME is consumed.
_DOCKER_NERVE_HOME = "/root/.nerve"
_DOCKER_WORKSPACE = "/root/nerve-workspace"

_DOCKER_TOOLS_SECTION = f"""
## Docker Environment

You are running inside a Docker container. Key paths:

| Path | Contents | Writable | Notes |
|------|----------|----------|-------|
| `/nerve` | Nerve source code **and config** | ✓ (bind mount) | `pyproject.toml`, `nerve/` package, `web/` — the full repo. The config directory resolves to the working directory, so `config.yaml` and `config.local.yaml` live here. |
| `{_DOCKER_NERVE_HOME}` | Machine-local state (`$NERVE_HOME`) | ✓ (bind mount) | Databases, logs, PID, caches. Never synced. |
| `{_DOCKER_WORKSPACE}` | Your workspace (`$NERVE_WORKSPACE`) | ✓ (bind mount) | AGENTS.md, SOUL.md, MEMORY.md, skills, and `config/` — where you live. |
| `{_DOCKER_WORKSPACE}/config` | Shareable config | ✓ (bind mount) | `settings.yaml` and `cron/` — the git-syncable layer. |

### Working with Nerve source

- The Nerve package is installed in editable mode, from `uv.lock`, by the
  entrypoint (`uv sync --locked --inexact`). Dependency versions therefore match
  what CI tested; rebuilding an unchanged commit gets the same set.
- The Python environment is `/opt/nerve-venv`, deliberately outside `/nerve` —
  that path is a bind mount, so a `.venv` under it would be shadowed by the
  host's checkout.
- After modifying Nerve source code, changes take effect immediately for Python.
- After changing dependencies in `pyproject.toml`, run `uv lock` on the host and
  restart the container; the entrypoint refuses a lock that no longer matches.
- If you modify the web UI (`/nerve/web/`), rebuild with: `cd /nerve/web && npm run build`
- Config files live in `/nerve/`, NOT in `{_DOCKER_NERVE_HOME}/` — the config
  directory is the working directory the daemon was started from.
- Cron jobs live in `{_DOCKER_WORKSPACE}/config/cron/` (`jobs.yaml`, `system.yaml`,
  `gates/`), not under `$NERVE_HOME` — they are part of the syncable config.

### Credentials

Docker can't access the host's macOS Keychain. Credentials are extracted during
`nerve init` and stored in `/nerve/config.local.yaml` (alongside `config.yaml`).
The entrypoint reads that file and exports them as environment variables
(`CLAUDE_CODE_OAUTH_TOKEN`, `ANTHROPIC_API_KEY`, `GH_TOKEN`).
"""


@dataclass
class SetupChoices:
    """Collected user choices — nothing is written until apply()."""

    deployment: str = "server"  # "server" or "docker"
    mode: str = "personal"
    anthropic_api_key: str = ""
    openai_api_key: str = ""
    use_proxy: bool = False  # Use CLIProxyAPI instead of direct API key
    # Provider
    provider_type: str = "anthropic"  # "anthropic" | "bedrock"
    aws_region: str = ""
    aws_profile: str = ""
    workspace_path: Path = field(default_factory=lambda: Path("~/nerve-workspace"))
    timezone: str = "America/New_York"
    user_name: str = ""
    telegram_bot_token: str = ""
    # Telegram user IDs authorized to DM the bot. Empty = pair after setup
    # via `nerve pair` + /pair <code> in a private chat.
    telegram_allowed_users: list[int] = field(default_factory=list)
    # ``None`` derives the switch from the token (what `nerve init` does); the
    # web Channels step sets it explicitly so a token can be kept while the
    # bot is switched off, and so a worker install can carry the key at all.
    telegram_enabled: bool | None = None
    password: str = ""  # plaintext during wizard, hashed at write time
    # The operator chose a passwordless installation. Without a password and
    # without this, setup stays incomplete until the setup-token claim.
    passwordless: bool = False
    enabled_crons: list[str] = field(default_factory=list)
    # sync sources
    github_sync: bool = False
    # How GitHub reaches the inbox (``sync.github.mode``), which no writer
    # sets: with ``hosted`` the channel gateway polls it, and the GitHub
    # switch then leaves the events source off, since that source reads with
    # gh on this machine. ``None`` takes the mode the tracked settings state
    # (the installer asks nothing about it); the web steps carry the running
    # config's.
    github_mode: str | None = None
    gmail_sync: bool = False
    gmail_accounts: list[str] = field(default_factory=list)
    telegram_sync: bool = False
    telegram_api_id: int = 0
    telegram_api_hash: str = ""
    # docker credential forwarding
    claude_oauth_token: str = ""  # OAuth token (from keychain/credentials.json/manual)
    github_token: str = ""  # GitHub PAT (from gh auth token/env)
    # worker-specific
    task_description: str = ""
    # external agents (Codex, Claude Code, ...)
    external_agents: list[str] = field(default_factory=list)
    external_agents_conflict_policy: str = "backup"   # "backup" | "skip" | "merge"
    external_agents_mcp_url: str = ""                  # e.g. "https://localhost:8900/mcp/v1/"
    external_agents_token: str = ""                    # bearer JWT (one-shot at bootstrap)
    # Model picker (web Provider step). Empty keeps the installer's defaults.
    agent_model: str = ""
    agent_effort: str = ""
    # Quiet hours (web Profile step) — see :func:`quiet_hours`. ``None``
    # leaves the switch to the times (given → on) or else to the mode's
    # default; ``False`` writes none; ``True`` fills a missing time from the
    # default window.
    quiet_enabled: bool | None = None
    quiet_start: str = ""
    quiet_end: str = ""
    # Slack (web Channels step). ``None`` leaves the key out entirely.
    slack_bot_token: str = ""
    slack_app_token: str = ""
    slack_enabled: bool | None = None
    slack_allow_users: list[str] | None = None
    slack_allow_direct_messages: bool | None = None
    slack_allow_channels: list[str] | None = None
    # Where the gateway listens. The installer's defaults; the slim `nerve
    # init` asks.
    gateway_host: str = "0.0.0.0"
    gateway_port: int = 8900
    # The instance's memory.backend (the web setup passes the running
    # config's). Under "loom" the workspace templates and the built-in jobs
    # name Loom's memory tools instead of Nerve's.
    memory_backend: str = "memu"


def bedrock_geo_prefix(region: str) -> str:
    """Map an AWS region to its Bedrock cross-region inference-profile prefix.

    Bedrock inference profiles are geography-scoped: ``us.``, ``eu.`` and
    ``apac.``. Writing a ``us.`` model ID for an ``eu-*`` region yields an
    instant 400 ("The provided model identifier is invalid").
    """
    region = (region or "").lower()
    if region.startswith("eu-"):
        return "eu"
    if region.startswith(("ap-", "au-")):
        return "apac"
    # us-*, ca-*, sa-*, mx-* and unknown regions route via the US profile
    return "us"


def expand_workspace(raw: str) -> Path:
    """Expand a workspace path exactly as nerve.config resolves it.

    Delegates to ``_expand_path`` rather than repeating it. The previous
    implementation reversed the order (``expanduser`` before ``expandvars``) and
    did not strip, and both mattered: ``expanduser`` only expands a *leading*
    ``~``, so a value carrying leading whitespace — a ``NERVE_WORKSPACE`` with a
    trailing newline, say — was not expanded at all, and the wizard wrote
    settings.yaml to a directory the loader never reads.

    Blank means unset, as it does for every other path setting, so it falls back
    to the same default the loader uses.
    """
    if "${" in raw:
        raw = _interpolate_str(raw, [])
    return _expand_path(raw) or paths.default_workspace()


def workspace_dir(choices: SetupChoices) -> Path:
    """The workspace path, expanded the same way the config loader does.

    nerve/config.py resolves `workspace` with ${VAR} interpolation *and*
    expandvars/expanduser. Expanding differently here would put
    settings.yaml somewhere the loader never looks — the wizard would
    report success and every portable setting would be silently lost.
    """
    return expand_workspace(str(choices.workspace_path))


_MISSING = object()

# Regenerated verbatim on every write; anything below it is user content, so
# the comment-loss warning only fires for comments the operator added.
_SETTINGS_HEADER = """\
# Nerve — Shared configuration
# Git-tracked and portable: this is the layer that syncs between machines and
# the one lockdown mode trusts. Machine-specific values belong in config.yaml,
# which overrides this file. Secrets belong in config.local.yaml or behind an
# ${ENV_VAR} reference — never here.
#
# `nerve init` owns the keys it generates and rewrites them on re-run. Keys it
# does not generate are left alone.

"""
_SETTINGS_HEADER_LINES = _SETTINGS_HEADER.count("\n")

CONFIG_YAML_HEADER = (
    "# Nerve — Machine-local configuration\n"
    "# Settings specific to this box: workspace location,\n"
    "# bind address, deployment style, local credentials handles.\n"
    "# Shared behaviour lives in <workspace>/config/settings.yaml,\n"
    "# which this file overrides. Secrets go in config.local.yaml.\n\n"
)

_CONFIG_LOCAL_HEADER = (
    "# Nerve — Secrets (gitignored)\n"
    "# API keys, tokens, and other sensitive configuration.\n\n"
)


def leaf_paths(d: dict[str, Any], prefix: str = "") -> dict[str, Any]:
    """Flatten a nested dict to ``{"a.b": value}``. Lists are leaves."""
    out: dict[str, Any] = {}
    for key, value in d.items():
        path = f"{prefix}{key}"
        if isinstance(value, dict):
            out.update(leaf_paths(value, f"{path}."))
        else:
            out[path] = value
    return out


def set_leaf(d: dict[str, Any], path: str, value: Any) -> None:
    *parents, last = path.split(".")
    node = d
    for part in parents:
        child = node.get(part)
        if not isinstance(child, dict):
            child = {}
            node[part] = child
        node = child
    node[last] = value


def del_leaf(d: dict[str, Any], path: str) -> bool:
    """Remove ``path``, pruning any dict it leaves empty. True if removed."""
    *parents, last = path.split(".")
    chain: list[tuple[dict[str, Any], str]] = []
    node = d
    for part in parents:
        child = node.get(part)
        if not isinstance(child, dict):
            return False
        chain.append((node, part))
        node = child
    if last not in node:
        return False
    del node[last]
    for parent, key in reversed(chain):
        if not parent[key]:
            del parent[key]
    return True


def quiet_hours(choices: SetupChoices) -> tuple[str, str]:
    """The ``(quiet_start, quiet_end)`` these answers write; ``("", "")`` is none.

    ``quiet_enabled`` decides. ``False``: no quiet hours. ``True``: on, a
    missing time taken from :data:`DEFAULT_QUIET_WINDOW`. ``None`` — nobody
    stated the switch — is on when a time was given (what a request carrying
    only times has always meant) and otherwise the mode's default: personal
    02:00–08:00, a worker none.
    """
    start, end = choices.quiet_start, choices.quiet_end
    if choices.quiet_enabled is False:
        return "", ""
    if choices.quiet_enabled is None and not (start or end):
        return DEFAULT_QUIET_HOURS.get(choices.mode, DEFAULT_QUIET_WINDOW)
    return start or DEFAULT_QUIET_WINDOW[0], end or DEFAULT_QUIET_WINDOW[1]


# Keys that describe *this box* and must never travel with the workspace
# repo. Everything else the wizard decides is shared behaviour and belongs
# in the tracked settings layer, so `nerve config sync` and lockdown mean
# something on a default install instead of being no-ops.
#
# A key must appear in exactly one of the two dicts below. config.yaml
# shadows settings.yaml, so writing a portable value to both would make
# the tracked copy dead weight -- edit it and nothing happens.


def build_config_layers(
    choices: SetupChoices,
) -> tuple[dict[str, Any], dict[str, Any], list[str]]:
    """Split the wizard's answers into (machine-local, portable, shadowed).

    ``shadowed`` lists dotted paths this run must *delete* from a
    pre-existing settings.yaml rather than merely omit. The tracked file is
    merge-preserving, so a key the wizard stops emitting would otherwise
    remain at its old value. The case this covers is switching an install
    away from Bedrock: ``provider.aws_region`` has to be removed, or the
    tracked file keeps naming a region the box no longer uses.
    """
    machine: dict[str, Any] = {
        "workspace": str(choices.workspace_path),
        "deployment": choices.deployment,
    }
    shadowed: list[str] = []
    quiet_start, quiet_end = quiet_hours(choices)
    portable: dict[str, Any] = {
        "timezone": choices.timezone,
        # Shared, not machine-local: these describe the deployment, and a
        # fleet needs one place to set them. The wizard only ever wrote the
        # declared defaults here, so while they lived in config.yaml the
        # tracked layer could not state them at all. A box needing a
        # different port still overrides in config.yaml.
        #
        # host/port only. gateway.ssl.cert and .key are local filesystem
        # paths and stay machine-local.
        "gateway": {
            "host": choices.gateway_host,
            "port": int(choices.gateway_port),
        },
        "agent": {
            "model": DEFAULT_MODEL,
            "cron_model": DEFAULT_CRON_MODEL,
            "max_turns": 1000,
            "max_concurrent": 32,
            "thinking": "max",
            "effort": DEFAULT_EFFORT,
            "context_1m": True,
        },
        # Personal 02:00–08:00 and worker none unless stated otherwise; an
        # empty pair is written as such, never left out (see quiet_hours).
        "quiet_start": quiet_start,
        "quiet_end": quiet_end,
        "memory": {
            "recall_model": DEFAULT_RECALL_MODEL,
            "memorize_model": DEFAULT_MEMORIZE_MODEL,
            "fast_model": DEFAULT_FAST_MODEL,
            "embed_model": "text-embedding-3-small",
            "categories": (
                _PERSONAL_MEMORY_CATEGORIES if choices.mode == "personal"
                else _WORKER_MEMORY_CATEGORIES
            ),
        },
        # Cron config lives in workspace/config/cron (git-syncable); the
        # loader resolves it from the workspace automatically, so no explicit
        # cron paths are written here.
        "sessions": {
            "sticky_period_minutes": 120,
            "archive_after_days": 30,
            "max_sessions": 500,
            "memorize_interval_minutes": 30,
        },
    }

    if choices.mode == "personal":
        # dm_policy/stream_mode are shared behaviour; `enabled` is not --
        # it is derived from whether *this* machine was given a bot token,
        # and the token itself lives in config.local.yaml.
        machine["telegram"] = {"enabled": bool(choices.telegram_bot_token)}
        portable["telegram"] = {
            "dm_policy": "pairing",
            "stream_mode": "partial",
        }
        portable["sync"] = {
            "telegram": {"enabled": choices.telegram_sync},
            "gmail": {"enabled": choices.gmail_sync},
            "github": {"enabled": choices.github_sync},
            # The events source reads with gh on this machine: it follows the
            # GitHub switch while this machine polls GitHub, and stays off
            # while the channel gateway does.
            "github_events": {
                "enabled": choices.github_sync and choices.github_mode != "hosted",
            },
            # Disabled by default — requires an explicit list of repos to watch.
            "github_repos": {"enabled": False, "repos": []},
        }
        # Which sources to sync is shared policy; *whose* mailboxes is
        # not. These are personal addresses in a file the docs tell you to
        # commit, and they are per-person rather than per-team.
        machine.setdefault("sync", {})["gmail"] = {
            "accounts": choices.gmail_accounts
        }
    # The web Channels step states the switch outright, in either mode.
    if choices.telegram_enabled is not None:
        machine.setdefault("telegram", {})["enabled"] = bool(choices.telegram_enabled)

    # Provider and region are shared; only the AWS profile is a local
    # credential handle. While the whole block was machine-local, a locked
    # box never read it and fell back to the declared default, becoming an
    # `anthropic` instance and then failing for a missing API key that lived
    # in config.local.yaml, which lockdown also ignores.
    portable["provider"] = {"type": choices.provider_type}
    if choices.aws_profile:
        machine["provider"] = {"aws_profile": choices.aws_profile}
    if choices.provider_type == "bedrock":
        portable["provider"]["aws_region"] = choices.aws_region
        # The prefix is geography-scoped (us./eu./apac.) and must match the
        # configured region or every call 400s. Since the region is now in
        # the tracked layer, these belong there too. Every default is an
        # undated id, and Bedrock names an undated model `<geo>.anthropic.<id>`
        # with no version suffix. A dated id (`...-20251001`) needs one, such
        # as `-v1:0`.
        geo = bedrock_geo_prefix(choices.aws_region)
        for section, key, value in (
            ("agent", "model", f"{geo}.anthropic.{DEFAULT_BEDROCK_MODEL}"),
            ("agent", "cron_model", f"{geo}.anthropic.{DEFAULT_BEDROCK_SONNET_MODEL}"),
            ("agent", "title_model", f"{geo}.anthropic.{DEFAULT_TITLE_MODEL}"),
            ("memory", "recall_model", f"{geo}.anthropic.{DEFAULT_BEDROCK_SONNET_MODEL}"),
            ("memory", "memorize_model", f"{geo}.anthropic.{DEFAULT_BEDROCK_SONNET_MODEL}"),
            ("memory", "fast_model", f"{geo}.anthropic.{DEFAULT_FAST_MODEL}"),
        ):
            portable[section][key] = value
    else:
        # Switching away from Bedrock. The non-prefixed model names in the
        # base dict above already overwrite the geo-prefixed ones, so only
        # the region needs deleting.
        shadowed.append("provider.aws_region")

    # The model picker's answer, applied after the Bedrock block so a chosen
    # (already geo-prefixed) id is what lands rather than the installer's.
    # The cron model follows the pick: the person chose the model for this
    # instance's work, and a worker's work is mostly scheduled. A cheaper
    # cron model is an edit of agent.cron_model afterwards.
    if choices.agent_model:
        portable["agent"]["model"] = choices.agent_model
        portable["agent"]["cron_model"] = choices.agent_model
    if choices.agent_effort:
        portable["agent"]["effort"] = choices.agent_effort

    # Slack: the switch is this box's, the grants are shared policy.
    if choices.slack_enabled is not None:
        machine["slack"] = {"enabled": bool(choices.slack_enabled)}
    slack_portable: dict[str, Any] = {}
    if choices.slack_allow_users is not None:
        slack_portable["allow_users"] = list(choices.slack_allow_users)
    if choices.slack_allow_direct_messages is not None:
        slack_portable["allow_direct_messages"] = bool(choices.slack_allow_direct_messages)
    if choices.slack_allow_channels is not None:
        slack_portable["allow_channels"] = list(choices.slack_allow_channels)
    if slack_portable:
        portable["slack"] = slack_portable

    if choices.use_proxy:
        # A local helper process on a local port.
        machine["proxy"] = {"enabled": True, "port": 8317}

    if choices.deployment == "docker":
        machine["docker"] = {
            "extra_mounts": [],  # e.g. ["~/code:/code", "~/projects:/projects"]
        }

    return machine, portable, shadowed


def build_config_local(choices: SetupChoices) -> dict[str, Any]:
    """The secrets ``config.local.yaml`` carries, from this run's answers.

    Everything except ``auth``: the signing secret is generated by
    :func:`write_config_local_yaml` (a fresh install) and must never be
    regenerated afterwards, since every live session is signed with the one
    already on disk.
    """
    local: dict[str, Any] = {}

    if choices.anthropic_api_key:
        local["anthropic_api_key"] = choices.anthropic_api_key

    if choices.claude_oauth_token:
        local["claude_oauth_token"] = choices.claude_oauth_token

    if choices.github_token:
        local["github_token"] = choices.github_token

    if choices.openai_api_key:
        local["openai_api_key"] = choices.openai_api_key

    if choices.telegram_bot_token:
        local["telegram"] = {
            "bot_token": choices.telegram_bot_token,
        }
        if choices.telegram_allowed_users:
            local["telegram"]["allowed_users"] = list(
                choices.telegram_allowed_users
            )

    if choices.slack_bot_token or choices.slack_app_token:
        slack: dict[str, Any] = {}
        if choices.slack_bot_token:
            slack["bot_token"] = choices.slack_bot_token
        if choices.slack_app_token:
            slack["app_token"] = choices.slack_app_token
        local["slack"] = slack

    # Sync credentials (secrets — go in local config).
    #
    # Keyed off the credential, not off the switch. Whether the source is
    # *enabled* is a separate value in a separate layer, and dropping a
    # credential because the switch is off means somebody who supplies one
    # before turning the source on is told it was saved and finds nothing
    # there. `nerve init` never collects one without the switch, so its output
    # is unchanged — the goldens say so.
    if choices.telegram_api_id:
        local.setdefault("sync", {})["telegram"] = {
            "api_id": choices.telegram_api_id,
            "api_hash": choices.telegram_api_hash,
        }
    elif choices.telegram_api_hash:
        # A hash supplied before its id (the web step saves the two fields
        # independently): kept, so the person is not told it was saved and
        # finds nothing there. `nerve init` never collects one alone.
        local.setdefault("sync", {})["telegram"] = {"api_hash": choices.telegram_api_hash}

    return local


def write_config_yaml(choices: SetupChoices, config_dir: Path) -> Path:
    """Write the machine-local base config.yaml.

    Published atomically (temporary beside the destination, then renamed), so
    a failure part way never leaves a truncated ``config.yaml`` — the bytes
    are the same as before; only the way they land changed.
    """
    machine, _portable, _shadowed = build_config_layers(choices)
    config_path = config_dir / "config.yaml"
    # encoding is pinned on every config read and write in this module, to
    # match nerve.config, which pins it on the way in. Under an ASCII default
    # encoding an unpinned open() raises on the em-dash in these headers, at
    # the first write, before any user value is involved. A user value cannot
    # trigger it: safe_dump escapes non-ASCII to \xNN, so the dumped body is
    # always ASCII.
    publish_text(
        config_path,
        CONFIG_YAML_HEADER
        + yaml.safe_dump(machine, default_flow_style=False, sort_keys=False),
    )
    return config_path


@dataclass(frozen=True)
class SettingsOutcome:
    """What a write to the tracked ``settings.yaml`` did.

    Returned rather than printed: the installer renders it at a terminal and
    the web wizard puts it in a response. ``status`` is one of ``written``,
    ``unchanged``, ``invalid_yaml`` or ``not_a_mapping`` — the last two mean
    the file was left exactly as it was.
    """

    status: str
    path: Path
    added: tuple[str, ...] = ()
    changed: tuple[str, ...] = ()
    removed: tuple[str, ...] = ()
    # A file that already had comments below the generated header: safe_dump
    # cannot round-trip them, and this file is meant to be read by other
    # people in a pull request.
    comments_lost: bool = False
    detail: str = ""

    @property
    def wrote(self) -> bool:
        return self.status == "written"


def _unasked_defaults(portable: dict[str, Any]) -> dict[str, Any]:
    """The leaves of a generated tracked layer that setup asks nobody about,
    by dotted path: the ``agent`` and ``sessions`` sections and the memory
    models. (The model and the effort are among them until somebody picks
    one on the setup page.)"""
    found: dict[str, Any] = {}
    for section in ("agent", "sessions"):
        for key, value in portable[section].items():
            found[f"{section}.{key}"] = value
    for key in ("recall_model", "memorize_model", "fast_model", "embed_model"):
        found[f"memory.{key}"] = portable["memory"][key]
    return found


# The settings that name a model by the provider's own id: Bedrock names a
# model ``<geo>.anthropic.<id>`` (``anthropic.<id>`` without an inference
# profile), every other provider by its catalogue id (``claude-...``).
BEDROCK_MODEL_PATHS = (
    "agent.model", "agent.cron_model", "agent.title_model",
    "memory.recall_model", "memory.memorize_model", "memory.fast_model",
)
_BEDROCK_MODEL_ID = re.compile(r"^(?:([a-z][a-z0-9-]*)\.)?anthropic\.")
# The geographies that bedrock_geo_prefix tells from a region.
_BEDROCK_GEOGRAPHIES = ("us", "eu", "apac")


def _model_fits(model: Any, choices: SetupChoices) -> bool:
    """Whether ``model`` is an id of the kind that the provider of
    ``choices`` takes.

    Off Bedrock every id is but Bedrock's. On Bedrock a catalogue id is not,
    nor is an id of ``us``, ``eu`` or ``apac`` that is not the geography of
    the region. Whatever tells neither is: ``global``, a geography that
    bedrock_geo_prefix does not tell from a region, an id without one, an
    ARN, a reference to a variable that is not set. Nothing here knows
    better than whoever wrote it.
    """
    if not isinstance(model, str):
        return False
    if "${" in model:
        model = _interpolate_str(model, [])
    model = model.strip()
    if not model:
        return False
    found = _BEDROCK_MODEL_ID.match(model)
    if choices.provider_type != "bedrock":
        return not found
    if not found:
        return not model.startswith("claude-")
    geo = found.group(1)
    return geo not in _BEDROCK_GEOGRAPHIES or geo == bedrock_geo_prefix(choices.aws_region)


def _locked(settings: Mapping[str, Any]) -> bool:
    """Whether the instance of these tracked settings is locked, as the
    loader decides it. A flag that cannot be read counts as locked: the
    loader takes nothing from the defaults file then either."""
    try:
        return lockdown_anchor() or _as_lockdown(settings.get("lockdown"))
    except ConfigError:
        return True


def _settings_leaves(settings_path: Path) -> dict[str, Any]:
    """The leaves of a settings file by dotted path; none when the file is
    missing, cannot be read or is not a mapping."""
    try:
        data: Any = yaml.safe_load(settings_path.read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError):
        return {}
    return leaf_paths(data) if isinstance(data, dict) else {}


def write_workspace_settings(
    choices: SetupChoices, *, provided: Mapping[str, Any] | None = None,
) -> SettingsOutcome:
    """Write the portable half into ``<workspace>/config/settings.yaml``.

    Ownership model: the wizard owns the keys it generates and rewrites
    them from this run's answers, exactly as it does for config.yaml.
    Anything else in the file -- a team policy key, a hand-tuned setting
    the wizard never emits -- is preserved untouched.

    The alternative ("existing always wins") sounds safer for a file that
    may be shared through git, but it means re-running init after changing
    an answer silently does nothing: the wizard prompts for a timezone,
    prints a tick, and discards the answer because the key already exists.
    Overwriting is recoverable -- there is a .bak, and the file is in a
    repo where the diff is visible before anyone commits it.

    A GitHub mode the choices leave open is the one this file states: it is
    the layer of ``sync.github.mode`` that the installer keeps, since it
    rewrites config.yaml without one.

    ``provided`` holds the settings that the instance's defaults file states,
    with their values (:func:`nerve.config.defaults_layer_leaves`). The
    installer writes no default of its own for one of them: the value would
    outrank the file and stay when the file moves. A model or an effort that
    somebody picked is written all the same. So is the installer's own model
    id where the one that would be in force without it is of the wrong kind
    for the provider of this install (:func:`_model_fits`): the one this
    file holds already, as an earlier install on another provider leaves it,
    or, on Bedrock, the defaults file's.
    """
    settings_path = workspace_settings_file(workspace_dir(choices))
    if choices.github_mode is None:
        choices = dataclasses.replace(choices, github_mode=settings_github_mode(settings_path))
    _machine, portable, shadowed = build_config_layers(choices)
    updates = leaf_paths(portable)
    picked: set[str] = set()
    if choices.agent_model:
        picked.update(("agent.model", "agent.cron_model"))
    if choices.agent_effort:
        picked.add("agent.effort")
    held = _settings_leaves(settings_path)
    # A locked instance does not read the defaults file: it states nothing.
    stated = {} if _locked(held) else (provided or {})
    on_bedrock = choices.provider_type == "bedrock"

    def wrong_kind(path: str) -> bool:
        if path in held:
            return not _model_fits(held[path], choices)
        # Off Bedrock the file's own id is not judged: an LLM gateway in
        # front of the provider may take names of any shape.
        return on_bedrock and not _model_fits(stated[path], choices)

    for path in _unasked_defaults(portable):
        if path not in stated or path in picked:
            continue
        if path in BEDROCK_MODEL_PATHS and wrong_kind(path):
            continue
        updates.pop(path, None)
    return _merge_settings(settings_path, updates, shadowed)


def settings_github_mode(settings_path: Path) -> str:
    """The ``sync.github.mode`` that a settings file states, read as the
    loader reads it: ``poll`` when the file, the key or a known value is
    missing."""
    try:
        section: Any = yaml.safe_load(settings_path.read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError):
        return "poll"
    for key in ("sync", "github"):
        section = section.get(key) if isinstance(section, dict) else None
    mode = section.get("mode") if isinstance(section, dict) else None
    mode = str(mode or "poll").strip().lower()
    return mode if mode in GITHUB_SYNC_MODES else "poll"


def merge_settings_paths(
    workspace: Path, updates: dict[str, Any], shadowed: list[str] | None = None,
) -> SettingsOutcome:
    """Merge selected dotted paths into the tracked settings file.

    What the web wizard writes, and the reason it is a different entry point
    from :func:`write_workspace_settings`: a wizard step owns a handful of
    keys (a timezone, which sources sync), while the installer owns the whole
    generated set. Rewriting all of them from a step's partial answers would
    reset an established install's models and memory categories to the
    installer's defaults.
    """
    return _merge_settings(
        workspace_settings_file(workspace), dict(updates), list(shadowed or []),
    )


def merge_settings_defaults(
    workspace: Path, leaf_values: dict[str, Any], *, provided: Collection[str] = (),
) -> SettingsOutcome:
    """Fill the given dotted paths into the tracked settings only where absent.

    The Mode step's writer: a terminal-configured install, or one whose
    settings arrived from a config repository, keeps every value it already
    states. Only the leaves that are missing are added.

    ``provided`` names the settings that the instance's defaults file states
    (:func:`nerve.config.defaults_layer_paths`). They are not filled in: the
    file answers for them, and a value written here would outrank it.
    """
    settings_path = workspace_settings_file(workspace)
    existing: dict[str, Any] = {}
    if settings_path.exists():
        try:
            loaded = yaml.safe_load(settings_path.read_text(encoding="utf-8"))
        except yaml.YAMLError as e:
            return SettingsOutcome(status="invalid_yaml", path=settings_path, detail=str(e))
        if loaded is not None and not isinstance(loaded, dict):
            return SettingsOutcome(status="not_a_mapping", path=settings_path)
        existing = loaded or {}
    present = leaf_paths(existing)
    # A present *section* also counts: ``agent: {}`` written by hand is a
    # statement, and filling leaves under it is the one case where a
    # missing leaf is wanted. Only whole-leaf absence is filled.
    missing = {
        path: value for path, value in leaf_values.items()
        if path not in present and path not in provided
    }
    if not missing:
        return SettingsOutcome(status="unchanged", path=settings_path)
    return _merge_settings(settings_path, missing, [])


def settings_problem(workspace: Path) -> str:
    """Why the tracked settings file could not be merged into, or ``""``.

    Asked *before* a step writes anything, so a request that touches more than
    one file does not publish the first and then discover the second is
    unusable — which answers with an error for work that half happened.
    """
    path = workspace_settings_file(workspace)
    if not path.exists():
        return ""
    try:
        loaded = yaml.safe_load(path.read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError) as e:
        return f"it is not valid YAML: {e}"
    if loaded is not None and not isinstance(loaded, dict):
        return "it is not a mapping"
    return ""


def _merge_settings(
    settings_path: Path, updates: dict[str, Any], shadowed: list[str],
) -> SettingsOutcome:
    settings_path.parent.mkdir(parents=True, exist_ok=True)

    raw = ""
    existing: dict[str, Any] = {}
    if settings_path.exists():
        raw = settings_path.read_text(encoding="utf-8")
        try:
            loaded = yaml.safe_load(raw)
        except yaml.YAMLError as e:
            return SettingsOutcome(
                status="invalid_yaml", path=settings_path, detail=str(e),
            )
        if loaded is not None and not isinstance(loaded, dict):
            return SettingsOutcome(status="not_a_mapping", path=settings_path)
        existing = loaded or {}

    merged = copy.deepcopy(existing)
    # Diff against the file as it was on disk, not against `merged` while
    # it is being mutated. The two are equivalent -- no portable leaf path
    # is a prefix of another, so a set_leaf can only touch descendants of
    # its own path -- but flattening once says what is meant and drops the
    # per-key re-walk.
    before_paths = leaf_paths(existing)
    added, changed, removed = [], [], []
    for path, value in updates.items():
        before = before_paths.get(path, _MISSING)
        if before is _MISSING:
            added.append(path)
        elif before != value:
            changed.append(f"{path}: {before!r} → {value!r}")
        set_leaf(merged, path, value)
    for path in shadowed:
        if del_leaf(merged, path):
            removed.append(path)

    if merged == existing:
        return SettingsOutcome(status="unchanged", path=settings_path)

    comments_lost = bool(existing) and any(
        line.lstrip().startswith("#")
        for line in raw.splitlines()[_SETTINGS_HEADER_LINES:]
    )

    # Rendered in full, then published by rename. Dumping straight into the
    # destination truncates it first, so a failure part way through — a dump
    # that raises on an unserialisable value, a full disk — leaves the tracked
    # settings of a working install as however much of the new file got
    # written. That file is the one an operator shares through git and the one
    # the mandatory restart reads.
    publish_text(settings_path, _SETTINGS_HEADER + yaml.safe_dump(
        merged, default_flow_style=False, sort_keys=False,
    ))

    return SettingsOutcome(
        status="written",
        path=settings_path,
        added=tuple(added),
        changed=tuple(changed),
        removed=tuple(removed),
        comments_lost=comments_lost,
    )


def write_config_local_yaml(choices: SetupChoices, config_dir: Path) -> Path:
    """Write config.local.yaml with secrets.

    Raises :class:`nerve.paths.InsecureFileError` — with nothing written — if
    the file cannot be created owner-only. The caller turns that into its own
    failure; the installer exits non-zero.
    """
    local = build_config_local(choices)

    # Auth: JWT secret + optional password hash
    auth: dict[str, str] = {
        "jwt_secret": secrets.token_hex(32),
    }
    if choices.password:
        import bcrypt
        hashed = bcrypt.hashpw(
            choices.password.encode("utf-8"),
            bcrypt.gensalt(),
        ).decode("utf-8")
        auth["password_hash"] = hashed
    local["auth"] = auth

    # The file holds the signing secret, the password hash and the API keys,
    # so it is created owner-only. If the filesystem cannot keep it private,
    # nothing is written and setup stops.
    local_path = config_dir / "config.local.yaml"
    paths.write_private_text(
        local_path,
        _CONFIG_LOCAL_HEADER
        + yaml.safe_dump(local, default_flow_style=False, sort_keys=False),
    )
    return local_path


def leading_comment(text: str) -> str:
    """The comment block a machine-local config file opens with.

    ``safe_dump`` cannot round-trip comments, so a read-modify-write would
    otherwise drop the header explaining what the file is for.
    """
    kept: list[str] = []
    for line in text.splitlines(keepends=True):
        if line.strip() and not line.lstrip().startswith("#"):
            break
        kept.append(line)
    return "".join(kept)


def _merged_yaml(path: Path, updates: dict[str, Any], header: str) -> str:
    """The text a merge produces: what is on disk, with these paths set.

    Shared by both writers below, so "what the merge means" is decided once
    and only "how privately it is published" differs between them.
    """
    original = path.read_text(encoding="utf-8") if path.exists() else ""
    data: dict[str, Any] = {}
    if original.strip():
        loaded = yaml.safe_load(original)
        if loaded is not None and not isinstance(loaded, dict):
            raise ValueError(f"{path} is not a mapping; refusing to rewrite it")
        data = loaded or {}

    for dotted, value in updates.items():
        if value is None:
            del_leaf(data, dotted)
        else:
            set_leaf(data, dotted, value)

    opening = leading_comment(original) if original else header
    return opening + yaml.safe_dump(data, default_flow_style=False, sort_keys=False)


def publish_text(path: Path, text: str) -> None:
    """Write ``text`` to ``path`` atomically, keeping its mode and owner.

    Temporary beside the destination, then renamed over it: a reader never
    sees half a file, and a writer that dies half way leaves the previous
    version rather than a truncated one. The destination's mode and owner are
    carried onto the temporary *before* the rename, so a container running as
    root over a bind mount does not leave the host's own user locked out of a
    file it has to read.

    For files that carry no credential. :func:`nerve.paths.write_private_text`
    is the one for files that do: it forces ``0600`` and refuses rather than
    writing something other users could read.
    """
    path = Path(path)
    existing_stat = path.stat() if path.exists() else None
    tmp = path.with_name(path.name + ".tmp")
    tmp.unlink(missing_ok=True)
    fd = os.open(
        tmp,
        os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0),
        # Created narrow and widened to the destination's own mode below, so
        # the window in between is never *wider* than what the file ends at.
        0o600,
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8", closefd=False) as handle:
            handle.write(text)
            handle.flush()
            os.fsync(handle.fileno())
        if existing_stat is not None:
            os.fchmod(fd, stat.S_IMODE(existing_stat.st_mode))
            if hasattr(os, "fchown") and os.getuid() == 0:
                # Only root can give a file away, and only root is in the
                # position that needs to: the container writing a file the
                # host's non-root user owns.
                try:
                    os.fchown(fd, existing_stat.st_uid, existing_stat.st_gid)
                except OSError:  # pragma: no cover - best effort
                    pass
        else:
            os.fchmod(fd, 0o644 & ~_current_umask())
        os.replace(tmp, path)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise
    finally:
        os.close(fd)


def merge_machine_paths(
    path: Path, updates: dict[str, Any], *, header: str = "",
) -> None:
    """Merge dotted paths into a machine-local file that carries no secret.

    ``config.yaml`` holds this box's workspace path, its deployment style and
    which features are on — nothing anyone must not read, and the file an
    operator edits by hand. So it is republished **at the mode and ownership it
    already had**, not forced to ``0600``.

    That distinction is not cosmetic. In the Docker deployment the container
    runs as root over a bind-mounted checkout, so a wizard write that published
    a fresh root-owned ``0600`` inode would leave the host's own non-root
    ``nerve`` unable to read the file it needs to recognise a Docker install at
    all. Forced ``0600`` is for the file that holds credentials, and
    :func:`merge_private_paths` is where that lives.

    Atomic all the same: written to a temporary beside the destination and
    renamed over it, so a reader never sees half a file, and the destination's
    mode and owner are carried onto the temporary before the rename rather than
    applied to the published name afterwards.
    """
    publish_text(path, _merged_yaml(path, updates, header or CONFIG_YAML_HEADER))


def _current_umask() -> int:
    """The process umask, read without leaving it changed."""
    current = os.umask(0o022)
    os.umask(current)
    return current


def merge_private_paths(
    path: Path, updates: dict[str, Any], *, header: str = "",
) -> None:
    """Merge dotted paths into a machine-local file, owner-only.

    The read-modify-write the web wizard needs, and the only way it is allowed
    to touch ``config.local.yaml``: regenerating the file would mint a new
    ``auth.jwt_secret`` and sign every live session out — including the one
    the wizard is being driven from, which then cannot come back after the
    restart it ends with.

    ``updates`` maps dotted paths to values; a value of ``None`` removes the
    path. The file's leading comment block is preserved, everything else in
    it is left exactly as it was, and the write goes through
    :func:`nerve.paths.write_private_text`, which raises
    :class:`nerve.paths.InsecureFileError` with nothing written rather than
    leaving credentials in a file other users can read.

    ``header`` is used only when the file does not exist yet, so a file
    created here opens with the same explanation the installer's would.
    """
    paths.write_private_text(
        path, _merged_yaml(path, updates, header or _CONFIG_LOCAL_HEADER),
    )


@dataclass(frozen=True)
class CronOutcome:
    """What writing the cron files did.

    ``migrated_from`` is set when a legacy ``jobs.yaml`` was copied into the
    workspace instead of a blank scaffold being written — the one thing the
    caller has to tell the operator about.
    """

    system_file: Path
    jobs_file: Path
    migrated_from: Path | None = None


def _kept_limits(system_file: Path) -> dict[str, dict[str, Any]]:
    """The limits that the jobs of the current ``system.yaml`` carry
    (``mcp_only``, ``mcp_exclude``, ``tools_only``), by job id.

    The Cron page writes them into this file for a built-in job. A rewrite
    keeps them: without them the job would get every MCP server and tool back
    without a word. A file that cannot be read keeps nothing."""
    from nerve.cron.jobs import LIMIT_KEYS

    try:
        data = yaml.safe_load(system_file.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, yaml.YAMLError):
        return {}
    entries = data.get("jobs") if isinstance(data, dict) else None
    kept: dict[str, dict[str, Any]] = {}
    for entry in entries if isinstance(entries, list) else []:
        if not isinstance(entry, dict) or not isinstance(entry.get("id"), str):
            continue
        limits = {key: entry[key] for key in LIMIT_KEYS if key in entry}
        if limits:
            kept[entry["id"]] = limits
    return kept


def write_cron_jobs(choices: SetupChoices) -> CronOutcome:
    """Write system crons to system.yaml and scaffold jobs.yaml for user crons.

    The limits that the Cron page stored for a built-in job stay
    (:func:`_kept_limits`)."""
    jobs = build_cron_jobs(choices)

    # Cron config lives in the git-syncable workspace/config/cron subtree.
    # Via workspace_dir for the reason spelled out there: expanding only
    # `~` here sent a `workspace: ${VAR}` install's jobs to a literal
    # "./${VAR}/config/cron" beside the process CWD, where nothing loads
    # them, while settings.yaml landed correctly and the wizard reported
    # success.
    cron_dir = workspace_dir(choices) / "config" / "cron"
    cron_dir.mkdir(parents=True, exist_ok=True)
    (cron_dir / "gates").mkdir(parents=True, exist_ok=True)

    # Write system crons (managed by nerve init, safe to regenerate).
    # Published atomically: the scheduler loads this file, and a dump that
    # fails half way must leave the previous version rather than a truncated
    # one. Same bytes as before.
    system_file = cron_dir / "system.yaml"
    kept = _kept_limits(system_file)
    for job in jobs:
        job.update(kept.get(job["id"], {}))
    publish_text(
        system_file,
        _CRON_FILE_HEADER
        + yaml.safe_dump({"jobs": jobs}, default_flow_style=False, sort_keys=False),
    )

    # Create jobs.yaml scaffold if it doesn't exist. If this is an upgrade
    # from a legacy install, preserve the user's existing custom crons by
    # copying the legacy jobs.yaml rather than writing a blank placeholder
    # (a blank one here would shadow the legacy jobs — see _resolve_cron_dir).
    jobs_file = cron_dir / "jobs.yaml"
    migrated_from: Path | None = None
    if not jobs_file.exists():
        legacy_jobs = paths.cron_dir() / "jobs.yaml"
        if legacy_jobs.exists():
            shutil.copy2(legacy_jobs, jobs_file)
            migrated_from = legacy_jobs
        else:
            with open(jobs_file, "w", encoding="utf-8") as f:
                f.write("# Nerve — Custom Cron Jobs\n")
                f.write("# Add your own cron jobs here. Nerve will never overwrite this file.\n")
                f.write("# Format is the same as system.yaml — see it for examples.\n\n")
                f.write("jobs: []\n")

    return CronOutcome(
        system_file=system_file, jobs_file=jobs_file, migrated_from=migrated_from,
    )


def _cron_prompt(cron: dict[str, Any], memory_backend: str) -> str:
    """A built-in job's prompt; under Loom, worded for Loom's memory tools."""
    prompt = cron["prompt"]
    if memory_backend != "loom":
        return prompt
    from nerve.memory import loom_prompts

    if cron["id"] == "memory-maintenance":
        return loom_prompts.MAINTENANCE_PROMPT
    if cron["id"] == "inbox-processor":
        return loom_prompts.apply_edits(
            prompt, (loom_prompts.INBOX_MEMORIZE_EDIT,), name="the inbox-processor prompt",
        )
    return prompt


def _cron_description(cron: dict[str, Any], memory_backend: str) -> str:
    if memory_backend == "loom" and cron["id"] == "memory-maintenance":
        from nerve.memory import loom_prompts

        return loom_prompts.MAINTENANCE_DESCRIPTION
    return cron["description"]


# The built-in jobs that look after the agent's own work. Each waits for the
# agent to work (the default gates below). A run of one is no reason for
# another to run, so each gate leaves the other three out.
MAINTENANCE_CRON_IDS = (
    "memory-maintenance", "skill-extractor", "skill-reviser", "machine-maintenance",
)


def _other_maintenance_crons(job_id: str) -> list[str]:
    """The maintenance jobs besides *job_id*, whose own runs never count."""
    return [cron_id for cron_id in MAINTENANCE_CRON_IDS if cron_id != job_id]


# Run gates that a built-in job has without ``system.yaml`` stating them: the
# scheduler gives them to an entry of the job that has no ``run_if``
# (:func:`default_run_if`). Unlike the gates of inbox-processor and
# task-planner, they are not written into the file: not by setup, and not
# when the scheduler writes this release's values over what an earlier
# release wrote (:func:`rewrite_superseded_cron_values`).
#
# * A Nerve that predates a gate type refuses a job that names it, so a file
#   with the gate could not go back to the release before.
# * Given at the load, a gate reaches every install, and a later change to it
#   too: also an entry that was edited, and a file that is never written
#   again (lockdown, a workspace that is a git repository).
_DEFAULT_RUN_IF: dict[str, list[dict[str, Any]]] = {
    # Nothing to clean up while the agent has done nothing since the last
    # run. The prompt reviews the records of the day before the run, so what
    # the agent did shortly before a run is left to the next one: with the
    # overlap, the job runs at its next two times after the last activity.
    "memory-maintenance": [{
        "type": "agent_activity",
        "ignore_jobs": _other_maintenance_crons("memory-maintenance"),
        "overlap_hours": 24,
    }],
    # The job proposes a skill a run, for a person to decide on. While three
    # of its proposals wait for that decision it does not add a fourth. That
    # gate comes first, so that it is the reason a paused job shows: the one
    # the person can do something about.
    # Recent activity is all the job looks at: no run while there was none.
    "skill-extractor": [
        {"type": "plans_in_review", "below": 3},
        {
            "type": "agent_activity",
            "ignore_jobs": _other_maintenance_crons("skill-extractor"),
        },
    ],
    # The skills serve the agent's work, and what is out of date in them
    # shows there: no review while the agent has done nothing since the last
    # one.
    "skill-reviser": [{
        "type": "agent_activity",
        "ignore_jobs": _other_maintenance_crons("skill-reviser"),
    }],
    # What the job removes is what work leaves on the machine, and an agent
    # that has done nothing since the last run has left nothing more. The job
    # removes only what is old, and the gate has no overlap: an item that was
    # too new for the last run waits for the first run after the agent works
    # again.
    "machine-maintenance": [{
        "type": "agent_activity",
        "ignore_jobs": _other_maintenance_crons("machine-maintenance"),
    }],
}


def default_run_if(job_id: str, memory_backend: str) -> list[dict[str, Any]]:
    """The run gates of a built-in job whose ``system.yaml`` entry states
    none, as the caller's own copy; empty for a job that has no default.

    Under Loom, ``memory-maintenance`` checks the namespace as it is, not the
    records of one day, so its gate has no overlap. What reaches Loom after a
    check waits for the job's next run, after the agent has worked again.
    """
    specs = copy.deepcopy(_DEFAULT_RUN_IF.get(job_id, []))
    if memory_backend == "loom" and job_id == "memory-maintenance":
        for spec in specs:
            spec.pop("overlap_hours", None)
    return specs


def loom_wording_of_shipped_job(
    job_id: str, prompt: str, description: str,
) -> tuple[str, str] | None:
    """The Loom prompt and description of a built-in job whose prompt is the
    one Nerve writes for memU, as a ``system.yaml`` written before
    ``memory.backend`` became ``loom`` holds it; None for an edited prompt or
    a job with no Loom wording. Run under memU's prompt, ``memory-maintenance``
    would prune memories through Loom's tools."""
    shipped = next((c for c in (*CORE_CRONS, *PRODUCTIVITY_CRONS) if c["id"] == job_id), None)
    if shipped is None or prompt.strip() != shipped["prompt"].strip():
        return None
    loom_prompt = _cron_prompt(shipped, "loom")
    if loom_prompt == shipped["prompt"]:
        return None
    if description.strip() == str(shipped["description"]).strip():
        description = _cron_description(shipped, "loom")
    return loom_prompt, description


# What earlier releases shipped for a built-in job where this release ships
# something else, by job id and key. An entry of ``system.yaml`` that still
# has one of these values gets the current one
# (:func:`current_values_of_shipped_job`): the scheduler writes it into the
# file when it starts and when it reloads
# (:func:`rewrite_superseded_cron_values`), and loads the entry with it where
# the file is left as written. A value that is not listed here was edited,
# and is left alone; so is every entry in ``jobs.yaml``, which is the
# operator's file. Texts are compared without the whitespace around them.
#
# A change to the schedule, the description or the prompt of a built-in job
# needs the value it replaces here: without it, the installs that have that
# value keep it. tests/test_setup_writer.py records a digest of each current
# value and fails when one changes. The earlier texts are written out here,
# never taken from the catalogue: they stay what they were when it changes.
_SKILL_EXTRACTOR_STEPS_BEFORE_DAILY = (
    "You are a skill extraction agent. Identify repeated workflows from recent activity and propose new skills.\n\n"
    "1. Recall recent behavior patterns and events\n"
    "2. Check existing skills to avoid duplicates\n"
    "3. Look for repeated tool sequences, domain knowledge clusters, and reusable patterns\n"
    "4. For each candidate (max 2): create a task and propose a plan with the full SKILL.md\n\n"
    "If no candidates found, say so and stop.\n"
)
# The reviser's earlier prompt up to its last sentence.
_EARLIER_SKILL_REVISER_STEPS = (
    "You are a skill revision agent. Review existing skills and propose improvements.\n\n"
    "1. Load all skills and their content\n"
    "2. Check accuracy (outdated paths, commands, URLs)\n"
    "3. Check completeness (missing steps, known gotchas)\n"
    "4. Check quality (clear descriptions, good trigger phrases)\n"
    "5. For skills needing changes (max 3): create task + propose plan with updated SKILL.md\n\n"
    "If all skills look good, say so and stop.\n"
)
# What the planner's two earlier prompts share: what came before the first
# step, and what came between it and the last sentence.
_EARLIER_TASK_PLANNER_OPENING = (
    "You are a proactive planning agent. Your job is to find a task worth working on "
    "and produce an implementation plan.\n\n"
)
_EARLIER_TASK_PLANNER_STEPS = (
    "2. Use plan_list to see which tasks already have plans — skip those\n"
    "3. Pick ONE task and explore the relevant codebase\n"
    "4. Call plan_propose(task_id, content) with your plan\n\n"
    "If all tasks have plans or none are actionable, say so and stop.\n\n"
)
# The first Loom wording of memory-maintenance, which a system.yaml written
# under Loom holds. It names the tool loom_namespace_validate, which Loom's
# default tool list does not carry from Loom 1.2.0. Here it becomes the memU
# prompt, and under Loom the scheduler runs the Loom wording of that prompt
# (``_reword_for_loom`` in nerve.cron.service).
_FIRST_LOOM_MEMORY_MAINTENANCE = (
    "You are running a daily memory check on Loom. Work completely silently — do not output any text, only think.\n\n"
    "1. Call loom_namespace_validate for your home namespace (read-only). It reports errors and warnings, each with sample memory keys and a `detail` naming the operation that fixes it.\n"
    "2. For a finding on a key in your home namespace: fix it as its `detail` says when that is one of your Loom tools — a stale or wrong value with loom_memory_update under the same key, never a second copy.\n"
    "3. Leave conflicts to their owners (Loom's review queue) and everything in team or org namespaces alone: shared memories are read-only for you.\n"
    "4. Do not delete memories as cleanup: Loom merges duplicates itself, and a wrong fact is corrected, not deleted.\n"
    "5. Save nothing about this run. Notify only when a finding needs the human (an error that keeps coming back, a conflict you cannot judge), once, with the keys involved.\n"
)
# memory-maintenance before it trimmed MEMORY.md: memU's prompt, and the
# Loom wording that a system.yaml written under Loom holds.
_MEMORY_MAINTENANCE_BEFORE_HOT_BUDGET = (
    "You are running a daily memory maintenance job. Work completely silently — do not output any text, only think.\n\n"
    "Do the following:\n\n"
    "## Phase 1: Gather Yesterday's Data\n\n"
    "1. Use memory_records_by_date(date=yesterday, updated=true, limit=200) to get ALL records created or updated yesterday.\n"
    "2. Optionally: use conversation_history(date=yesterday) for additional event context.\n\n"
    "## Phase 2: Evaluate Each Record\n\n"
    "For each record from yesterday, evaluate and act:\n"
    "- **Exact duplicates**: Same fact already stored elsewhere → delete the worse copy\n"
    "- **Category-redundant**: Adds nothing beyond category summary → delete\n"
    "- **Stale/completed**: No longer true → delete\n"
    "- **Generic knowledge**: Textbook facts not personal to the user → delete\n"
    "- **Meta-noise**: Observations about the memory system itself → delete\n"
    "- **Improvable**: Poorly worded or could be more useful → update via memory_update\n\n"
    "## Phase 3: Category Review\n\n"
    "If yesterday's memories revealed new important context, check whether category summaries need updating.\n\n"
    "Rules:\n"
    "- Never delete entries about people, relationships, or preferences unless exact duplicates\n"
    "- Never delete actionable/pending items\n"
    "- Updating is better than deleting\n"
    "- When in doubt, keep the memory\n"
    "- Do NOT log or memorize anything about this maintenance run\n"
)
_LOOM_MEMORY_MAINTENANCE_BEFORE_HOT_BUDGET = (
    "You are running a daily memory check on Loom. Work completely silently — do not output any text, only think.\n\n"
    "1. Call loom_op with {\"op\": \"namespace.validate\"} for your home namespace (read-only). It reports errors and warnings, each with sample memory keys and a `detail` naming the operation that fixes it.\n"
    "2. For a finding on a key in your home namespace: fix it as its `detail` says when that is one of your Loom tools — a stale or wrong value with loom_memory_update under the same key, never a second copy.\n"
    "3. Leave conflicts to their owners (Loom's review queue) and everything in team or org namespaces alone: shared memories are read-only for you.\n"
    "4. Do not delete memories as cleanup: Loom merges duplicates itself, and a wrong fact is corrected, not deleted.\n"
    "5. Save nothing about this run. Notify only when a finding needs the human (an error that keeps coming back, a conflict you cannot judge), once, with the keys involved.\n"
)
_SUPERSEDED_CRON_VALUES: dict[str, dict[str, tuple[str, ...]]] = {
    "memory-maintenance": {
        "prompt": (
            _FIRST_LOOM_MEMORY_MAINTENANCE,
            _MEMORY_MAINTENANCE_BEFORE_HOT_BUDGET,
            _LOOM_MEMORY_MAINTENANCE_BEFORE_HOT_BUDGET,
        ),
    },
    "skill-extractor": {
        "schedule": ("0 */12 * * *",),
        "description": (
            "Every 12 hours, analyzes your recent activity to detect repeated workflows. "
            "When it finds a pattern, it proposes a reusable skill for your review.",
        ),
        "prompt": (
            # The first form.
            _SKILL_EXTRACTOR_STEPS_BEFORE_DAILY
            + "After proposing, use `notify` to alert the user.\n",
            # The second: plan_propose had begun to notify.
            _SKILL_EXTRACTOR_STEPS_BEFORE_DAILY
            + "plan_propose notifies the user with a link to each plan. "
            "Do not send another notification about it.\n",
        ),
    },
    # The schedule and the description of the two jobs below never changed.
    "skill-reviser": {
        "prompt": (
            # Until plan_propose began to notify.
            _EARLIER_SKILL_REVISER_STEPS
            + "After proposing, use `notify` to alert the user.\n",
        ),
    },
    "task-planner": {
        "prompt": (
            # The first form: every open task, and a notification of its own.
            _EARLIER_TASK_PLANNER_OPENING
            + "1. Use task_list to browse open tasks\n"
            + _EARLIER_TASK_PLANNER_STEPS
            + "After proposing a plan, use `notify` to alert the user.\n",
            # The second: only the tasks that are ready for work, and
            # plan_propose had begun to notify. It did not ask for a plan
            # summary yet.
            _EARLIER_TASK_PLANNER_OPENING
            + "1. Use task_list(status=\"pending\") to browse the tasks that are ready for work\n"
            + _EARLIER_TASK_PLANNER_STEPS
            + "plan_propose notifies the user with a link to the plan. "
            "Do not send another notification about it.\n",
        ),
    },
}


def current_values_of_shipped_job(job_id: str, **values: object) -> dict[str, str]:
    """What this release writes for the keys of a built-in job that still
    hold what an earlier release wrote: of the given ``schedule``,
    ``description`` and ``prompt``, the ones to replace, with their new
    values. Empty for a job that never changed, and for values that are
    current or were edited.

    Each key stands alone: an entry whose schedule was edited keeps it and
    still gets the current prompt. A value that is not text (a bare
    ``description:`` in the file is None) is nothing an earlier release
    wrote.
    """
    superseded = _SUPERSEDED_CRON_VALUES.get(job_id)
    if not superseded:
        return {}
    shipped = next(c for c in (*CORE_CRONS, *PRODUCTIVITY_CRONS) if c["id"] == job_id)
    return {
        key: str(shipped[key])
        for key, value in values.items()
        if isinstance(value, str)
        and value.strip() in {old.strip() for old in superseded.get(key, ())}
    }


def existing_memory_backend(config_dir: Path, workspace: Path | None = None) -> str:
    """The ``memory.backend`` an existing configuration names, else ``memu``:
    what ``nerve init`` words the templates, skills and jobs for when no
    ``--memory-backend`` says (that flag wins: a platform that switches the
    instance after its first ``nerve init`` passes it). Read from the
    configuration when one loads, else from the workspace's
    ``config/settings.yaml`` alone."""
    from nerve.config import MEMORY_BACKENDS, load_config

    try:
        if (Path(config_dir) / "config.yaml").exists():
            backend = load_config(Path(config_dir)).memory.backend
            return backend if backend in MEMORY_BACKENDS else "memu"
    except Exception as e:  # noqa: BLE001 — setup goes on with the default
        logging.getLogger(__name__).warning("Could not read memory.backend from %s: %s", config_dir, e)
    if workspace is not None:
        try:
            raw = yaml.safe_load(workspace_settings_file(Path(workspace)).read_text(encoding="utf-8"))
        except (OSError, yaml.YAMLError):
            raw = None
        memory = raw.get("memory") if isinstance(raw, dict) else None
        backend = str(memory.get("backend") or "").strip().lower() if isinstance(memory, dict) else ""
        if backend in MEMORY_BACKENDS:
            return backend
    return "memu"


def build_cron_jobs(choices: SetupChoices) -> list[dict[str, Any]]:
    """The ``system.yaml`` job list this install's answers produce."""
    jobs: list[dict[str, Any]] = []

    # Core crons (always enabled)
    for cron in CORE_CRONS:
        jobs.append({
            "id": cron["id"],
            "schedule": cron["schedule"],
            "prompt": _cron_prompt(cron, choices.memory_backend),
            "description": _cron_description(cron, choices.memory_backend),
            "model": cron.get("model", ""),
            "session_mode": cron.get("session_mode", "isolated"),
            "enabled": True,
        })

    if choices.mode == "personal":
        # Productivity crons (personal mode)
        for cron in PRODUCTIVITY_CRONS:
            enabled = cron["id"] in choices.enabled_crons
            job: dict[str, Any] = {
                "id": cron["id"],
                "schedule": cron["schedule"],
                "prompt": _cron_prompt(cron, choices.memory_backend),
                "description": cron["description"],
                "model": cron.get("model", ""),
                "session_mode": cron.get("session_mode", "isolated"),
                "enabled": enabled,
            }
            if cron.get("context_rotate_hours"):
                job["context_rotate_hours"] = cron["context_rotate_hours"]
            if cron.get("reminder_mode"):
                job["reminder_mode"] = cron["reminder_mode"]
            if cron.get("run_if"):
                job["run_if"] = cron["run_if"]
            jobs.append(job)
    elif choices.mode == "worker":
        # Workers get skill crons — they create skills during onboarding
        # and those skills should be maintained automatically. task-planner
        # is catalogued too but on only when chosen (DEFAULT_CRONS leaves it
        # to the onboarding conversation); other jobs are added during onboarding.
        for cron in PRODUCTIVITY_CRONS:
            if cron["id"] not in _WORKER_CRONS:
                continue
            enabled = cron["id"] in choices.enabled_crons
            job = {
                "id": cron["id"],
                "schedule": cron["schedule"],
                "prompt": _cron_prompt(cron, choices.memory_backend),
                "description": cron["description"],
                "model": cron.get("model", ""),
                "session_mode": cron.get("session_mode", "isolated"),
                "enabled": enabled,
            }
            if cron.get("context_rotate_hours"):
                job["context_rotate_hours"] = cron["context_rotate_hours"]
            if cron.get("reminder_mode"):
                job["reminder_mode"] = cron["reminder_mode"]
            if cron.get("run_if"):
                job["run_if"] = cron["run_if"]
            jobs.append(job)

    return jobs


def optional_cron_ids_for(mode: str) -> tuple[str, ...]:
    """The optional cron ids a ``system.yaml`` written for ``mode`` carries."""
    if mode == "worker":
        return tuple(c["id"] for c in PRODUCTIVITY_CRONS if c["id"] in _WORKER_CRONS)
    return tuple(c["id"] for c in PRODUCTIVITY_CRONS)


# --- Turning the installer's optional crons on and off ------------------------
#
# The web wizard cannot regenerate ``system.yaml`` the way `nerve init` does:
# the job list depends on whether this is a personal or a worker install, and
# that is a wizard answer no running instance records. So the web path flips
# ``enabled`` on the jobs the installer already wrote and touches nothing else
# — which is also the only change a checklist step should be making to a file
# an operator may have edited.

_CRON_FILE_HEADER = (
    "# Nerve — System Cron Jobs\n"
    "# Managed by 'nerve init'. Safe to re-generate.\n"
    "# To add custom crons, use jobs.yaml instead.\n\n"
)

# Ids the wizard is allowed to toggle: the optional ones. The core crons are
# always on and are not offered (a checklist that can switch memory
# maintenance off is a settings editor).
OPTIONAL_CRON_IDS = tuple(cron["id"] for cron in PRODUCTIVITY_CRONS)


@dataclass(frozen=True)
class CronToggle:
    """One optional cron, as the checklist offers it."""

    id: str
    name: str
    description: str
    enabled: bool
    schedule: str = ""
    requires: str | None = None
    #: ``jobs.yaml`` has a job with this id, which replaces the ``system.yaml``
    #: job: ``enabled`` is that job's, and the checklist cannot change it.
    overridden: bool = False


@dataclass(frozen=True)
class CronToggleOutcome:
    status: str          # written | unchanged | missing | unreadable
    path: Path
    enabled: tuple[str, ...] = ()
    disabled: tuple[str, ...] = ()
    detail: str = ""


@dataclass(frozen=True)
class CronTogglePlan:
    """A cron change worked out in full, before anything is written.

    Every way this can fail — a missing file, YAML that does not parse, a
    document that is not a job list — is discovered here, so a caller can find
    out whether the change is possible *before* it publishes anything else.
    :meth:`publish` is the part that has no failure mode worth reporting
    separately: one atomic rename.
    """

    path: Path
    text: str | None
    enabled: tuple[str, ...] = ()
    disabled: tuple[str, ...] = ()
    problem: str = ""

    @property
    def ok(self) -> bool:
        return not self.problem

    @property
    def changes_anything(self) -> bool:
        return self.text is not None

    def publish(self) -> CronToggleOutcome:
        if self.problem:
            return CronToggleOutcome(
                status="missing" if self.problem == "missing" else "unreadable",
                path=self.path, detail=self.problem,
            )
        if self.text is None:
            return CronToggleOutcome(
                status="unchanged", path=self.path,
                enabled=self.enabled, disabled=self.disabled,
            )
        publish_text(self.path, self.text)
        return CronToggleOutcome(
            status="written", path=self.path,
            enabled=self.enabled, disabled=self.disabled,
        )


def system_cron_file(workspace: Path) -> Path:
    return Path(workspace) / "config" / "cron" / "system.yaml"


def _read_cron_file(path: Path) -> tuple[dict[str, Any] | None, str, str]:
    """``(document, raw_text, problem)`` for a cron file."""
    if not path.exists():
        return None, "", "missing"
    raw = path.read_text(encoding="utf-8")
    try:
        loaded = yaml.safe_load(raw)
    except yaml.YAMLError as e:
        return None, raw, f"unreadable: {e}"
    if loaded is not None and not isinstance(loaded, dict):
        return None, raw, "unreadable: not a mapping"
    document = loaded or {}
    if not isinstance(document.get("jobs"), list):
        return None, raw, "unreadable: no job list"
    return document, raw, ""


def _user_cron_jobs(workspace: Path) -> list[Any]:
    """The jobs of ``jobs.yaml`` beside ``system.yaml`` that the scheduler loads.

    Gates are built, as the scheduler builds them: a job whose gate does not
    build is left out, and the ``system.yaml`` job with its id runs instead.
    """
    from nerve.cron.jobs import load_jobs

    path = system_cron_file(workspace).parent / "jobs.yaml"
    return load_jobs(path) if path.exists() else []


def list_optional_crons(workspace: Path) -> list[CronToggle]:
    """The optional crons this install actually has, and whether each is on.

    ``enabled`` is the effective state, the one the scheduler runs: a job in
    ``jobs.yaml`` with the same id replaces the ``system.yaml`` job
    (:func:`nerve.cron.jobs.merge_jobs`).

    Empty when the file is missing or unreadable: the checklist then says the
    step has nothing to offer rather than inventing jobs that were never
    written.
    """
    document, _raw, problem = _read_cron_file(system_cron_file(workspace))
    if problem or document is None:
        return []
    present = {
        str(job.get("id")): bool(job.get("enabled"))
        for job in document["jobs"]
        if isinstance(job, dict) and job.get("id")
    }
    from nerve.cron.jobs import load_jobs, merge_jobs

    user = _user_cron_jobs(workspace)
    overridden = {job.id for job in user}
    effective = {job.id: job for job in merge_jobs(load_jobs(system_cron_file(workspace)), user)}
    known = {cron["id"]: cron for cron in PRODUCTIVITY_CRONS}
    return [
        CronToggle(
            id=cron_id,
            name=str(known[cron_id].get("display_name") or known[cron_id].get("name") or cron_id),
            description=str(known[cron_id].get("description") or ""),
            enabled=bool(effective[cron_id].enabled) if cron_id in effective else present[cron_id],
            schedule=str(known[cron_id].get("schedule") or ""),
            requires=known[cron_id].get("requires"),
            overridden=cron_id in overridden,
        )
        for cron_id in OPTIONAL_CRON_IDS
        if cron_id in present
    ]


def plan_optional_crons(workspace: Path, enabled_ids: set[str]) -> CronTogglePlan:
    """Work out the cron change without touching anything.

    Split from the publication so a caller writing to several places can find
    out that the cron file is unreadable *before* it writes the first of them
    — a step that reports failure after changing configuration is a step whose
    error message is wrong.
    """
    path = system_cron_file(workspace)
    document, raw, problem = _read_cron_file(system_cron_file(workspace))
    if problem or document is None:
        return CronTogglePlan(path=path, text=None, problem=problem or "unreadable")

    enabled, disabled = [], []
    changed = False
    # A job that ``jobs.yaml`` replaces keeps its ``system.yaml`` entry: a
    # change there would not change what runs.
    overridden = {job.id for job in _user_cron_jobs(workspace)}
    for job in document["jobs"]:
        if not isinstance(job, dict):
            continue
        job_id = str(job.get("id") or "")
        if job_id not in OPTIONAL_CRON_IDS or job_id in overridden:
            continue
        wanted = job_id in enabled_ids
        (enabled if wanted else disabled).append(job_id)
        if bool(job.get("enabled")) != wanted:
            job["enabled"] = wanted
            changed = True

    if not changed:
        return CronTogglePlan(
            path=path, text=None,
            enabled=tuple(enabled), disabled=tuple(disabled),
        )

    header = leading_comment(raw) or _CRON_FILE_HEADER
    body = yaml.safe_dump(document, default_flow_style=False, sort_keys=False)
    return CronTogglePlan(
        path=path, text=header + body,
        enabled=tuple(enabled), disabled=tuple(disabled),
    )


def set_optional_crons(workspace: Path, enabled_ids: set[str]) -> CronToggleOutcome:
    """Enable exactly ``enabled_ids`` among the optional crons; leave the rest.

    Idempotent, and re-enterable: it is the state of the list that is set, not
    a delta applied to it. Jobs the wizard does not own — the core crons, and
    anything an operator added — keep whatever they say. Plan and publish in
    one call, for a caller with nothing else to coordinate.
    """
    return plan_optional_crons(workspace, enabled_ids).publish()


# --- Turning one job on and off (the Cron page) --------------------------------
#
# For one job of any cron file, ``system.yaml`` or ``jobs.yaml``. A person
# writes ``jobs.yaml``, so the file is not dumped again (that loses comments
# and formatting): only the job's ``enabled:`` line changes, or one is added
# under its ``id:`` line. The result is parsed again, and it is written only
# if the job's ``enabled`` is the one difference from the file as it was.

#: ``CronTogglePlan.problem`` values of :func:`plan_cron_job_enabled`, beside
#: ``missing`` and ``unreadable: ...``.
CRON_FILE_HAND_EDITED = "hand-edited"
CRON_FILE_READ_ONLY = "read-only"
CRON_JOB_MISSING = "no such job"

# A job's ``id:`` line and ``enabled:`` line (``- id: x`` or ``id: x``), with
# what comes before the key; the ``- `` that starts a list item.
_ID_LINE = re.compile(r"""^(?P<lead>[ \t]*(?:-[ \t]+)?)id:[ \t]*(?P<q>["']?)(?P<id>[^#\r\n]*?)(?P=q)[ \t]*(?:#.*)?$""")
_ENABLED_LINE = re.compile(r"^(?P<lead>[ \t]*(?:-[ \t]+)?)enabled:(?P<value>[^#\r\n]*)(?P<comment>#.*)?$")
_ITEM_START = re.compile(r"^[ \t]*-[ \t]+")
#: The keys of a job that choose its MCP servers, and its other tools.
MCP_JOB_KEYS = ("mcp_only", "mcp_exclude")
TOOLS_JOB_KEYS = ("tools_only",)
#: The key of a job that turns off single tools of its MCP servers.
MCP_TOOLS_JOB_KEYS = ("mcp_tools_exclude",)


def _indent(line: str) -> int | None:
    """The indentation of a line with content; None for a blank or comment line."""
    stripped = line.lstrip(" ")
    return None if not stripped.strip() or stripped.startswith("#") else len(line) - len(stripped)


def _item_bounds(lines: list[str], i: int, column: int) -> tuple[int, int] | None:
    """``(first, end)`` lines of the list item whose keys are at ``column`` and
    which has line ``i``, or None when line ``i`` is in no such item."""
    start = i
    while not ((dash := _ITEM_START.match(lines[start])) and len(dash.group(0)) == column):
        start -= 1
        if start < 0:
            return None
        indent = _indent(lines[start])
        if indent is not None and indent < column - 2:
            return None
    end = start + 1
    while end < len(lines) and (_indent(lines[end]) is None or _indent(lines[end]) >= column):
        end += 1
    return start, end


def _enabled_edits(raw: str, job_id: str, enabled: bool) -> Iterator[str]:
    """Each text that ``raw`` becomes when the ``enabled:`` line of a list item
    with ``id: <job_id>`` is set, or added under the ``id:`` line.

    One text for each ``id:`` line that names the job; the caller keeps the
    first one that parses as intended. A layout this cannot read (a flow
    mapping, say) gives no text.
    """
    lines = raw.splitlines(keepends=True)
    value = "true" if enabled else "false"
    for i, line in enumerate(lines):
        match = _ID_LINE.match(line.rstrip("\r\n"))
        if not match or match["id"] != job_id:
            continue
        column = len(match["lead"])
        bounds = _item_bounds(lines, i, column)
        if bounds is None:
            continue
        edited = list(lines)
        for k in range(*bounds):
            found = _ENABLED_LINE.match(lines[k].rstrip("\r\n"))
            if found and len(found["lead"]) == column:
                old = found["value"]
                rest = old[len(old.rstrip()):] + (found["comment"] or "")
                eol = lines[k][len(lines[k].rstrip("\r\n")):]
                edited[k] = f"{found['lead']}enabled: {value}{rest}{eol}"
                break
        else:
            eol = line[len(line.rstrip("\r\n")):] or "\n"
            edited[i] = line.rstrip("\r\n") + eol
            edited.insert(i + 1, f"{' ' * column}enabled: {value}{eol}")
        yield "".join(edited)


def _read_cron_job(
    path: Path, job_id: str,
) -> tuple[dict[str, Any] | None, str, list[dict[str, Any]], str]:
    """``(document, raw_text, jobs, problem)``: the entries of ``document``
    with the id ``job_id``."""
    document, raw, problem = _read_cron_file(path)
    if problem or document is None:
        return None, raw, [], problem or "unreadable"
    jobs = [
        job for job in document["jobs"]
        if isinstance(job, dict) and str(job.get("id") or "") == job_id
    ]
    return document, raw, jobs, "" if jobs else CRON_JOB_MISSING


def _first_intended(
    path: Path, texts: Iterable[str], document: dict[str, Any],
) -> tuple[str | None, str]:
    """``(text, problem)``: the first of ``texts`` that parses as ``document``."""
    # publish_text writes a temporary file beside the file, then renames it.
    if not (os.access(path, os.W_OK) and os.access(path.parent, os.W_OK)):
        return None, CRON_FILE_READ_ONLY
    for text in texts:
        try:
            if yaml.safe_load(text) == document:
                return text, ""
        except yaml.YAMLError:
            continue
    return None, CRON_FILE_HAND_EDITED


def plan_cron_job_enabled(path: Path, job_id: str, enabled: bool) -> CronTogglePlan:
    """Set ``enabled`` of the job ``job_id`` in the cron file ``path``.

    Nothing is written: :meth:`CronTogglePlan.publish` does that. ``problem``
    is set for a file without the job, a file that cannot be written, and a
    file in which no edit of one line gives the intended change
    (``CRON_FILE_HAND_EDITED``).
    """
    document, raw, jobs, problem = _read_cron_job(path, job_id)
    if problem or document is None:
        return CronTogglePlan(path=path, text=None, problem=problem or "unreadable")
    names = {"enabled": (job_id,)} if enabled else {"disabled": (job_id,)}
    # A job without the key is enabled (CronJob.enabled defaults to True).
    if all(bool(job.get("enabled", True)) == enabled for job in jobs):
        return CronTogglePlan(path=path, text=None, **names)
    for job in jobs:
        job["enabled"] = enabled
    text, problem = _first_intended(path, _enabled_edits(raw, job_id, enabled), document)
    if problem:
        return CronTogglePlan(path=path, text=None, problem=problem)
    return CronTogglePlan(path=path, text=text, **names)


def _list_edits(
    raw: str, job_id: str, keys: tuple[str, ...], value: dict[str, Any],
) -> Iterator[str]:
    """Each text that ``raw`` becomes when the ``keys`` of a list item
    with ``id: <job_id>`` give way to ``value``, written under the ``id:``
    line. As :func:`_enabled_edits`, one text for each such ``id:`` line.
    """
    key_line = re.compile(rf"^[ \t]*(?:{'|'.join(keys)})[ \t]*:")
    lines = raw.splitlines(keepends=True)
    for i, line in enumerate(lines):
        match = _ID_LINE.match(line.rstrip("\r\n"))
        if not match or match["id"] != job_id:
            continue
        column = len(match["lead"])
        bounds = _item_bounds(lines, i, column)
        if bounds is None:
            continue
        eol = line[len(line.rstrip("\r\n")):] or "\n"
        edited: list[str] = []
        k = bounds[0]
        while k < bounds[1]:
            if k == i:
                edited.append(line.rstrip("\r\n") + eol)
                if value:
                    # The layout that the whole file has when Nerve writes it.
                    block = yaml.safe_dump(value, default_flow_style=False, allow_unicode=True)
                    edited += [f"{' ' * column}{entry}{eol}" for entry in block.splitlines()]
                k += 1
                continue
            if not (_indent(lines[k]) == column and key_line.match(lines[k])):
                edited.append(lines[k])
                k += 1
                continue
            # The key's line and the rest of its value: deeper lines, and the
            # items of a list that starts at the column of its key. Blank and
            # comment lines after the value stay.
            end = k = k + 1
            while k < bounds[1]:
                indent = _indent(lines[k])
                if indent is not None:
                    if indent < column or (indent == column and not _ITEM_START.match(lines[k])):
                        break
                    end = k + 1
                k += 1
            k = end
        yield "".join([*lines[:bounds[0]], *edited, *lines[bounds[1]:]])


def plan_cron_job_lists(
    path: Path, job_id: str, keys: tuple[str, ...], value: dict[str, Any],
) -> CronTogglePlan:
    """Give the job ``job_id`` in the cron file ``path`` the lists ``value`` in
    place of its ``keys`` (:data:`MCP_JOB_KEYS`, :data:`TOOLS_JOB_KEYS`), or
    the map of lists of :data:`MCP_TOOLS_JOB_KEYS`. An empty ``value`` only
    removes them.

    Nothing is written, and ``problem`` is as for :func:`plan_cron_job_enabled`.
    """
    document, raw, jobs, problem = _read_cron_job(path, job_id)
    if problem or document is None:
        return CronTogglePlan(path=path, text=None, problem=problem or "unreadable")
    if all({key: job[key] for key in keys if key in job} == value for job in jobs):
        return CronTogglePlan(path=path, text=None)
    for job in jobs:
        for key in keys:
            job.pop(key, None)
        job.update(value)
    text, problem = _first_intended(path, _list_edits(raw, job_id, keys, value), document)
    return CronTogglePlan(path=path, text=text, problem=problem)


# --- Writing this release's values over an earlier release's -------------------


def rewrite_superseded_cron_values(system_file: Path) -> dict[str, tuple[str, ...]]:
    """Write this release's values into a ``system.yaml`` that holds what
    earlier releases wrote for built-in jobs, so that the file shows what
    runs. Returns the keys that were written, by job id; empty when the file
    was left as it is.

    In every entry with an id, each of the schedule, the description and the
    inline prompt is replaced when it is what an earlier release wrote
    (:func:`current_values_of_shipped_job`). A value that was edited stays,
    and so does the inline prompt of a job that launches a workflow, which is
    never sent.

    The file is dumped again for this, which would lose comments and layout.
    So it is written only when it has none to lose: the text after the
    comment it opens with is exactly what Nerve writes for its content. A
    file that was edited by hand, and one that is read-only, are left as they
    are; the scheduler loads their jobs with this release's values all the
    same (``bring_up_to_date`` in ``nerve.cron.service``).

    The default gates and the Loom wording, which the scheduler also gives a
    built-in job, are not written: see ``_DEFAULT_RUN_IF`` and
    :func:`loom_wording_of_shipped_job`.
    """
    path = Path(system_file)
    try:
        # Not read_text: that would read other line endings as ``\n``.
        text = path.read_bytes().decode("utf-8")
    except (OSError, UnicodeDecodeError):
        return {}
    opening = leading_comment(text)
    body = text[len(opening):]
    try:
        document = yaml.safe_load(body)
    except yaml.YAMLError:
        return {}
    if not isinstance(document, dict) or not isinstance(document.get("jobs"), list):
        return {}
    if yaml.safe_dump(document, default_flow_style=False, sort_keys=False) != body:
        return {}
    if not os.access(path, os.W_OK):
        return {}

    written: dict[str, set[str]] = {}
    for entry in document["jobs"]:
        if not isinstance(entry, dict) or not isinstance(entry.get("id"), str):
            continue
        values = {"schedule": entry.get("schedule"), "description": entry.get("description")}
        if entry.get("workflow") is None:
            values["prompt"] = entry.get("prompt")
        current = current_values_of_shipped_job(entry["id"], **values)
        if current:
            entry.update(current)
            written.setdefault(entry["id"], set()).update(current)
    if not written:
        return {}
    publish_text(path, opening + yaml.safe_dump(document, default_flow_style=False, sort_keys=False))
    return {job_id: tuple(sorted(keys)) for job_id, keys in written.items()}


_WEEKDAYS = ("Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday")


def describe_cron(expr: str) -> str:
    """A short English rendering of the cron expressions the catalogue uses.

    ``*/N * * * *`` → "every N minutes"; ``0 */N * * *`` → "every N hours";
    ``0 H * * *`` → "daily at HH:00"; ``0 H * * D`` → "<weekday>s at HH:00";
    anything else is returned as it is.
    """
    parts = (expr or "").split()
    if len(parts) != 5:
        return expr
    minute, hour, dom, month, dow = parts
    if minute.startswith("*/") and hour == "*" and (dom, month, dow) == ("*", "*", "*"):
        return f"every {minute[2:]} minutes"
    if minute == "0" and hour.startswith("*/") and (dom, month, dow) == ("*", "*", "*"):
        return f"every {hour[2:]} hours"
    if minute == "0" and hour.isdigit() and (dom, month) == ("*", "*"):
        if dow == "*":
            return f"daily at {int(hour):02d}:00"
        if dow.isdigit() and 0 <= int(dow) <= 7:
            return f"{_WEEKDAYS[int(dow) % 7]}s at {int(hour):02d}:00"
    return expr


# --- What the workspace says about itself -------------------------------------

_PERSONAL_SOUL_HEADER = "# SOUL.md - Who You Are"
_WORKER_SOUL_HEADER = "# SOUL.md — Worker Identity"


def workspace_mode(workspace: Path) -> str | None:
    """``"personal"``, ``"worker"`` or ``None`` when no mode was chosen yet.

    Derived from the files, never stored: ``SOUL.md`` missing means no mode;
    its first line decides for untouched templates; the other template files
    break ties when somebody edited the header.
    """
    ws = Path(workspace)
    soul = ws / "SOUL.md"
    if not soul.exists():
        return None
    try:
        with soul.open(encoding="utf-8") as handle:
            first = handle.readline().strip()
    except OSError:
        first = ""
    if first == _WORKER_SOUL_HEADER:
        return "worker"
    if first == _PERSONAL_SOUL_HEADER:
        return "personal"
    if (ws / "IDENTITY.md").exists() or (ws / "USER.md").exists():
        return "personal"
    if (ws / "TASK.md").exists():
        return "worker"
    return "personal"


# --- The slim install (`nerve init` without the mode) -------------------------


@dataclass(frozen=True)
class SlimOutcome:
    """What the slim host-side install wrote."""

    files_written: tuple[str, ...]
    jwt_created: bool


def write_slim_install(
    choices: SetupChoices, config_dir: Path, *, host_workspace: Path | None = None,
) -> SlimOutcome:
    """Write the machine-local minimum and the mode-independent skeleton.

    Exactly what the browser cannot decide: where the files live, how the
    gateway listens, and the signing secret. **No** mode templates, **no**
    ``system.yaml``, **no** timezone/agent/memory defaults — the web Mode and
    About-you steps own those. Re-runnable: the merge writers leave every key
    they do not name alone, and ``config.local.yaml`` is written only when it
    does not exist yet, so a re-run never rotates ``auth.jwt_secret``.

    ``host_workspace`` is the Docker case: ``config.yaml`` records the
    container's workspace path, while the tracked settings and the skeleton
    are written under the host directory that is bind-mounted there.
    """
    config_dir = Path(config_dir)
    config_dir.mkdir(parents=True, exist_ok=True)
    workspace = Path(host_workspace) if host_workspace is not None else workspace_dir(choices)
    written: list[str] = []
    docker = choices.deployment == "docker"

    # W: directories, scaffold, bundled skills, cron gates dir.
    workspace.mkdir(parents=True, exist_ok=True)
    install_config_scaffold(workspace)
    install_bundled_skills(workspace, memory_backend=choices.memory_backend)
    (workspace / "config" / "cron" / "gates").mkdir(parents=True, exist_ok=True)

    # M: this box.
    machine: dict[str, Any] = {
        "workspace": str(choices.workspace_path),
        "deployment": choices.deployment,
        "telegram.enabled": False,
        "sync.gmail.accounts": [],
    }
    if docker:
        machine["docker.extra_mounts"] = []
        # On the host every `nerve` command loads config with the container
        # workspace path, cannot find the tracked settings and would fall back
        # to port 8900 — so the published port is stated here too. Inside the
        # container the config dir is the same bind-mounted file, so M and S
        # agree.
        machine["gateway.host"] = choices.gateway_host
        machine["gateway.port"] = int(choices.gateway_port)
    merge_machine_paths(config_dir / "config.yaml", machine, header=CONFIG_YAML_HEADER)
    written.append("config.yaml")

    # S: the deployment's shared shape, sources explicitly off.
    merge_settings_paths(workspace, {
        "gateway.host": choices.gateway_host,
        "gateway.port": int(choices.gateway_port),
        "sync.telegram.enabled": False,
        "sync.gmail.enabled": False,
        "sync.github.enabled": False,
        "sync.github_events.enabled": False,
        "sync.github_repos.enabled": False,
        "sync.github_repos.repos": [],
    })
    written.append("config/settings.yaml")

    # L: only if absent (the signing secret is generated once), otherwise
    # only the harvested docker credentials are merged in.
    local_path = config_dir / "config.local.yaml"
    secrets_only = SetupChoices(
        anthropic_api_key=choices.anthropic_api_key,
        claude_oauth_token=choices.claude_oauth_token,
        github_token=choices.github_token,
    )
    jwt_created = False
    if not local_path.exists():
        write_config_local_yaml(secrets_only, config_dir)
        jwt_created = True
        written.append("config.local.yaml")
    else:
        harvested = leaf_paths(build_config_local(secrets_only))
        if harvested:
            merge_private_paths(local_path, harvested)
            written.append("config.local.yaml")

    return SlimOutcome(files_written=tuple(written), jwt_created=jwt_created)


# --- The Mode step ------------------------------------------------------------


class ModeRefused(RuntimeError):
    """The Mode step cannot write under lockdown; the message says why."""


@dataclass(frozen=True)
class ModeOutcome:
    created: tuple[str, ...]
    task_written: bool
    settings_defaults_added: tuple[str, ...]
    cron_written: bool


# --- A worker's TASK.md -------------------------------------------------------
#
# The contract with ``nerve/templates/worker/TASK.md`` (and with the onboarding
# conversation, whose prompt restates it): line 1 is the ``# Task`` heading,
# line 2 the marker comment, and the operator's description sits under
# ``## Task description (as given)`` where the template has the token. The
# onboarding conversation fills the other sections in place, and
# ``onboarding_done`` deletes the marker line (:mod:`nerve.onboarding`). An
# install from before the onboarding state keeps "marker present" as
# "onboarding still pending".
_TASK_HEADER = "# Task\n"
TASK_ONBOARDING_MARKER = "<!-- nerve:onboarding pending"
TASK_DESCRIPTION_TOKEN = "{{TASK_DESCRIPTION}}"
TASK_DESCRIPTION_HEADING = "## Task description (as given)"

# MANIFEST entries the installers write themselves instead of copying: see
# :func:`apply_task_md`. Passed to :func:`initialize_workspace` as ``skip``.
WRITER_OWNED_TEMPLATES = ("TASK.md",)


def task_onboarding_pending(text: str) -> bool:
    """Whether a ``TASK.md`` body is still waiting for onboarding.

    The marker comment decides. Files written by older versions carry no
    marker: those are the raw ``# Task`` form until onboarding gave them a
    ``## Mission`` heading, and that rule is kept for them.
    """
    if TASK_ONBOARDING_MARKER in text:
        return True
    stripped = text.strip()
    return stripped.startswith(_TASK_HEADER.strip()) and "## Mission" not in stripped


def task_description_from(text: str) -> str | None:
    """The operator's description a not-yet-onboarded ``TASK.md`` carries.

    The section under ``## Task description (as given)`` up to the next ``##``
    heading; for the legacy raw form, everything after the ``# Task`` line.
    ``""`` when the file is pending but holds no description yet (the template
    token still in place). ``None`` once onboarding has completed the file.
    """
    if not task_onboarding_pending(text):
        return None
    lines = text.splitlines()
    for index, line in enumerate(lines):
        if line.strip() != TASK_DESCRIPTION_HEADING:
            continue
        body: list[str] = []
        for rest in lines[index + 1:]:
            if rest.startswith("## "):
                break
            body.append(rest)
        description = "\n".join(body).strip()
        return "" if description == TASK_DESCRIPTION_TOKEN else description
    stripped = text.strip()
    return stripped[len(_TASK_HEADER.strip()):].strip()


def render_task_md(task_description: str) -> str:
    """The worker ``TASK.md`` a fresh install gets: the template, description in place."""
    template = template_file("worker", "TASK.md").read_text(encoding="utf-8")
    if TASK_DESCRIPTION_TOKEN not in template or TASK_ONBOARDING_MARKER not in template:
        raise RuntimeError(
            "the worker TASK.md template lost its {{TASK_DESCRIPTION}} token or its "
            "onboarding marker; the installers and the onboarding check key on both"
        )
    return template.replace(TASK_DESCRIPTION_TOKEN, task_description.strip(), 1)


# --- What the operator chose at setup -----------------------------------------
#
# The Mode step's selection (:mod:`nerve.onboarding_catalog`) is written as the
# ``## Task description (as given)`` section: one comment line a program reads,
# then one line each for people, each left out when empty:
#
#     <!-- nerve:work review-prs, triage-issues -->
#     Work: Review pull requests; Triage issues
#     Also: <custom text>
#     Must know or never do: <rules>
#
# The comment line opens every selection, also one without items
# (``<!-- nerve:work -->``): it is what tells a selection from a free-text
# note (an older client, ``nerve init --terminal``, ``NERVE_TASK``), which
# stays a plain paragraph and reads back as ``custom``.
WORK_MARKER = "<!-- nerve:work"
_WORK_COMMENT = re.compile(r"^<!-- nerve:work(?:\s+(?P<ids>.*?))?\s*-->$")
_WORK_LINE = "Work:"
_ALSO_LINE = "Also:"
_RULES_LINE = "Must know or never do:"


def render_work_description(selection: WorkSelection) -> str:
    """The ``## Task description (as given)`` text for ``selection``.

    ``""`` when nothing was chosen; the note itself for a free-text
    selection. Items are written once each, in catalog order; an id the
    catalog does not know is left out.
    """
    custom, rules = selection.custom.strip(), selection.rules.strip()
    if selection.free_text:
        return custom
    items = in_catalog_order(selection.items)
    if not (items or custom or rules):
        return ""
    lines = [f"{WORK_MARKER} {', '.join(items)} -->" if items else f"{WORK_MARKER} -->"]
    if items:
        lines.append(f"{_WORK_LINE} " + "; ".join(WORK_ITEMS[i].label for i in items))
    if custom:
        lines.append(f"{_ALSO_LINE} {custom}")
    if rules:
        lines.append(f"{_RULES_LINE} {rules}")
    return "\n".join(lines)


def work_selection_from(text: str | None) -> WorkSelection:
    """The selection a ``## Task description (as given)`` text holds.

    ``text`` is :func:`task_description_from`'s result (``None`` and ``""``
    read as nothing chosen). The ids come from the comment line; the custom
    work and the rules from their lines, each running on until a line that
    opens a later one (the order is ``Work:``, ``Also:``, ``Must know or
    never do:``), so a custom text may hold lines of its own. The ``Work:``
    line is for people and is not read. An id the catalog does not know is
    dropped with a warning. A text without the comment line is a free-text
    note: all of it is ``custom``.
    """
    body = (text or "").strip()
    if not body:
        return WorkSelection()
    lines = body.splitlines()
    match = _WORK_COMMENT.match(lines[0].strip())
    if match is None:
        return WorkSelection(custom=body, free_text=True)
    ids = [part.strip() for part in (match.group("ids") or "").split(",") if part.strip()]
    for unknown in sorted({i for i in ids if i not in WORK_ITEMS}):
        logger.warning("TASK.md names the work item %r, which the catalog does not know; it is left out", unknown)
    order = (_WORK_LINE, _ALSO_LINE, _RULES_LINE)
    parts: dict[str, list[str]] = {_ALSO_LINE: [], _RULES_LINE: []}
    stage = -1
    current: list[str] | None = None
    for line in lines[1:]:
        opened = next((i for i, p in enumerate(order) if i > stage and line.startswith(p)), None)
        if opened is None:
            if current is not None:
                current.append(line)
            continue
        stage, prefix = opened, order[opened]
        current = parts.get(prefix)
        if current is not None:
            current.append(line[len(prefix):].lstrip())
    return WorkSelection(
        items=in_catalog_order(ids),
        custom="\n".join(parts[_ALSO_LINE]).strip(),
        rules="\n".join(parts[_RULES_LINE]).strip(),
    )


def _task_is_placeholder(path: Path) -> bool:
    """A ``TASK.md`` that onboarding has not completed (or none at all)."""
    if not path.exists():
        return True
    return task_onboarding_pending(path.read_text(encoding="utf-8"))


def apply_task_md(workspace: Path, task_description: str) -> bool:
    """Write a worker's ``TASK.md`` from the template while it is still pending.

    The one writer behind the web Mode step, ``nerve init --terminal`` and
    ``--non-interactive``, so the three paths produce the same file. Never
    over a file the onboarding conversation has completed (marker gone, or a
    legacy file with ``## Mission``). Without a description it writes only a
    missing file, with an empty description section that the onboarding
    conversation fills. Returns whether it wrote.
    """
    description = (task_description or "").strip()
    path = Path(workspace) / "TASK.md"
    if not _task_is_placeholder(path) or (not description and path.exists()):
        return False
    publish_text(path, render_task_md(description))
    return True


def apply_mode(
    workspace: Path,
    mode: str,
    task_description: str = "",
    *,
    in_container: bool = False,
    locked: bool = False,
    memory_backend: str = "memu",
    provided: Collection[str] = (),
    bedrock_region: str | None = None,
    models: Mapping[str, Any] | None = None,
) -> ModeOutcome:
    """Choose the mode: templates, ``TASK.md``, settings defaults, ``system.yaml``.

    Never overwrites: :func:`initialize_workspace` copies only missing
    templates, ``TASK.md`` is written (from its template, description in
    place — :func:`apply_task_md`) only while onboarding is still pending,
    settings leaves are filled only where absent, and ``system.yaml`` is
    written only when missing.

    Under ``locked`` the reviewed files (templates, settings, cron) are
    refused with :class:`ModeRefused` before anything is written; when the
    templates are already present the one remaining effect — a worker's
    ``TASK.md`` — is still applied, because ``TASK.md`` is runtime state the
    agent itself maintains.

    ``memory_backend`` is the instance's ``memory.backend``: under ``loom``
    the templates, the bundled skills and ``system.yaml`` name Loom's memory
    tools.

    ``provided`` names the settings that the instance's defaults file states:
    none of the defaults below is filled in for them
    (:func:`merge_settings_defaults`).

    ``bedrock_region`` is the AWS region of an instance that is on Bedrock
    when the step runs (its defaults file or a machine layer says so), else
    ``None``. Such an instance may never save the provider step, which is
    what writes Bedrock's model ids, so the defaults filled in here are
    Bedrock's. ``models`` then holds the model ids in force, by the dotted
    path of their setting: one that Bedrock is known to reject
    (:func:`_model_fits`) is not left to the defaults file.
    """
    if mode not in ("personal", "worker"):
        raise ValueError(f"mode must be personal or worker, got {mode!r}")
    ws = Path(workspace)

    if locked:
        if workspace_mode(ws) is None:
            raise ModeRefused(
                "Configuration is managed from the config repository on this "
                "instance; changes arrive by PR and sync. The mode is defined by "
                "the workspace templates (SOUL.md and friends), which are reviewed "
                "root files here — add them from the config repository."
            )
        task_written = mode == "worker" and apply_task_md(ws, task_description)
        return ModeOutcome(
            created=(), task_written=task_written,
            settings_defaults_added=(), cron_written=False,
        )

    ws.mkdir(parents=True, exist_ok=True)
    created = tuple(initialize_workspace(
        ws, mode, skip=WRITER_OWNED_TEMPLATES, memory_backend=memory_backend,
    ))
    install_bundled_skills(ws, memory_backend=memory_backend)
    install_config_scaffold(ws)

    task_written = mode == "worker" and apply_task_md(ws, task_description)

    if in_container:
        tools_md = ws / "TOOLS.md"
        if tools_md.exists():
            content = tools_md.read_text(encoding="utf-8")
            if "## Docker Environment" not in content:
                publish_text(tools_md, content + _DOCKER_TOOLS_SECTION)

    # Settings: the mode decides the memory categories (set, where absent) and
    # the quiet hours (a worker's are empty: none), and the rest of the
    # installer's defaults are filled only where absent. None of them is
    # filled for a setting the defaults file states (``provided``).
    categories = (
        _PERSONAL_MEMORY_CATEGORIES if mode == "personal" else _WORKER_MEMORY_CATEGORIES
    )
    choices = SetupChoices(mode=mode)
    left_to_the_file = set(provided)
    if bedrock_region is not None:
        choices = dataclasses.replace(choices, provider_type="bedrock", aws_region=bedrock_region)
        left_to_the_file -= {
            path for path, model in (models or {}).items()
            if path in BEDROCK_MODEL_PATHS and not _model_fits(model, choices)
        }
    _machine, portable, _shadowed = build_config_layers(choices)
    defaults: dict[str, Any] = {"memory.categories": categories}
    defaults.update(_unasked_defaults(portable))
    defaults["quiet_start"] = portable["quiet_start"]
    defaults["quiet_end"] = portable["quiet_end"]
    defaults["provider.type"] = portable["provider"]["type"]
    if mode == "personal":
        defaults["telegram.dm_policy"] = "pairing"
        defaults["telegram.stream_mode"] = "partial"
    outcome = merge_settings_defaults(ws, defaults, provided=left_to_the_file)
    added = tuple(outcome.added) if outcome.wrote else ()

    # Cron: the catalogue for this mode, with the default set on — only when
    # the file is not there yet; an operator-edited file is theirs.
    cron_written = False
    if not system_cron_file(ws).exists():
        write_cron_jobs(SetupChoices(
            mode=mode, workspace_path=ws, enabled_crons=list(DEFAULT_CRONS[mode]),
            memory_backend=memory_backend,
        ))
        cron_written = True

    return ModeOutcome(
        created=created, task_written=task_written,
        settings_defaults_added=added, cron_written=cron_written,
    )


# --- The profile step: pristine-guarded template lines ------------------------

# Exact template lines (trailing whitespace stripped) and the key each one
# answers for. A line that no longer reads like this was edited by a person
# and is left alone — the point of the guard.
_USER_PRISTINE: dict[str, tuple[str, ...]] = {
    "name": ("- **Name:** {{NAME}}", "- **Name:** {{USER_NAME}}"),
    "timezone": ("- **Timezone:** {{TIMEZONE}}",),
    "language": ("- **Language:** *(preferred response language — don't assume, observe or ask)*",),
    "quiet_hours": ("- **Quiet hours:** *(when not to ping unless urgent)*",),
    "work": ("**Work:**",),
}
_IDENTITY_PRISTINE: dict[str, tuple[str, ...]] = {
    "name": ("- **Name:** *(your name here)*",),
    "emoji": ("- **Emoji:** *(optional — pick one that feels like you)*",),
}


def _pristine_lines(path: Path, table: dict[str, tuple[str, ...]]) -> dict[str, bool]:
    """Which template lines in ``path`` are still untouched (missing file → all False)."""
    if not path.exists():
        return {key: False for key in table}
    try:
        lines = [line.rstrip() for line in path.read_text(encoding="utf-8").splitlines()]
    except OSError:
        return {key: False for key in table}
    return {
        key: any(line in candidates for line in lines)
        for key, candidates in table.items()
    }


def user_md_pristine(workspace: Path) -> dict[str, bool]:
    return _pristine_lines(Path(workspace) / "USER.md", _USER_PRISTINE)


def identity_md_pristine(workspace: Path) -> dict[str, bool]:
    return _pristine_lines(Path(workspace) / "IDENTITY.md", _IDENTITY_PRISTINE)


def _substitute(path: Path, replacements: dict[tuple[str, ...], str]) -> list[str]:
    """Replace whole template lines, once each, and publish. Returns what changed."""
    if not path.exists():
        return []
    original = path.read_text(encoding="utf-8")
    lines = original.splitlines(keepends=True)
    changed: list[str] = []
    for index, raw in enumerate(lines):
        stripped = raw.rstrip("\r\n").rstrip()
        for candidates, replacement in replacements.items():
            if stripped in candidates:
                ending = raw[len(raw.rstrip("\r\n")):]
                lines[index] = replacement + ending
                changed.append(replacement)
                break
    if changed:
        publish_text(path, "".join(lines))
    return changed


def apply_profile_templates(
    workspace: Path,
    *,
    name: str | None = None,
    timezone: str | None = None,
    language: str | None = None,
    quiet: tuple[str, str] | None = None,
    agent_name: str | None = None,
    agent_emoji: str | None = None,
    about: str | None = None,
) -> list[str]:
    """Fill the profile lines of ``USER.md``/``IDENTITY.md`` while pristine.

    Exact-line substitution: a line is replaced only while it still reads as
    the template wrote it, so a second person — or the agent, which maintains
    these files — never has an edit clobbered. ``None`` arguments are skipped.
    ``quiet`` is ``(start, end)``; ``("", "")`` records that there are no
    quiet hours, and a pair with only one time is skipped. Returns the lines
    it changed.
    """
    ws = Path(workspace)
    # Defence in depth for every caller (the API validates first; the
    # terminal wizard and future callers come through here too): each
    # replacement is one line of a file loaded into the agent's prompt, so a
    # line break would plant arbitrary prompt lines under a display name.
    for label, value in (
        ("name", name), ("timezone", timezone), ("language", language),
        ("agent_name", agent_name), ("agent_emoji", agent_emoji), ("about", about),
        *((f"quiet[{i}]", part) for i, part in enumerate(quiet or ())),
    ):
        if value and ("\r" in value or "\n" in value):
            raise ValueError(f"{label} must be a single line (no line breaks)")
    changed: list[str] = []
    user: dict[tuple[str, ...], str] = {}
    if name:
        user[_USER_PRISTINE["name"]] = f"- **Name:** {name}"
    if timezone:
        user[_USER_PRISTINE["timezone"]] = f"- **Timezone:** {timezone}"
    if language:
        user[_USER_PRISTINE["language"]] = f"- **Language:** {language}"
    if quiet and quiet[0] and quiet[1]:
        tz = f" ({timezone})" if timezone else ""
        user[_USER_PRISTINE["quiet_hours"]] = (
            f"- **Quiet hours:** {quiet[0]}–{quiet[1]}{tz}"
        )
    elif quiet is not None and tuple(quiet) == ("", ""):
        user[_USER_PRISTINE["quiet_hours"]] = "- **Quiet hours:** none"
    if about:
        user[_USER_PRISTINE["work"]] = f"**Work:** {about}"
    if user:
        changed.extend(_substitute(ws / "USER.md", user))

    identity: dict[tuple[str, ...], str] = {}
    if agent_name:
        identity[_IDENTITY_PRISTINE["name"]] = f"- **Name:** {agent_name}"
    if agent_emoji:
        identity[_IDENTITY_PRISTINE["emoji"]] = f"- **Emoji:** {agent_emoji}"
    if identity:
        changed.extend(_substitute(ws / "IDENTITY.md", identity))
    return changed


# --- External agents ----------------------------------------------------------


def merge_external_agents(
    config_dir: Path, *, targets: list[str], conflict_policy: str = "backup",
) -> None:
    """Record the configured external agents in ``config.yaml``.

    Through :func:`merge_machine_paths`, so the file keeps its header and is
    republished atomically — the previous ``write_text(yaml.safe_dump(...))``
    dropped both.
    """
    merge_machine_paths(Path(config_dir) / "config.yaml", {
        "external_agents.enabled": True,
        "external_agents.sync_interval_minutes": 15,
        "external_agents.conflict_policy": conflict_policy,
        "external_agents.targets": [{"name": name, "enabled": True} for name in targets],
        "mcp_endpoint.enabled": True,
        "mcp_endpoint.path": "/mcp/v1",
    }, header=CONFIG_YAML_HEADER)


def mcp_url(config) -> str:
    """The MCP endpoint URL external agents should hit, from a loaded config.

    The trailing slash matters. A wildcard bind is not an address a client can
    connect to, so it becomes ``localhost``.
    """
    ssl = config.gateway.ssl
    scheme = "https" if getattr(ssl, "enabled", False) else "http"
    host = str(config.gateway.host or "127.0.0.1")
    if host in {"0.0.0.0", "::", "[::]", ""}:
        host = "localhost"
    port = int(config.gateway.port or 8900)
    mcp_path = "/" + str(config.mcp_endpoint.path or "/mcp/v1").strip("/")
    return f"{scheme}://{host}:{port}{mcp_path}/"


# --- From a loaded config back to choices (no secrets) ------------------------


def choices_from_config(config) -> SetupChoices:
    """The :class:`SetupChoices` a running instance currently embodies.

    Every web PUT starts here, overrides the fields the request names, and
    selects the paths it owns out of :func:`build_config_layers` — which is
    what makes "omitted = untouched" hold for derived keys such as
    ``sync.github_events.enabled``. **No secret** is carried: the wizard
    writes credentials and never reads them back.
    """
    ws = Path(config.workspace)
    return SetupChoices(
        deployment=str(getattr(config, "deployment", "server") or "server"),
        mode=workspace_mode(ws) or "personal",
        use_proxy=bool(config.proxy.enabled),
        provider_type=str(config.provider.type or "anthropic"),
        aws_region=str(config.provider.aws_region or ""),
        aws_profile=str(config.provider.aws_profile or ""),
        workspace_path=ws,
        timezone=str(config.timezone),
        telegram_allowed_users=[
            int(u) for u in config.telegram.allowed_users if isinstance(u, int)
        ],
        telegram_enabled=bool(config.telegram.enabled),
        github_sync=bool(config.sync.github.enabled),
        github_mode=str(config.sync.github.mode),
        gmail_sync=bool(config.sync.gmail.enabled),
        gmail_accounts=list(config.sync.gmail.accounts or []),
        telegram_sync=bool(config.sync.telegram.enabled),
        external_agents=[t.name for t in config.external_agents.targets],
        external_agents_conflict_policy=str(config.external_agents.conflict_policy),
        agent_model=str(config.agent.model or ""),
        agent_effort=str(config.agent.effort or ""),
        # Stated, not left to the mode's default: an install that switched
        # its quiet hours off must stay off when these choices are written.
        quiet_enabled=bool(config.quiet_start and config.quiet_end),
        quiet_start=str(config.quiet_start or ""),
        quiet_end=str(config.quiet_end or ""),
        slack_enabled=bool(config.slack.enabled),
        slack_allow_users=list(config.slack.allow_users or []),
        slack_allow_direct_messages=bool(config.slack.allow_direct_messages),
        slack_allow_channels=list(config.slack.allow_channels or []),
        gateway_host=str(config.gateway.host),
        gateway_port=int(config.gateway.port),
    )


def replace_choices(choices: SetupChoices, **overrides: Any) -> SetupChoices:
    """A copy of ``choices`` with the named fields replaced."""
    return dataclasses.replace(choices, **overrides)

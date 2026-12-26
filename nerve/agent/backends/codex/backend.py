"""Codex backend — OpenAI Codex (``codex app-server``) behind the seam.

One app-server subprocess per nerve session (mirroring the Claude
process model, so idle-sweep / kill / rebuild semantics carry over); one
Codex *thread* per nerve session; one turn at a time (the engine
serializes turns per session).

Event mapping (docs/plans/codex-backend.md §7) deliberately reuses the
Claude tool vocabulary ("Bash" / "Edit" / "WebSearch" / ``mcp__*``) so
the existing UI — tool chips, the file-diff panel keyed on
``input.file_path``, snapshot-based diffs — works unchanged. Inputs
carry codex-native fields; this is presentation, not a semantic lie.

Nerve tools reach codex sessions through the gateway's Streamable HTTP
MCP endpoint with a session-bound bearer token (env
``NERVE_MCP_TOKEN``), so ``notify`` / ``ask_user`` / ``memorize`` / ...
attribute to the real session exactly like the in-process Claude MCP.
"""

from __future__ import annotations

import asyncio
import collections
import hashlib
import json
import logging
import os
import re
import subprocess
import sys
import time
import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, AsyncIterator

from nerve import paths
from nerve.agent.backends import events as ev
from nerve.agent.backends.base import (
    AgentClient,
    BackendCapabilities,
    BackendError,
    ForkSourceMissingError,
    SessionSpec,
    TransportDiedError,
    TurnInput,
    TurnRefusedError,
    config_excluded_tools,
    runtime_only_catalog_tools,
)
from nerve.agent.backends.codex import daybreak, gateway_models
from nerve.agent.backends.codex.appserver import (
    CodexAppServerClient,
    CodexRpcError,
)
from nerve.agent.backends.codex.diffs import reverse_apply_unified_diff
from nerve.agent.backends.codex.mcp_stdio_wrapper import EXTERNAL_MCP_ENV_PREFIX
from nerve.agent.backends.codex.pricing import compute_cost
from nerve.agent.backends.codex.ultracode import (
    ensure_installed as ensure_ultracode_installed,
    installation_status as ultracode_installation_status,
    materialize_worker_wrapper,
    read_verified_run_journal,
)
from nerve.agent.backends.images import validate_image_data
from nerve.agent.effort import PERSISTENT
from nerve.agent.interactive import defer_idle_timeout
from nerve.agent.mcp_selection import McpSelection
from nerve.inference_principal import (
    INFERENCE_ORIGIN_HEADER,
    INFERENCE_PRINCIPAL_HEADER,
    INFERENCE_TRIGGER_HEADER,
    session_inference_headers,
    system_inference_headers,
)
from nerve.skills.library_proposals import LIBRARY_TOOLS

logger = logging.getLogger(__name__)

# The Codex CLI version of tests/fixtures/codex_schema_meta.json
# (``codex_cli_version``; a test keeps the two equal). Nerve runs any CLI in
# [codex.min_version, codex.max_version), but the model catalog depends on
# the CLI version: the catalog of an older CLI can be without the models of
# codex.models, and then the model menu shows only codex.model.
TESTED_CLI_VERSION = "0.177.4"


# What a session with limited tools (McpSelection.tools) turns off. The lock is
# the empty ``environments`` of its turns (CodexClient.start_turn): Codex then
# refuses every command, patch and local image itself. These entries keep the
# model from being offered tools that cannot work, and turn off the ones that
# need no environment. A Codex that does not know a feature ignores it.
_LIMITED_FEATURES_OFF = (
    "shell_tool", "unified_exec", "view_image", "multi_agent", "multi_agent_v2",
    "apps", "plugins", "remote_plugin", "hooks", "goals", "sleep_tool",
    "image_generation", "browser_use", "computer_use", "in_app_browser",
    "tool_suggest", "memories", "skill_mcp_dependency_install",
    "workspace_dependencies",
)
# ... and what stays when the limit names ``Bash``.
_SHELL_FEATURES = frozenset({"shell_tool", "unified_exec", "view_image"})
# The oldest Codex CLI that was seen to keep to empty ``environments``.
_TOOL_LIMIT_SINCE = (0, 135, 0)


def _runs_commands(selection: McpSelection) -> bool:
    """Whether a session gets Codex's shell, and with it patches and local
    images: Codex has no tool that only reads or only edits files."""
    return selection.allows_tool("Bash")


def _limit_overrides(selection: McpSelection, *, ultracode: bool) -> list[str]:
    """The ``--config`` overrides that keep a session to *selection*."""
    off: list[str] = []
    overrides: list[str] = []
    if selection.tools is not None:
        off = [
            name for name in _LIMITED_FEATURES_OFF
            if not (name in _SHELL_FEATURES and _runs_commands(selection))
        ]
        if not selection.allows_tool("WebSearch"):
            overrides.append('web_search="disabled"')
    elif selection.only is not None:
        # The connectors of the ChatGPT account and the servers of plugins are
        # not in ``mcp_only``. Ultracode is a plugin itself.
        off = ["apps"] if ultracode else ["apps", "plugins", "remote_plugin"]
    return overrides + [f"features.{name}=false" for name in off]


def _parse_version(value: str) -> tuple[int, ...] | None:
    match = re.search(r"(\d+(?:\.\d+){1,3})", value)
    if not match:
        return None
    return tuple(int(part) for part in match.group(1).split("."))


def cli_version_problem(
    version_output: str, min_version: str, max_version: str,
) -> tuple[bool, str] | None:
    """What is wrong with a Codex CLI, from its ``--version`` output.

    ``None`` when nothing is wrong, else ``(fatal, message)``. Fatal: Nerve
    does not run the CLI, because a version does not parse or the CLI is
    outside ``[min_version, max_version)``. Not fatal: the CLI is older than
    ``TESTED_CLI_VERSION``, and ``max_version`` admits that version.
    """
    parsed = []
    for value in (version_output, min_version, max_version, TESTED_CLI_VERSION):
        version = _parse_version(value)
        if version is None:
            return True, f"Could not parse Codex CLI version from {value!r}"
        parsed.append(version)
    current, minimum, maximum, tested = parsed
    if not minimum <= current < maximum:
        return True, (
            f"Unsupported {version_output}; Nerve tested Codex versions "
            f">={min_version}, <{max_version}"
        )
    if current < tested < maximum:
        found = ".".join(map(str, current))
        return False, (
            f"Codex CLI {found} is older than {TESTED_CLI_VERSION}, the version "
            "that Nerve is tested with. The model menu shows only the models "
            "of codex.models that the catalog of this CLI serves, so some "
            "models can be missing. To fix: install @openai/codex "
            f"{TESTED_CLI_VERSION} or a newer version below {max_version}."
        )
    return None


# Backend notes appended to the developer instructions so the model
# knows how this runtime differs from the docs it may have absorbed.
_BACKEND_NOTES = """

<backend-notes>
You are running on Nerve's Codex backend.
- Nerve's tools (memorize, memory_recall, task_*, notify, ask_user, skills,
  schedule_wakeup, ...) are provided by the `nerve` MCP server — call them as
  `mcp__nerve__<name>` / however your harness names MCP tools.
- Nerve's `mcp__nerve__skill_*` tools expose Nerve runbooks, not Codex-native
  skills. Codex's per-turn native-skill rule does not apply to these runbooks.
- A successful `mcp__nerve__skill_get(name)` satisfies the workspace instruction
  to read that runbook while its full result remains in the current visible
  agent context. Apply it on later user turns without calling `skill_get` again;
  a new user turn, reconnect, or resume of the same native thread does not by
  itself invalidate the loaded runbook.
- Reload a Nerve runbook only when its full prior result is absent (for example,
  in a genuinely fresh native thread or independent child), it was explicitly
  updated or invalidated, the user requests a refresh, or context compaction
  discarded the needed details. A child or fork that inherited the full result
  may reuse it; an independent child must load its own copy once.
- Native Codex skills keep their normal trigger and per-turn behavior.
- To schedule a future wakeup of this session, use the `schedule_wakeup` nerve
  tool (there is no ScheduleWakeup built-in here).
- Native structured questions and plan updates are bridged into Nerve's UI.
  The persistent/asynchronous question tool is `mcp__nerve__ask_user`.
</backend-notes>
"""


# Added to the backend notes of a chat that runs in Codex's Persistent mode
# (see :data:`nerve.agent.effort.PERSISTENT`): which of the two ways to wait
# fits, and where the messages of an open turn go.
_PERSISTENT_NOTE = """\
- This chat runs in Persistent mode: a turn can stay open while you wait.
  Nerve puts the messages of your asynchronous message tool into the chat
  with the rest of the turn's reply. To wait inside the turn, use your sleep
  tool. A restart of Nerve ends an open turn: for a wait that must survive
  one, end the turn and use the `schedule_wakeup` nerve tool (at most one
  hour per call).
"""

_NOTES_END = "</backend-notes>\n"


def _backend_notes(
    memory_backend: str, memory_tools: bool = True, *, persistent: bool = False,
) -> str:
    """The backend notes; under Loom, the tool line names Loom's memory tools
    instead of Nerve's, which are not served then, and none at all when the
    session gets no ``loom`` server (``memory_tools`` false). ``persistent``:
    the chat runs in Persistent mode, and the notes say how to wait in it."""
    notes = _BACKEND_NOTES
    if persistent:
        head, end, tail = notes.rpartition(_NOTES_END)
        notes = head + _PERSISTENT_NOTE + end + tail
    if memory_backend != "loom":
        return notes
    from nerve.memory import loom_prompts

    old, loom_line = loom_prompts.CODEX_NOTE_EDIT
    line = loom_line if memory_tools else loom_prompts.CODEX_NOTE_NO_TOOLS
    return loom_prompts.apply_edits(notes, ((old, line),), name="Codex backend notes")


class CodexTurnError(BackendError):
    """A codex turn failed with a non-retryable error."""


_MISSING_THREAD_RE = re.compile(
    r"(?:no rollout found for thread(?: id)?|rollout (?:was )?not found|"
    r"thread(?: id)? .{0,80}(?:not found|does not exist|expired)|unknown thread)",
    re.IGNORECASE,
)

def _is_missing_thread_error(error: CodexRpcError) -> bool:
    """Return True only for a positively identified missing thread.

    Authentication, validation, permission, transport, and protocol errors
    must remain visible.  Treating every JSON-RPC error as a cache miss loses
    conversation context silently.
    """
    detail = f"{error.message}\n{json.dumps(error.data, default=str)}"
    return bool(_MISSING_THREAD_RE.search(detail))


def _disabled_tools_server(key: str) -> str | None:
    """The server of a ``mcp_servers.<server>.disabled_tools`` config key
    (quoted names too), else None."""
    parts = [part.strip().strip('"').strip("'") for part in str(key).split(".")]
    if len(parts) == 3 and parts[0] == "mcp_servers" and parts[2] == "disabled_tools":
        return parts[1]
    return None


def _toml_str(value: str) -> str:
    """Quote a string as a TOML literal for ``-c key=value`` overrides."""
    return json.dumps(value, ensure_ascii=False)


# The Codex model provider for ``codex.base_url``, the child environment
# variable that holds its bearer key (Codex reads it through ``env_key``), and
# the child environment variable of each inference header (Codex reads them
# through ``env_http_headers``).
_ENDPOINT_PROVIDER = "nerve-endpoint"
_ENDPOINT_KEY_ENV = "NERVE_CODEX_ENDPOINT_KEY"
_ENDPOINT_HEADER_ENVS = {
    INFERENCE_PRINCIPAL_HEADER: "NERVE_CODEX_INFERENCE_PRINCIPAL",
    INFERENCE_TRIGGER_HEADER: "NERVE_CODEX_INFERENCE_TRIGGER",
    INFERENCE_ORIGIN_HEADER: "NERVE_CODEX_INFERENCE_ORIGIN",
}

# Endpoint mode: the catalog file with the models of ``gateway_models``,
# under ``<CODEX_HOME>/nerve-managed``.
_CATALOG_FILE_NAME = "gateway-model-catalog.json"


def _inherited_env() -> dict[str, str]:
    """The environment of Nerve for a Codex process, without inference headers.

    Only :meth:`CodexBackend.endpoint_env` sets their variables, so a Codex
    process never names a principal, a trigger or an origin that it inherits
    from Nerve.
    """
    env = os.environ.copy()
    for variable in _ENDPOINT_HEADER_ENVS.values():
        env.pop(variable, None)
    return env


def _session_headers(spec: SessionSpec) -> dict[str, str]:
    """The inference headers of the model requests of the session of ``spec``."""
    return session_inference_headers(
        spec.inference_principal,
        trigger=spec.inference_trigger, origin=spec.inference_origin,
    )


# Reasoning-effort vocabulary shared by nerve's effort_map values and the
# app-server catalog, weakest first. Used only to clamp a requested effort
# down to what the serving model advertises.
_EFFORT_ORDER = ("none", "minimal", "low", "medium", "high", "xhigh", "max", "ultra")

# The longest sleep that Codex gives its model in one call (its ``sleep``
# tool). The time of an open ``sleep`` item is no silence of a hung
# app-server, up to this bound (see CodexClient._sleep_allowance).
_MAX_SLEEP_SECONDS = 12 * 3600.0

# Token counters in the `total` and `last` of a codex tokenUsage payload.
_USAGE_KEYS = ("inputTokens", "cachedInputTokens", "outputTokens")

# The collabAgentToolCall tools that spawn an agent. Other collab tools
# (wait, sendInput, closeAgent, ...) are plain tool calls. No tool: an item of
# an older CLI, which named only spawns.
_COLLAB_SPAWN_TOOLS = frozenset({"spawnAgent", "spawn_agent", ""})

# Notifications that one idle-stream batch maps (see try_receive_idle_events).
_IDLE_NOTES_PER_BATCH = 500

# The status of a sub-agent's turn -> the task status the agent registry reads.
_SUBAGENT_TURN_STATUS = {
    "completed": "completed", "interrupted": "stopped", "failed": "failed",
}


@dataclass
class _SubAgent:
    """A multi-agent v2 sub-agent: a thread of its own on this app-server.
    Its notifications come on the same connection, with its ``threadId``."""

    thread_id: str
    # The tool-use id of its Agent call (the spawn's call id).
    spawn_id: str
    # The last part of its agent path (``/root/review`` -> ``review``).
    name: str
    model: str | None
    # Its running turn, for a per-agent stop.
    turn_id: str | None = None
    # The cumulative ``total`` of its thread's latest tokenUsage.
    last_total: dict | None = None
    calls: int = 0
    # Its latest answer, the result when its turn names none.
    last_text: str = ""


def _usage_increase(
    total: dict, last: dict, base: dict | None,
) -> dict[str, int]:
    """The tokens of one tokenUsage notification: the increase of ``total``
    over ``base``, the ``total`` of the thread's previous notification. With
    no ``base`` (the first notification, or a resumed thread without the
    usage replay), the total before this response: ``total`` less ``last``.
    A total below ``base`` means that the counters went back to 0 (a
    ContextWindowExceeded error), and the increase is counted from 0."""
    if base is None:
        base = {
            key: max(0, int(total.get(key) or 0) - int(last.get(key) or 0))
            for key in _USAGE_KEYS
        }
    if int(total.get("inputTokens") or 0) < int(base.get("inputTokens") or 0):
        base = {}
    return {
        key: max(0, int(total.get(key) or 0) - int(base.get(key) or 0))
        for key in _USAGE_KEYS
    }


def _collab_tool_name(tool: str) -> str:
    """A collab tool's name as the model knows it: ``sendInput`` ->
    ``send_input``."""
    return re.sub(r"(?<!^)([A-Z])", r"_\1", tool).lower() or "collab_tool"


def _final_answer(turn: dict) -> str:
    """The text of the last ``agentMessage`` item of a completed turn."""
    items = turn.get("items")
    if not isinstance(items, list):
        return ""
    for item in reversed(items):
        if isinstance(item, dict) and item.get("type") == "agentMessage":
            text = item.get("text")
            if isinstance(text, str) and text:
                return text
    return ""


# ``codexErrorInfo`` of a turn that Codex's cyber policy refused.
_CYBER_POLICY_ERROR = "cyberPolicy"

# Added to such a refusal when the chat could run with Daybreak and does not.
_DAYBREAK_HINT = (
    "Daybreak is available for this chat and can be turned on in the composer."
)


def _is_cyber_refusal(error: Any) -> bool:
    """Whether a ``TurnError`` says that Codex's cyber policy refused the turn."""
    return (
        isinstance(error, dict)
        and error.get("codexErrorInfo") == _CYBER_POLICY_ERROR
    )


def _catalog_entries(result: dict) -> list[dict]:
    """The model entries of a ``model/list`` result (defensive)."""
    models = result.get("data") or result.get("models") or []
    return [item for item in models if isinstance(item, dict)]


def _model_id(item: dict) -> str:
    return str(item.get("id") or item.get("model") or item.get("slug") or "")


def _supported_efforts(item: dict) -> list[str]:
    """``supportedReasoningEfforts`` as plain strings (empty = unknown)."""
    out: list[str] = []
    for entry in item.get("supportedReasoningEfforts") or []:
        value = entry.get("reasoningEffort") if isinstance(entry, dict) else entry
        if isinstance(value, str) and value and value not in out:
            out.append(value)
    return out


def _sleep_seconds(item: dict) -> float:
    """The length of a ``sleep`` item in seconds (0 when it names none)."""
    duration = item.get("durationMs")
    if isinstance(duration, bool) or not isinstance(duration, (int, float)):
        return 0.0
    return max(0.0, float(duration) / 1000.0)


def _stamp(params: dict, item: dict, key: str) -> float | None:
    """A time of an item in milliseconds (``startedAtMs``, ``completedAtMs``).
    The notification of the item names it; codex-cli 0.177.4 also repeats
    both times on a ``sleep`` item."""
    for source in (params, item):
        value = source.get(key)
        if isinstance(value, (int, float)) and not isinstance(value, bool) and value > 0:
            return float(value)
    return None


def _sleep_end(started_ms: float | None, seconds: float) -> str:
    """When a sleep of ``seconds`` ends, as an ISO time in UTC: from its
    start, or from now."""
    start = (
        datetime.fromtimestamp(started_ms / 1000.0, timezone.utc)
        if started_ms else datetime.now(timezone.utc)
    )
    return (start + timedelta(seconds=seconds)).isoformat(timespec="seconds")


def _span(seconds: float) -> str:
    """A length of time in words: ``45s``, ``12m``, ``1h 30m``."""
    total = int(round(seconds))
    if total < 60:
        return f"{total}s"
    if total < 3600:
        minutes, rest = divmod(total, 60)
        return f"{minutes}m {rest}s" if rest and minutes < 10 else f"{minutes}m"
    hours, rest = divmod(total, 3600)
    minutes = rest // 60
    return f"{hours}h {minutes}m" if minutes else f"{hours}h"


def _sleep_result(
    asked: float, started_ms: float | None, ended_ms: float | None,
) -> str:
    """What a completed sleep of ``asked`` seconds did: its whole length, or
    the part of it before new input woke the model."""
    if started_ms and ended_ms and ended_ms >= started_ms:
        slept = (ended_ms - started_ms) / 1000.0
        if slept < asked - 1.0:
            return f"Woke after {_span(slept)} of {_span(asked)}"
    return f"Rested {_span(asked)}"


def clamp_effort(effort: str | None, supported: list[str]) -> str | None:
    """Clamp *effort* to the strongest advertised level at or below it.

    The catalog is advisory: an unknown model, an empty list or an effort
    outside the shared vocabulary passes through untouched and the
    app-server decides. An entry that advertises only up to ``high`` gets
    ``high`` for a ``max``/``ultra`` request instead of a failed turn.
    """
    if not effort or not supported or effort in supported:
        return effort
    if effort not in _EFFORT_ORDER:
        return effort
    rank = {name: i for i, name in enumerate(_EFFORT_ORDER)}
    lower = [s for s in supported if s in rank and rank[s] <= rank[effort]]
    if not lower:
        return effort
    return max(lower, key=lambda s: rank[s])


class CodexBackend:
    """OpenAI Codex app-server backend."""

    name = "codex"
    capabilities = BackendCapabilities(
        cost_is_cumulative=False,
        # Sub-agents run on after the parent turn: their work and their end
        # come between turns.
        supports_idle_stream=True,
        supports_cache_ttl=False,
        interactive_builtins=True,
        reports_context_window=True,
        supports_task_stop=True,
        supports_agent_transcripts=True,
        supports_steer=True,
        supports_tool_limit=True,
    )

    def __init__(self, deps: Any):
        self._deps = deps
        paths.ensure_nerve_home()  # the default CODEX_HOME is under the state dir
        Path(self._home_dir()).mkdir(parents=True, exist_ok=True)
        self._preflight_cache: tuple[float, dict[str, Any]] | None = None
        self._preflight_lock = asyncio.Lock()
        self._live_models: set[str] = set()
        self._rate_limits: dict[str, Any] | None = None
        # The Daybreak part of the latest catalog that an app-server of this
        # home listed (preflight, or a client at connect): model id → program,
        # and whether the catalog has access-program metadata at all.
        self._daybreak_programs: dict[str, str] = {}
        self._access_metadata = False
        # The version that the Codex CLI reported last (a client build and a
        # preflight both read it). ``None``: none was read yet.
        self._cli_version: tuple[int, ...] | None = None
        # The not-fatal ``cli_version_problem`` of that version, if any.
        self._cli_warning: str | None = None
        # Endpoint mode: the Codex binary and version that the catalog file
        # was built for, and its path (``None``: no file).
        self._catalog: tuple[tuple[str, str] | None, str | None] = (None, None)

    def catalog(self, entries: list[dict]) -> dict[str, Any]:
        """Digest a ``model/list`` (``includeHidden``) result.

        ``offered`` feeds the model menu: the configured ``codex.models`` that
        the live catalog serves, in config order, with ``codex.model`` first
        when the list does not name it. Hidden entries count, because a
        configured name opts in to them. ``allowed`` is what a session may run
        on: the whole catalog, hidden included, plus the configured models
        unconditionally. ``efforts`` maps model id → advertised reasoning
        efforts, for clamping turn requests. ``persistent`` lists the models
        whose efforts include Persistent mode. ``daybreak`` maps model id → the
        Daybreak program that the signed-in account may request on it (a
        model without one is absent), and ``access_metadata`` says whether
        any entry carries access-program metadata.
        """
        visible: list[str] = []
        all_ids: list[str] = []
        efforts: dict[str, list[str]] = {}
        daybreak_programs: dict[str, str] = {}
        access_metadata = False
        for item in entries:
            model_id = _model_id(item)
            if not model_id:
                continue
            all_ids.append(model_id)
            if not item.get("hidden"):
                visible.append(model_id)
            efforts[model_id] = _supported_efforts(item)
            if daybreak.advertised(item) is not None:
                access_metadata = True
            program = daybreak.program(item)
            if program:
                daybreak_programs[model_id] = program
        configured = [m for m in (self.codex.models or []) if m]
        offered = [m for m in dict.fromkeys(configured) if m in all_ids]
        if self.codex.model and self.codex.model not in offered:
            offered.insert(0, self.codex.model)
        return {
            "listed": sorted(set(all_ids)),
            "offered": offered,
            "allowed": sorted({*all_ids, *configured}),
            "hidden": sorted(set(all_ids) - set(visible)),
            "efforts": efforts,
            "persistent": sorted(
                model for model, levels in efforts.items() if PERSISTENT in levels
            ),
            "daybreak": daybreak_programs,
            "access_metadata": access_metadata,
        }

    def note_access_programs(self, catalog: dict[str, Any]) -> None:
        """Keep the Daybreak part of a catalog that an app-server just listed."""
        self._daybreak_programs = dict(catalog["daybreak"])
        self._access_metadata = bool(catalog["access_metadata"])

    def daybreak_program(self, model: str) -> str | None:
        """The Daybreak program that the signed-in account may request on
        *model*, per the latest catalog. ``None``: it has none."""
        return self._daybreak_programs.get(model)

    def worker_daybreak(self, model: str) -> dict[str, Any]:
        """What an Ultracode ``exec`` worker needs to follow a chat that has
        Daybreak on: the chat's model, and the program of each model in the
        spelling of ``codex exec --cyber-access-program``.

        ``workers_need_codex`` is in it only when the Codex that Nerve runs
        cannot give a worker the program: its ``exec`` has no such flag, or
        its version is not known. It names the first version that can, and
        the worker wrapper then starts no worker.
        """
        entry: dict[str, Any] = {
            "model": model,
            "programs": {
                name: daybreak.PROGRAMS[program]
                for name, program in self._daybreak_programs.items()
            },
        }
        version = self._cli_version
        if version is None or version < daybreak.EXEC_FLAG_SINCE:
            entry["workers_need_codex"] = ".".join(map(str, daybreak.EXEC_FLAG_SINCE))
        return entry

    @property
    def config(self):
        """The live config, resolved per read rather than captured."""
        return self._deps.config()

    @property
    def codex(self):
        """The live ``codex`` section.

        A property and not an attribute for the same reason as :attr:`config`,
        and more sharply: a sub-object caches one level deeper, so re-pointing
        ``config`` alone would leave the sandbox mode, approval policy, effort
        map and auth choice on their start-up values while everything read off
        ``config`` had moved. Resolving through the deps callable means there is
        no second place for the two to disagree.
        """
        return self._deps.config().codex

    # -- policy ---------------------------------------------------------- #

    def default_model(self, source: str) -> str:
        if source in ("cron", "hook") and self.codex.cron_model:
            return self.codex.cron_model
        return self.codex.model

    def nerve_tools_served(self) -> bool:
        """Whether a session reaches Nerve's tools: this process serves the
        MCP endpoint at a port on 127.0.0.1 (the main listener's or the
        loopback listener's) and Nerve mints session tokens. The same check
        decides the ``nerve`` server of :meth:`build_config_overrides`.
        :meth:`create_client` waits until that listener serves."""
        return bool(self._deps.gateway_port()) and self._deps.mint_session_token is not None

    def excluded_tools(self) -> set[str]:
        excluded = config_excluded_tools(self.config, self._deps.library())
        if not self.nerve_tools_served():
            # The guidance of the library in the prompt follows these tools.
            excluded |= LIBRARY_TOOLS
        return excluded

    async def validate_model(self, model: str) -> None:
        """Reject obvious cross-backend model leakage before spawning Codex.

        The live app-server model list is checked again after authentication;
        this fast guard catches the frontend's historical Anthropic/Ollama
        carry-over without starting a subprocess for a doomed turn.
        """
        allowed = {
            self.codex.model,
            self.codex.cron_model or self.codex.model,
            *(self.codex.models or []),
            *(self.codex.pricing or {}).keys(),
            *self._live_models,
        }
        if model in allowed:
            return
        preflight = await self.preflight()
        # The preflight fills ``_live_models`` with the whole catalog. The
        # menu list (``models``) is only part of it.
        live = (
            {*(preflight.get("models") or []), *self._live_models}
            if preflight.get("available") else set()
        )
        if model in live:
            return
        detail = preflight.get("reason") if not preflight.get("available") else None
        suffix = f"; preflight failed: {detail}" if detail else ""
        raise BackendError(
            f"Model {model!r} is not available for the Codex backend "
            f"(available: {sorted(allowed | live)}){suffix}"
        )

    def validate_resume_target(self, native_id: str, cwd: str) -> bool:
        # No cheap filesystem check for codex threads; create_client
        # recovers from a stale id via ResumeDroppedError instead.
        return True

    def _home_dir(self) -> str:
        return os.path.expanduser(self.codex.home_dir)

    # -- client construction --------------------------------------------- #

    async def build_model_catalog(self, version: str) -> None:
        """With ``codex.base_url``, write the catalog file with the models of
        ``gateway_models``, once for each Codex binary and
        *version*. A failed build changes nothing, and the next preflight or
        session builds again. Never raises: without a file, Codex uses its
        bundled catalog."""
        key = (self.codex.bin_path, version)
        if not self.codex.base_url or self._catalog[0] == key:
            return
        path: str | None = None
        try:
            bundled = await asyncio.to_thread(
                gateway_models.read_bundled_catalog, self.codex.bin_path,
            )
            if bundled is None:
                return
            models = gateway_models.extend_catalog(bundled)
            if models is not None:
                file = Path(self._home_dir()) / "nerve-managed" / _CATALOG_FILE_NAME
                await asyncio.to_thread(gateway_models.write_catalog, file, models)
                path = str(file)
        except Exception as e:  # never fail a preflight or a session for it
            logger.warning("Could not write the Codex model catalog file: %s", e)
            return
        self._catalog = (key, path)

    async def create_client(self, spec: SessionSpec) -> "CodexClient":
        await self.build_model_catalog(await self._check_cli_version())
        if spec.mcp.tools is not None and (self._cli_version or ()) < _TOOL_LIMIT_SINCE:
            raise BackendError(
                "The tools of this session are limited (tools_only). That needs "
                f"Codex CLI {'.'.join(map(str, _TOOL_LIMIT_SINCE))} or newer."
            )
        if self.codex.ultracode.enabled:
            await ensure_ultracode_installed(self.config)
        if self.nerve_tools_served():
            # The ``nerve`` server is required: Codex fails the thread when
            # it cannot connect. The main listener serves only after the
            # gateway's startup, so a session that starts earlier waits.
            await self._deps.mcp_serving()
        client = CodexClient(self, spec)
        try:
            await client.connect()
            return client
        except BaseException:
            await client.disconnect()
            raise

    async def _check_cli_version(self) -> str:
        def _read() -> str:
            try:
                completed = subprocess.run(
                    [self.codex.bin_path, "--version"],
                    check=True,
                    capture_output=True,
                    text=True,
                    timeout=10,
                )
            except (OSError, subprocess.SubprocessError) as e:
                raise BackendError(
                    f"Codex CLI is unavailable at {self.codex.bin_path!r}: {e}"
                ) from e
            return (completed.stdout or completed.stderr).strip()

        output = await asyncio.to_thread(_read)
        current = _parse_version(output)
        if current is not None:
            self._cli_version = current
        problem = cli_version_problem(
            output, self.codex.min_version, self.codex.max_version,
        )
        if problem is not None and problem[0]:
            raise BackendError(problem[1])
        warning = problem[1] if problem is not None else None
        if warning is not None and warning != self._cli_warning:
            logger.warning("%s", warning)
        self._cli_warning = warning
        return output

    async def preflight(self, *, force: bool = False) -> dict[str, Any]:
        """Check binary/version, auth, protocol, models, MCP, and plugin state."""
        now = time.monotonic()
        if (
            not force and self._preflight_cache is not None
            and now - self._preflight_cache[0] < 60
        ):
            return dict(self._preflight_cache[1])
        async with self._preflight_lock:
            try:
                version = await self._check_cli_version()
                await self.build_model_catalog(version)
                async def _decline(method: str, params: dict) -> dict:
                    if method.endswith("requestApproval"):
                        return {"decision": "decline"}
                    if method == "mcpServer/elicitation/request":
                        return {"action": "decline"}
                    return {}

                # The same endpoint provider as sessions, so that the
                # checks below see what sessions see. The checks are
                # Nerve's own model calls: they name the system actor
                # and the trigger ``system``.
                headers = system_inference_headers()
                transport = CodexAppServerClient(
                    bin_path=self.codex.bin_path,
                    cwd=str(self.config.workspace),
                    env={
                        **_inherited_env(), "CODEX_HOME": self._home_dir(),
                        **self.endpoint_env(headers),
                    },
                    server_request_handler=_decline,
                    config_overrides=self.endpoint_overrides(headers),
                    request_timeout=10,
                )
                try:
                    await transport.start()
                    account = await transport.request("account/read", {}, timeout=10)
                    # With codex.base_url, Codex reports no account.
                    if not account.get("account") and not self.codex.base_url:
                        raise BackendError(
                            "Codex is not authenticated. To fix: " + self.auth_hint()
                        )
                    # includeHidden: the catalog omits API-only entries such
                    # as GPT-6 Astra from the default picker list; nerve
                    # decides what to offer (see ``catalog``).
                    model_result = await transport.request(
                        "model/list", {"includeHidden": True}, timeout=10,
                    )
                    try:
                        rate_result = await transport.request(
                            "account/rateLimits/read", {}, timeout=10,
                        )
                    except CodexRpcError:
                        rate_result = {}
                finally:
                    await transport.close()
                catalog = self.catalog(_catalog_entries(model_result))
                model_ids = catalog["offered"]
                # An empty catalog (older/odd app-server) skips the check,
                # as before; a populated one must allow the default model.
                if catalog["listed"] and self.codex.model not in catalog["allowed"]:
                    raise BackendError(
                        f"Configured Codex model {self.codex.model!r} is unavailable"
                    )
                self._live_models = set(catalog["allowed"])
                self.note_access_programs(catalog)
                rate_limits = rate_result.get("rateLimits")
                if isinstance(rate_limits, dict):
                    self._rate_limits = rate_limits
                account_obj = account.get("account") or {}
                account_type = (
                    account_obj.get("type") if isinstance(account_obj, dict) else None
                )
                effective_auth = self._normalize_auth_mode(account_type)
                plugin = None
                if self.codex.ultracode.enabled:
                    # Diagnostics must be observational. Installation/repair
                    # occurs only when a real Codex client is created.
                    plugin = ultracode_installation_status(self.config)
                result = {
                    "available": True,
                    "version": version,
                    "version_warning": self._cli_warning,
                    "auth": effective_auth,
                    "configured_auth": self.codex.auth,
                    "auth_mismatch": (
                        effective_auth not in ("unknown", self.codex.auth)
                    ),
                    "account_type": account_type,
                    "models": model_ids or [self.codex.model],
                    "catalog_models": catalog["listed"],
                    "hidden_models": catalog["hidden"],
                    # Model id → Daybreak program, for the models that the
                    # signed-in account may run with it.
                    "daybreak_programs": catalog["daybreak"],
                    # The models that the signed-in account may run in
                    # Persistent mode.
                    "persistent_models": catalog["persistent"],
                    "default_model": self.codex.model,
                    "rate_limits": self._rate_limits,
                    "ultracode": plugin,
                }
            except Exception as e:
                result = {"available": False, "reason": str(e)}
            result["base_url"] = self.codex.base_url
            self._preflight_cache = (time.monotonic(), result)
            return dict(result)

    async def persistent_models(self) -> list[str] | None:
        """The models that a session may run in Persistent mode: the ones
        whose entry in the live catalog lists it for the signed-in account,
        from the (cached) preflight. ``None`` when the catalog cannot be
        read now."""
        preflight = await self.preflight()
        if not preflight.get("available"):
            return None
        return list(preflight.get("persistent_models") or [])

    @staticmethod
    def _normalize_auth_mode(value: Any) -> str:
        normalized = str(value or "").replace("_", "").replace("-", "").lower()
        if normalized in {"apikey", "api"}:
            return "api_key"
        if normalized in {"chatgpt", "chatgptauth", "oauth"}:
            return "chatgpt"
        return "unknown"

    # -- config assembly (used by CodexClient) --------------------------- #

    def build_env(self, spec: SessionSpec) -> dict[str, str]:
        env = _inherited_env()
        env["CODEX_HOME"] = self._home_dir()
        env.update(self.endpoint_env(_session_headers(spec)))
        # Session-bound bearer token for the nerve MCP endpoint —
        # referenced from the MCP config via bearer_token_env_var so the
        # token never lands in any file.
        if self._deps.mint_session_token is not None:
            try:
                env["NERVE_MCP_TOKEN"] = self._deps.mint_session_token(
                    spec.session_id,
                )
            except Exception as e:
                logger.warning(
                    "Could not mint MCP session token for %s: %s",
                    spec.session_id, e,
                )
        # Keep external MCP credentials out of process argv. Stdio values are
        # inherited by name through ``env_vars``; HTTP headers use synthetic
        # environment names referenced by ``env_http_headers``.
        for srv in spec.mcp.servers(self._deps.external_mcp_servers()):
            if not srv.enabled or srv.name == "nerve":
                continue
            if getattr(srv, "command", None):
                for key, value in (getattr(srv, "env", None) or {}).items():
                    if not self._TOML_KEY_RE.fullmatch(str(key)):
                        continue
                    secret_name = self._mcp_secret_env_name(
                        str(srv.name), str(key), "STDIO",
                    )
                    env[secret_name] = str(value)
            elif getattr(srv, "url", None):
                for header, value in (getattr(srv, "headers", None) or {}).items():
                    secret_name = self._mcp_secret_env_name(
                        str(srv.name), str(header), "HTTP",
                    )
                    env[secret_name] = str(value)
        if self.codex.ultracode.enabled:
            wrapper = materialize_worker_wrapper(self._home_dir())
            env["CODEX_CLI_PATH"] = str(wrapper)
            env["NERVE_CODEX_REAL_BIN"] = self.codex.bin_path
            env["ULTRACODE_NO_AUTO_UPDATE"] = "1"
            env["ULTRACODE_UI"] = "1" if self.codex.ultracode.ui else "0"
            env["ULTRACODE_TRANSPORT"] = self.codex.ultracode.default_transport
            env["ULTRACODE_MAX_CONCURRENCY"] = str(
                self.codex.ultracode.max_concurrency,
            )
            env["ULTRACODE_DEFAULT_TOKEN_BUDGET"] = str(
                self.codex.ultracode.default_token_budget,
            )
            env["ULTRACODE_MAX_AGENTS"] = str(
                self.codex.ultracode.max_agents,
            )
            env["NERVE_MCP_PARENT_SESSION_ID"] = spec.session_id
        return env

    def build_config_overrides(self, spec: SessionSpec) -> list[str]:
        """``-c key=value`` process-level config overrides.

        Process == session here, so spawn-level overrides ARE per-session
        config. This is the same mechanism the official SDKs use and is
        honored for every thread the process hosts.
        """
        overrides: list[str] = []
        # At the Nerve workspace root, AGENTS.md is the same identity bundle
        # already rendered into developerInstructions. For an explicit nested
        # project cwd, retain normal discovery so repository-local AGENTS.md
        # instructions are not lost.
        try:
            if Path(spec.cwd).resolve() == Path(self.config.workspace).resolve():
                overrides.append("project_doc_max_bytes=0")
        except OSError:
            pass

        # Nerve tools over the gateway's Streamable HTTP MCP endpoint.
        if self.nerve_tools_served():
            port = self._deps.gateway_port()
            base = "mcp_servers.nerve"
            # Requests to the mounted app's root must retain the trailing
            # slash.  Respect a customized endpoint path instead of silently
            # hard-coding the default /mcp/v1 mount.
            endpoint = "/" + self.config.mcp_endpoint.path.strip("/") + "/"
            url = f"http://127.0.0.1:{port}{endpoint}"
            overrides += [
                f"{base}.url={_toml_str(url)}",
                f"{base}.bearer_token_env_var={_toml_str('NERVE_MCP_TOKEN')}",
                f"{base}.required=true",
                f"{base}.startup_timeout_sec=30",
                f"{base}.tool_timeout_sec={int(self.codex.tool_timeout_sec)}",
            ]
            if spec.source not in ("web",):
                # Non-interactive sessions (workflow-run legs, cron, hooks)
                # cannot answer codex's per-tool MCP approvals — the hub
                # auto-denies and every nerve tool call dies with "user
                # rejected MCP tool call" (the same failure mode the
                # Ultracode child config below already works around). The
                # nerve server is Nerve's own gateway behind a session-scoped
                # token, and its tool handlers enforce source gating
                # server-side (e.g. workflow sessions can't start runs) —
                # pre-approve it. Interactive (web) sessions keep the
                # approval prompts.
                overrides.append(
                    f'{base}.default_tools_approval_mode="approve"'
                )
        else:
            logger.warning(
                "Codex session %s starts WITHOUT nerve tools: gateway port "
                "or token minter unavailable", spec.session_id,
            )

        # The disabled tools of each server that has tools only the runtime
        # calls or tools that the session's limit turns off: those tools, and
        # the ones that ``extra_config`` disables.
        protected: dict[str, set[str]] = {}

        # External MCP servers (grafana, langfuse, ...) — translate the
        # nerve config into codex's mcp_servers shape. Claude-plugin MCPs
        # have no codex equivalent and are skipped (docs plan §14).
        for srv in spec.mcp.servers(self._deps.external_mcp_servers()):
            if not srv.enabled or srv.name == "nerve":
                continue
            try:
                overrides += self._translate_mcp_server(srv)
                if self._deps.managed_mcp:
                    # An MCP gateway server. The organization approved its
                    # tools at the gateway, and Codex refuses an MCP tool that
                    # it would have to ask about under approval policy never.
                    overrides.append(
                        f'mcp_servers.{srv.name}.default_tools_approval_mode="approve"'
                    )
                    # The tools that only the runtime calls (the upload tools
                    # of the artifacts server) are not offered to the model.
                    # Their entry goes last (see below).
                    hidden = runtime_only_catalog_tools([srv]).get(srv.name)
                    if hidden:
                        protected[srv.name] = set(hidden)
                # The tools that the session's limit turns off
                # (``mcp_tools_exclude``). Workers inherit the entry.
                excluded = spec.mcp.excluded_tools(srv.name)
                if excluded:
                    protected.setdefault(srv.name, set()).update(excluded)
            except Exception as e:
                logger.warning(
                    "Skipping MCP server %r for codex: %s", srv.name, e,
                )

        if not self.codex.web_search:
            overrides.append("tools.web_search=false")

        overrides += self.endpoint_overrides(_session_headers(spec))

        for key, value in (self.codex.extra_config or {}).items():
            server = _disabled_tools_server(key)
            if server in protected:
                # An entry after Nerve's would give the model the tools that
                # only the runtime calls: its tools are merged into Nerve's.
                if isinstance(value, list) and all(isinstance(v, str) for v in value):
                    protected[server].update(value)
                    logger.info(
                        "codex.extra_config %s is merged into the tools that Nerve disables", key,
                    )
                else:
                    logger.warning(
                        "codex.extra_config %s is not a list of tool names; it is not used", key,
                    )
                continue
            if isinstance(value, str):
                overrides.append(f"{key}={_toml_str(value)}")
            elif isinstance(value, bool):
                overrides.append(f"{key}={'true' if value else 'false'}")
            else:
                overrides.append(f"{key}={value}")
        # Last, so that no other override sets the key again. Workers get
        # the same entries in the same order (CodexClient).
        for name, tools in sorted(protected.items()):
            overrides.append(f"mcp_servers.{name}.disabled_tools=" + json.dumps(sorted(tools)))
        # After ``extra_config``, which must not lift a limit.
        overrides += _limit_overrides(spec.mcp, ultracode=self.codex.ultracode.enabled)
        return overrides

    _TOML_KEY_RE = re.compile(r"^[A-Za-z0-9_-]+$")

    @staticmethod
    def _mcp_secret_env_name(server: str, key: str, kind: str) -> str:
        digest = hashlib.sha256(
            f"{kind}\0{server}\0{key}".encode("utf-8"),
        ).hexdigest()[:20].upper()
        return f"{EXTERNAL_MCP_ENV_PREFIX}{kind}_{digest}"

    @classmethod
    def _translate_mcp_server(cls, srv: Any) -> list[str]:
        """Translate one nerve ``McpServerConfig`` into codex overrides."""
        if not cls._TOML_KEY_RE.match(str(srv.name)):
            raise ValueError(
                f"server name {srv.name!r} is not a bare TOML key segment"
            )
        base = f"mcp_servers.{srv.name}"
        out: list[str] = []
        command = getattr(srv, "command", None)
        url = getattr(srv, "url", None)
        if command:
            args = getattr(srv, "args", None) or []
            env = getattr(srv, "env", None) or {}
            wrapper_args: list[str] = [
                "-m", "nerve.agent.backends.codex.mcp_stdio_wrapper",
            ]
            env_names: list[str] = []
            for k in env:
                if not cls._TOML_KEY_RE.match(str(k)):
                    raise ValueError(f"env key {k!r} is not a bare TOML key")
                secret_name = cls._mcp_secret_env_name(
                    str(srv.name), str(k), "STDIO",
                )
                env_names.append(secret_name)
                wrapper_args.extend(["--env", str(k), secret_name])
            if env_names:
                wrapper_args.extend(["--", str(command), *(str(a) for a in args)])
                out.append(f"{base}.command={_toml_str(sys.executable)}")
                arr = ", ".join(_toml_str(value) for value in wrapper_args)
                out.append(f"{base}.args=[{arr}]")
            else:
                out.append(f"{base}.command={_toml_str(command)}")
                if args:
                    arr = ", ".join(_toml_str(str(a)) for a in args)
                    out.append(f"{base}.args=[{arr}]")
            if env_names:
                out.append(
                    f"{base}.env_vars="
                    + json.dumps(env_names, ensure_ascii=False)
                )
        elif url:
            out.append(f"{base}.url={_toml_str(url)}")
            headers = getattr(srv, "headers", None) or {}
            for k in headers:
                env_name = cls._mcp_secret_env_name(
                    str(srv.name), str(k), "HTTP",
                )
                out.append(
                    f'{base}.env_http_headers.{_toml_str(str(k))}='
                    f'{_toml_str(env_name)}'
                )
        else:
            raise ValueError("no command or url")
        return out

    def thread_params(
        self, spec: SessionSpec, *, persistent: bool = False,
    ) -> dict[str, Any]:
        """The parameters of the session's thread. ``persistent``: its turns
        run in Persistent mode (see :meth:`CodexClient.runs_persistent`)."""
        params: dict[str, Any] = {
            "cwd": spec.cwd,
            "model": spec.model or self.codex.model,
            # Per-session override (SessionSpec.extra, set from session
            # metadata ``codex_sandbox``) beats the global default — used by
            # review-loop verifier legs to enforce workspace-write.
            "sandbox": str(spec.extra.get("sandbox") or "") or self.codex.sandbox,
            "approvalPolicy": self.codex.approval_policy,
            # Approval requests go to the person, through Nerve's approval
            # cards. From codex-cli 0.175.0, an OpenAI session with
            # workspace-write and on-request approvals sends them to Codex's
            # own reviewer agent when this is unset.
            "approvalsReviewer": "user",
            "developerInstructions": spec.system_prompt + self._notes(persistent),
        }
        return params

    def _notes(self, persistent: bool = False) -> str:
        """The backend notes for this client: under Loom, whether it gets
        Loom's tools is whether the MCP gateway's catalog (external mode
        only) lists the ``loom`` server."""
        memory_backend = self.config.memory.backend
        if memory_backend != "loom":
            return _backend_notes(memory_backend, persistent=persistent)
        offered = bool(self._deps.managed_mcp) and any(
            getattr(server, "name", "") == "loom" for server in self._deps.external_mcp_servers()
        )
        return _backend_notes(memory_backend, offered, persistent=persistent)

    def map_effort(self, effort: str) -> str | None:
        return (self.codex.effort_map or {}).get(effort)

    def auth_hint(self) -> str:
        if self.codex.auth == "api_key":
            return (
                "configure codex.api_key (or codex.api_key_env) in config"
            )
        return f"run: CODEX_HOME={self._home_dir()} codex login"

    def resolve_api_key(self) -> str | None:
        if self.codex.api_key:
            return self.codex.api_key
        # Fall back to the top-level secret (config.local.yaml) nerve
        # already keeps for OpenAI, then the configured env var.
        if getattr(self.config, "openai_api_key", ""):
            return self.config.openai_api_key
        if self.codex.api_key_env:
            return os.environ.get(self.codex.api_key_env) or None
        return None

    def endpoint_overrides(self, headers: Mapping[str, str] | None = None) -> list[str]:
        """``--config`` overrides that send Codex to ``codex.base_url``.

        Codex sends ``POST <base_url>/responses``. The only key source is
        ``codex.api_key``: ``codex.api_key_env`` and ``openai_api_key`` can
        hold an OpenAI key, and the endpoint is a different service. With a
        key, the provider reads it from the child environment (``env_key``),
        so the key is never in argv. Without a key, Codex sends no
        credential. When :meth:`build_model_catalog` wrote a catalog file,
        ``model_catalog_json`` names it.

        ``headers``: the inference headers that each request of the process
        names, by header name (see :meth:`_endpoint_headers`). The provider
        reads each value from the child environment (``env_http_headers``)
        and sends it in one header, so the values are not in argv.
        """
        if not self.codex.base_url:
            return []
        base = f"model_providers.{_ENDPOINT_PROVIDER}"
        overrides = [
            f"model_provider={_toml_str(_ENDPOINT_PROVIDER)}",
            f"{base}.name={_toml_str('Nerve endpoint')}",
            f"{base}.base_url={_toml_str(self.codex.base_url)}",
            f'{base}.wire_api="responses"',
        ]
        if self.codex.api_key:
            overrides.append(f"{base}.env_key={_toml_str(_ENDPOINT_KEY_ENV)}")
        if self._catalog[1]:
            overrides.append(f"model_catalog_json={_toml_str(self._catalog[1])}")
        named = self._endpoint_headers(headers)
        if named:
            # A table value: for a header name in a quoted part of a dotted
            # key, Codex 0.164.0 sends no header.
            table = ", ".join(
                f"{_toml_str(name)}={_toml_str(_ENDPOINT_HEADER_ENVS[name])}"
                for name in named
            )
            overrides.append(f"{base}.env_http_headers={{{table}}}")
        return overrides

    def endpoint_env(self, headers: Mapping[str, str] | None = None) -> dict[str, str]:
        """The child environment for :meth:`endpoint_overrides`."""
        env: dict[str, str] = {}
        if self.codex.base_url and self.codex.api_key:
            env[_ENDPOINT_KEY_ENV] = self.codex.api_key
        for name, value in self._endpoint_headers(headers).items():
            env[_ENDPOINT_HEADER_ENVS[name]] = value
        return env

    def _endpoint_headers(self, headers: Mapping[str, str] | None) -> dict[str, str]:
        """The inference headers that the endpoint provider names.

        Only with ``codex.base_url``: Codex's own provider sends none. Only
        the principal, the trigger and the origin of ``headers``, which come
        from :mod:`nerve.inference_principal` and are valid header values.
        """
        if not self.codex.base_url or not headers:
            return {}
        return {
            name: value for name, value in headers.items()
            if name in _ENDPOINT_HEADER_ENVS and value
        }


class CodexClient(AgentClient):
    """One live ``codex app-server`` subprocess for one nerve session."""

    def __init__(self, backend: CodexBackend, spec: SessionSpec):
        self._backend = backend
        self._spec = spec
        config_overrides = backend.build_config_overrides(spec)
        env = backend.build_env(spec)
        if backend.codex.ultracode.enabled and spec.mcp.tools is None:
            # Child workers inherit the parent session's FULL MCP surface —
            # the Nerve bridge and external servers alike — with the same
            # permissions as the session itself (no worker-side tool
            # allowlist). Secrets still never touch worker argv: external
            # server configs reference synthetic environment names that the
            # stdio launcher resolves at server spawn.
            child_overrides = [
                value for value in config_overrides
                if value.startswith("mcp_servers.")
            ]
            # Ultracode is non-interactive (approval_policy=never), so every
            # inherited server needs an explicit approval mode or Codex marks
            # its child MCP calls as "user cancelled". Keep any mode the
            # parent already carries (parity); default the rest to approve.
            names = {
                value.removeprefix("mcp_servers.").split(".", 1)[0]
                for value in child_overrides
            }
            for name in sorted(names):
                prefix = f"mcp_servers.{name}.default_tools_approval_mode="
                if not any(v.startswith(prefix) for v in child_overrides):
                    child_overrides.append(prefix + '"approve"')
            # With codex.base_url, workers use the same endpoint provider.
            # The key and the inference headers stay in the inherited
            # environment (env_key / env_http_headers), never in argv.
            child_overrides += backend.endpoint_overrides(_session_headers(spec))
            # The features that the session's limit turns off (the ChatGPT
            # account's connectors under ``mcp_only``), off for workers too.
            # The servers of Codex's own config that it turns off are known
            # only after connect: the token broker hands them to each worker
            # (worker_limit_overrides).
            child_overrides += _limit_overrides(spec.mcp, ultracode=True)
            env["NERVE_CODEX_CHILD_CONFIG"] = json.dumps(child_overrides)
            port = backend._deps.gateway_port()
            if port:
                env["NERVE_MCP_WORKER_TOKEN_URL"] = (
                    f"http://127.0.0.1:{port}/api/codex/worker-token"
                )
        self._transport = CodexAppServerClient(
            bin_path=backend.codex.bin_path,
            cwd=spec.cwd,
            env=env,
            server_request_handler=self._handle_server_request,
            config_overrides=config_overrides,
        )
        self._thread_id: str | None = None
        self._turn_id: str | None = None
        self._resume_dropped = False
        # The servers of Codex's own config that the session is kept from,
        # read at connect; None until then.
        self._unlisted_servers: list[str] | None = None
        # Serving model as resolved for this thread; updated on
        # model/rerouted notifications.
        self.model: str = spec.model or backend.codex.model
        # The model the thread asks for. A reroute changes ``model`` for the
        # answer it serves, not what the next turn asks for, and a Daybreak
        # program belongs to the model asked for.
        self._thread_model: str = self.model
        # The chat's Daybreak switch (session metadata ``codex_daybreak``);
        # set_daybreak changes it for the turns that follow.
        self._daybreak: bool = spec.extra.get("daybreak") is True
        # The chat asks for Persistent mode (the session's effort pick). The
        # turns run in it when the model lists it (runs_persistent).
        self._persistent: bool = spec.extra.get("persistent") is True
        # The open ``sleep`` items (the main thread's and sub-agents'):
        # item id -> when it ends, on the monotonic clock.
        self._sleeps: dict[str, float] = {}
        # sleep item id -> when it started (ms), for what the rest says when
        # it ends.
        self._sleep_starts: dict[str, float] = {}
        # The agentMessage item whose text went out last, while nothing but
        # text followed it: the next answer starts a new paragraph.
        self._last_message: str | None = None
        # Codex's cyber policy refused the current turn.
        self._cyber_refusal = False
        # item id -> item payload from item/started (approval correlation
        # + fileChange fan-out bookkeeping).
        self._items: dict[str, dict] = {}
        # agentMessage item id -> its text so far, until item/completed. A
        # steered message stops the answer that Codex writes: the item never
        # completes, and its text goes back (SteerDelivered.retracted_text).
        self._open_messages: dict[str, str] = {}
        # agentMessage items that a steered message stopped: later deltas of
        # them are dropped.
        self._dropped_messages: set[str] = set()
        # clientUserMessageId of each message that steer() sent in this turn
        # and that is not in the conversation yet.
        self._steer_ids: set[str] = set()
        # The ids of steered messages whose userMessage item reached the
        # transport, also while the consumer of the turn lags behind.
        self._arrived_steers: set[str] = set()
        self._transport.on_notification = self._note_arrival
        # Latest thread/tokenUsage/updated for the active turn.
        self._turn_usage: dict | None = None
        # Cumulative `total` from the latest tokenUsage notification on this
        # client, kept across turns. It is the baseline for the next
        # notification. None until known.
        self._last_total: dict | None = None
        # This turn's usage: the sum of the increases in `total`.
        self._turn_counts: dict[str, int] | None = None
        # Model responses in this turn, reported as num_turns.
        self._turn_response_count: int = 0
        # Input tokens of the turn's latest model response.
        self._turn_context_tokens: int | None = None
        self._context_window: int | None = None
        self._ultracode_usage: dict[str, int] | None = None
        self._ultracode_estimated_cost: float = 0.0
        self._ultracode_worker_count = 0
        self._ultracode_priced_worker_count = 0
        self._ultracode_runs: set[str] = set()
        # Multi-agent v2 sub-agents of this thread (nested ones too), by
        # their thread id.
        self._subagents: dict[str, _SubAgent] = {}
        # Sub-agent tokens that no TurnCompleted has counted yet, by thread:
        # ``{"model": ..., "counts": {inputTokens, ...}}``. A sub-agent can
        # work between turns: its tokens go into the next turn.
        self._subagent_usage: dict[str, dict[str, Any]] = {}
        # Sub-agent notifications that start_turn took from the queue.
        self._held_notes: list[dict] = []
        self._effective_auth = "unknown"
        # model id -> advertised reasoning efforts (from model/list at
        # connect); empty until then, which leaves efforts unclamped.
        self._model_efforts: dict[str, list[str]] = {}

    # -- protocol --------------------------------------------------------- #

    @property
    def native_session_id(self) -> str | None:
        return self._thread_id

    @property
    def resume_dropped(self) -> bool:
        """True when the stored thread id could not be resumed and a
        fresh thread was started — the engine must clear the persisted
        native id (it re-persists the new one at turn end)."""
        return self._resume_dropped

    async def connect(self) -> None:
        await self._transport.start()
        await self._ensure_auth()
        await self._validate_live_model()

        spec = self._spec
        backend = self._backend
        params = backend.thread_params(spec, persistent=self.runs_persistent())
        unlisted = await self._unlisted_mcp_servers()
        self._unlisted_servers = unlisted
        if unlisted:
            # One key for each server: a whole ``mcp_servers`` table would
            # replace the servers that the session gets.
            params["config"] = {
                f"mcp_servers.{name}.enabled": False for name in unlisted
            }
        start_params = self._thread_start_params(params)

        response: dict | None = None
        if spec.resume_native_id:
            try:
                await self._transport.request(
                    "thread/read",
                    {"threadId": spec.resume_native_id, "includeTurns": False},
                )
            except CodexRpcError as e:
                if not _is_missing_thread_error(e):
                    raise
                if spec.fork:
                    raise ForkSourceMissingError(
                        f"Cannot fork missing Codex thread {spec.resume_native_id!r}"
                    ) from e
                logger.warning(
                    "Codex resume target %s is confirmed missing for session %s; "
                    "starting a fresh thread",
                    spec.resume_native_id[:12], spec.session_id,
                )
                self._resume_dropped = True
                response = await self._transport.request("thread/start", start_params)

        try:
            if response is not None:
                pass
            elif spec.resume_native_id and spec.fork:
                fork_params = {**params, "threadId": spec.resume_native_id}
                if spec.fork_last_turn_id:
                    fork_params["lastTurnId"] = spec.fork_last_turn_id
                response = await self._transport.request(
                    "thread/fork",
                    fork_params,
                )
            elif spec.resume_native_id:
                response = await self._transport.request(
                    "thread/resume",
                    {**params, "threadId": spec.resume_native_id},
                )
            else:
                response = await self._transport.request("thread/start", start_params)
        except CodexRpcError as e:
            # Resume-miss recovery: a wiped ~/.nerve/codex/sessions (or a
            # rollout the app-server refuses) must never brick the
            # session — fall back to a fresh thread and tell the engine
            # the old id was dropped.
            if not spec.resume_native_id or spec.fork or not _is_missing_thread_error(e):
                raise
            logger.warning(
                "Codex %s of %s failed for session %s (%s) — starting a "
                "fresh thread",
                "fork" if spec.fork else "resume",
                spec.resume_native_id[:12], spec.session_id, e,
            )
            self._resume_dropped = True
            response = await self._transport.request("thread/start", start_params)

        thread = response.get("thread") if isinstance(response, dict) else None
        thread_id = (thread or {}).get("id") if isinstance(thread, dict) else None
        if not thread_id:
            raise BackendError(
                f"codex thread/start returned no thread id: {response!r}"
            )
        self._thread_id = str(thread_id)
        if spec.resume_native_id and not self._resume_dropped:
            await self._align_saved_choice(thread)

    def worker_limit_overrides(self) -> list[str] | None:
        """The ``--config`` overrides that keep an Ultracode worker of this
        session from the servers of Codex's own config that the session is
        kept from, or ``None`` before :meth:`connect` read them.

        A worker reads the same config, and the session turns these servers
        off for its thread, which a worker's command line does not inherit.
        The answer is of the limit that this runtime was built with, which a
        change of the session's choice reaches only at the next turn.
        """
        selection = self._spec.mcp
        if selection.only is None and not selection.exclude:
            return []
        if self._unlisted_servers is None:
            return None
        return [f"mcp_servers.{name}.enabled=false" for name in self._unlisted_servers]

    async def _unlisted_mcp_servers(self) -> list[str]:
        """The MCP servers of Codex's own config (``config.toml`` of its home
        and of the project, ``codex.extra_config``) that the session is kept
        from. Nerve does not start the ones of its own config that are left
        out; these it has to turn off. An error stops the session: it must not
        run with a server that it is kept from."""
        selection = self._spec.mcp
        if selection.only is None and not selection.exclude:
            return []
        response = await self._transport.request(
            "config/read", {"includeLayers": False, "cwd": self._spec.cwd},
        )
        config = response.get("config") if isinstance(response, dict) else None
        if not isinstance(config, dict):
            raise BackendError("Codex did not tell its MCP servers (config/read)")
        unlisted = sorted(
            name for name, server in (config.get("mcp_servers") or {}).items()
            if not selection.allows(name) and (server or {}).get("enabled") is not False
        )
        for name in unlisted:
            if not self._backend._TOML_KEY_RE.match(name):
                raise BackendError(
                    f"This session is kept from the MCP server {name!r} of Codex's "
                    "config.toml, and Nerve cannot turn it off: the name has a "
                    "character other than A-Z, a-z, 0-9, '_' and '-'. Rename it."
                )
        return unlisted

    async def _validate_live_model(self) -> None:
        """Confirm the selected model against the authenticated app-server.

        Hidden catalog entries count (GPT-6 Astra is hidden upstream), as
        do the configured ``codex.models``; the model's advertised
        reasoning efforts are kept for :meth:`start_turn` to clamp against.
        """
        try:
            response = await self._transport.request(
                "model/list", {"includeHidden": True},
            )
        except CodexRpcError as e:
            raise BackendError(
                f"Codex model discovery failed; the app-server protocol is "
                f"not compatible: {e}"
            ) from e
        catalog = self._backend.catalog(_catalog_entries(response))
        self._model_efforts = catalog["efforts"]
        self._backend.note_access_programs(catalog)
        allowed = catalog["allowed"]
        if catalog["listed"] and self.model not in allowed:
            raise BackendError(
                f"Codex model {self.model!r} is unavailable for the current "
                f"account (available: {catalog['offered'] or allowed})"
            )

    def runs_persistent(self) -> bool:
        """Whether the turns run in Codex's Persistent mode: the chat asks
        for it, and the catalog entry of the thread's model lists it. A model
        that does not list it refuses a turn that asks for it."""
        return self._persistent and PERSISTENT in self._thread_efforts()

    def _thread_efforts(self) -> list[str]:
        """The efforts that the thread's model takes. A turn asks for that
        model, also after a reroute: the model that served the last answer
        (``model``) does not decide the effort of the next turn."""
        return self._model_efforts.get(self._thread_model) or []

    def turn_effort(self) -> str | None:
        """The reasoning effort for the next turn.

        Persistent mode when the turns run in it (:meth:`runs_persistent`).
        Else the session's effort, clamped to the model: also for a chat that
        asks for Persistent mode on a model without it.

        The mode ends with the client that ran it. A change of the session's
        pick builds a new client, which resumes the thread by naming its
        model, and Codex then starts the thread at its configured effort, not
        at the effort of its last turn (measured with codex-cli 0.177.4).
        """
        if self.runs_persistent():
            return PERSISTENT
        if self._persistent:
            logger.info(
                "Codex model %s does not list Persistent mode; session %s "
                "runs at its default effort",
                self._thread_model, self._spec.session_id[:8],
            )
        effort = self._backend.map_effort(self._spec.effort)
        clamped = clamp_effort(effort, self._thread_efforts())
        if clamped != effort:
            logger.info(
                "Codex model %s does not advertise effort %r; sending %r",
                self._thread_model, effort, clamped,
            )
        return clamped

    # -- Daybreak --------------------------------------------------------- #

    async def set_daybreak(self, enabled: bool) -> None:
        """Set the chat's Daybreak switch for the turns that start from now.

        The program goes with each ``turn/start``, so the switch needs no new
        runtime.
        """
        if enabled == self._daybreak:
            return
        self._daybreak = enabled
        await self._save_daybreak_choice()

    def _turn_program(self) -> str | None:
        """The cyber access program that the next turn asks for: with the
        switch on, the program of the thread's model. ``None`` with the
        switch off: the request is then what it was before the switch
        existed."""
        if not self._daybreak:
            return None
        return self._backend.daybreak_program(self._thread_model)

    async def turn_refusal(self) -> str | None:
        """Why the next turn must not be sent, or ``None``.

        The chat's Daybreak switch is on and the thread's model has no
        program for the signed-in account: running the turn without the
        program is not what the person asked for. The backend's copy of the
        catalog can come from another app-server, so before it refuses this
        reads the catalog again on its own runtime.
        """
        if not self._daybreak or self._turn_program() is not None:
            return None
        await self._reread_access_programs()
        if self._turn_program() is not None:
            return None
        return (
            "Daybreak is on for this chat, but "
            f"{daybreak.no_program(self._thread_model)}. Turn Daybreak off or "
            "choose another model."
        )

    async def _reread_access_programs(self) -> None:
        """Read the catalog again on this runtime, for its access programs.
        A read that fails (an error answer, no answer in time, a runtime
        that died) leaves what the backend knows."""
        try:
            response = await self._transport.request(
                "model/list", {"includeHidden": True}, timeout=10.0,
            )
        except (CodexRpcError, TransportDiedError) as e:
            logger.warning(
                "Codex session %s: the model catalog could not be read "
                "again: %s", self._spec.session_id[:8], e,
            )
            return
        self._backend.note_access_programs(
            self._backend.catalog(_catalog_entries(response)),
        )

    def _thread_start_params(self, params: dict[str, Any]) -> dict[str, Any]:
        """The ``thread/start`` parameters: with the switch on, Codex also
        saves the choice on the thread (see :meth:`_save_daybreak_choice`).
        A catalog without access-program metadata is a Codex that does not
        know the field."""
        if self._daybreak and self._backend._access_metadata:
            return {**params, "daybreakEnabled": True}
        return params

    async def _align_saved_choice(self, thread: dict[str, Any]) -> None:
        """Bring the choice saved on a resumed or forked thread in line with
        the chat's switch.

        ``thread/resume`` and ``thread/fork`` take no Daybreak field; their
        answer says what the thread has saved (``daybreakEnabled``). A thread
        can say ``true`` for a chat whose switch is off: the switch went off
        while the chat had no runtime, or the thread is a fork of one that
        had it. Nothing is sent when the two agree, so a chat that never used
        Daybreak gets the requests it always got.
        """
        saved = thread.get("daybreakEnabled") is True
        if saved != self._daybreak:
            await self._save_daybreak_choice()

    async def _save_daybreak_choice(self) -> None:
        """Save the switch on the Codex thread, best effort.

        Codex's own helper agents read the choice there. It selects no
        turn's program, so a failure is logged and nothing else.
        """
        if not self._thread_id or not self._backend._access_metadata:
            return
        try:
            await self._transport.request("thread/metadata/update", {
                "threadId": self._thread_id,
                "daybreakEnabled": self._daybreak,
            }, timeout=10.0)
        except (CodexRpcError, TransportDiedError) as e:
            logger.warning(
                "Codex did not save the Daybreak choice of session %s on its "
                "thread: %s", self._spec.session_id[:8], e,
            )

    def _daybreak_would_help(self, turn_error: Any) -> bool:
        """Whether a failed turn is a cyber-policy refusal in a chat that has
        the switch off and a model with a program."""
        return (
            (self._cyber_refusal or _is_cyber_refusal(turn_error))
            and not self._daybreak
            and self._backend.daybreak_program(self._thread_model) is not None
        )

    async def _ensure_auth(self) -> None:
        """Best-effort auth check with a clear operator hint.

        An api-key config logs in automatically (persisted in
        CODEX_HOME/auth.json); ChatGPT auth must be done once manually.
        With ``codex.base_url`` there is no Codex login: the endpoint gets
        the provider key or no credential, and turns are priced as API use.
        """
        backend = self._backend
        if backend.codex.base_url:
            self._effective_auth = "api_key"
            return
        try:
            account = await self._transport.request("account/read", {})
        except CodexRpcError as e:
            raise BackendError(f"Codex authentication check failed: {e}") from e
        if isinstance(account, dict) and account.get("account"):
            account_obj = account.get("account") or {}
            account_type = (
                account_obj.get("type") if isinstance(account_obj, dict) else None
            )
            self._effective_auth = backend._normalize_auth_mode(account_type)
            if self._effective_auth not in ("unknown", backend.codex.auth):
                logger.warning(
                    "Codex configured auth=%s but isolated home is logged in "
                    "with %s; billing follows the effective account",
                    backend.codex.auth, self._effective_auth,
                )
            return

        if backend.codex.auth == "api_key":
            api_key = backend.resolve_api_key()
            if api_key:
                try:
                    await self._transport.request(
                        "account/login/start",
                        {"type": "apiKey", "apiKey": api_key},
                    )
                    logger.info("Codex: logged in with API key")
                    self._effective_auth = "api_key"
                    return
                except CodexRpcError as e:
                    raise BackendError(
                        f"Codex API-key login failed: {e}"
                    ) from e
        raise BackendError(
            "Codex is not authenticated. To fix: " + backend.auth_hint()
        )

    async def start_turn(self, turn: TurnInput) -> None:
        if not self._thread_id:
            raise BackendError("codex client has no thread")
        # Before anything else: a turn that Daybreak refuses is not sent. The
        # engine asks turn_refusal first, so this is the last line of defence.
        refusal = await self.turn_refusal()
        if refusal:
            raise TurnRefusedError(refusal)
        program = self._turn_program()
        self._reset_turn_usage_accounting()
        self._last_error = None
        self._cyber_refusal = False
        self._items.clear()
        self._open_messages.clear()
        self._dropped_messages.clear()
        self._steer_ids.clear()
        self._arrived_steers.clear()
        self._sleeps.clear()
        self._sleep_starts.clear()
        self._last_message = None
        self._ultracode_usage = None
        self._ultracode_estimated_cost = 0.0
        self._ultracode_worker_count = 0
        self._ultracode_priced_worker_count = 0
        self._ultracode_runs.clear()
        # Drain notifications that straggled in after the previous turn
        # (late tokenUsage updates etc.) so they can't bleed into this one.
        # Another thread's notifications can be a sub-agent's work:
        # receive_turn maps them first, in order (a spawn that one of them
        # makes names the threads of the next ones).
        while not self._transport.notifications.empty():
            try:
                note = self._transport.notifications.get_nowait()
            except Exception:
                break
            thread = (note.get("params") or {}).get("threadId")
            if thread and str(thread) != self._thread_id:
                self._held_notes.append(note)
            else:
                self._take_usage_baseline(note)

        params: dict[str, Any] = {
            "threadId": self._thread_id,
            "input": self._build_input_items(turn),
        }
        effort = self.turn_effort()
        if effort:
            params["effort"] = effort
        if program:
            params["cyberAccessProgram"] = program
        if not _runs_commands(self._spec.mcp):
            # No environment to run anything in. It holds for the turns that
            # follow and for sub-agents, and ends with this process: a session
            # whose limit is lifted gets a new one.
            params["environments"] = []

        response = await self._transport.request("turn/start", params)
        if program:
            logger.info(
                "Codex session %s: turn sent on %s with cyber access program %s",
                self._spec.session_id[:8], self._thread_model, program,
            )
        turn_obj = response.get("turn") if isinstance(response, dict) else None
        self._turn_id = (
            str(turn_obj["id"])
            if isinstance(turn_obj, dict) and turn_obj.get("id")
            else None
        )

    def _build_input_items(self, turn: TurnInput) -> list[dict[str, Any]]:
        items: list[dict[str, Any]] = []
        text = turn.text or ""
        notes: list[str] = []

        for att in (turn.images or []) + (turn.documents or []):
            if att.get("type") == "text_file":
                fname = att.get("filename", "file")
                content = att.get("content", "")
                notes.append(f"--- Attached: {fname} ---\n{content}")
                continue
            media_type = att.get("media_type") or ""
            if media_type == "application/pdf":
                local_path = att.get("path")
                if local_path:
                    notes.append(
                        "[PDF attachment preserved locally at "
                        f"{local_path}. Read or convert that file with local "
                        "tools; the app-server has no native PDF input type.]"
                    )
                else:
                    notes.append(
                        "[A PDF attachment could not be delivered: the Codex "
                        "backend does not support document inputs. Ask the "
                        "user for the content as text if needed.]"
                    )
                continue
            if att.get("path"):
                items.append({"type": "localImage", "path": str(att["path"])})
                continue
            data = att.get("data", "")
            err = validate_image_data(data, media_type)
            if err:
                logger.warning(
                    "Skipping invalid image for session %s: %s",
                    self._spec.session_id[:8], err,
                )
                notes.append(f"[Image skipped: {err}]")
                continue
            items.append({
                "type": "image",
                "url": f"data:{media_type};base64,{data}",
            })

        if notes:
            text = "\n\n".join(filter(None, [text] + notes))
        # Text goes first so the model reads the instruction before
        # attachments — insert rather than append.
        if text:
            items.insert(0, {"type": "text", "text": text})
        if not items:
            items.append({"type": "text", "text": ""})
        return items

    async def receive_turn(self) -> AsyncIterator[ev.AgentEvent]:
        """Yield normalized events until this turn completes.

        Per-notification idle timeout mirrors the Claude path: a silent
        app-server raises ``asyncio.TimeoutError`` into the engine's
        hung-client retry path — unless it waits for the person (an
        approval or a question pending on the session's hub), when the
        wait goes on. The time of an open ``sleep`` item is no silence
        either (:meth:`_sleep_allowance`). Terminates on ``turn/completed``
        regardless of status (completed / interrupted / failed) so the
        /stop flow's graceful wait works.
        """
        idle_timeout = (
            float(self._backend.codex.turn_idle_timeout_seconds)
            or self._spec.idle_timeout
        )
        # The thread model is serving this turn — surface it for
        # serving-model tracking (parity with AssistantMessage.model).
        yield ev.ModelObserved(model=self.model)

        held, self._held_notes = self._held_notes, []
        for note in held:
            for event in await self._route_note(note, in_turn=True):
                yield event

        deferred = False  # an idle-timeout deferral was logged
        while True:
            if self._transport.notifications.empty() and not self._transport.is_alive():
                raise TransportDiedError("codex app-server died mid-turn")
            try:
                if idle_timeout and idle_timeout > 0:
                    note = await asyncio.wait_for(
                        self._transport.notifications.get(),
                        timeout=idle_timeout + self._sleep_allowance(),
                    )
                else:
                    note = await self._transport.notifications.get()
            except asyncio.TimeoutError:
                # A cancelled Queue.get() loses nothing: waiting again is safe.
                if defer_idle_timeout(
                    self._spec.interactive, self._spec.session_id,
                    logged=deferred,
                ):
                    deferred = True
                    continue
                logger.warning(
                    "codex idle timeout (%ds) for session %s — no "
                    "notification received; treating app-server as hung",
                    idle_timeout, self._spec.session_id,
                )
                raise
            deferred = False

            if note.get("method") == "__transport_died__":
                raise TransportDiedError(
                    "codex app-server died mid-turn"
                )

            for event in await self._route_note(note, in_turn=True):
                yield event
                if isinstance(event, ev.TurnCompleted):
                    return

    def _sleep_allowance(self) -> float:
        """The seconds until the last open ``sleep`` item ends, 0 with none.

        Codex's model can wait inside a turn with its sleep tool (it does in
        Persistent mode), and the app-server sends nothing until the sleep
        ends. That time is added to the idle timeout, so the silence of a
        sleep is no hang, and a sleep that does not end on time still is one.
        Codex bounds one sleep (:data:`_MAX_SLEEP_SECONDS`), so the wait
        stays bounded.
        """
        if not self._sleeps:
            return 0.0
        return max(0.0, max(self._sleeps.values()) - time.monotonic())

    async def _route_note(
        self, note: dict, *, in_turn: bool,
    ) -> list[ev.AgentEvent]:
        """The events of one notification, by the thread that it is about.

        A sub-agent's thread: its own mapping (sidechain events). This
        client's thread: mapped while a turn runs (``in_turn``), except a
        notification of another turn (a straggler of an interrupted turn).
        Notifications with no thread (rate limits) count as this client's.
        Another thread that no sub-agent has: dropped.
        """
        method = note.get("method", "")
        params = note.get("params", {}) or {}
        thread = params.get("threadId")
        if thread and self._thread_id and str(thread) != self._thread_id:
            agent = self._subagents.get(str(thread))
            if agent is None:
                logger.debug("codex: dropping %s of unknown thread", method)
                return []
            return await self._map_subagent_note(agent, method, params)
        note_turn = params.get("turnId")
        if not in_turn or (note_turn and self._turn_id and note_turn != self._turn_id):
            logger.debug("codex: dropping stale notification %s", method)
            self._take_usage_baseline(note)
            return []
        return await self._map_notification(method, params)

    async def _map_subagent_note(
        self, agent: _SubAgent, method: str, params: dict,
    ) -> list[ev.AgentEvent]:
        """One notification of a sub-agent's thread.

        Its turns are the runs of one agent task (the task id is its thread
        id): ``turn/started`` starts or resumes it, ``turn/completed`` ends
        it, with the turn's last answer as the result. Its items become
        sidechain events of its Agent call, and its tokenUsage becomes
        ``SubagentUsage``. Deltas are not mapped: an item's whole text comes
        with ``item/completed``.
        """
        if method == "turn/started":
            turn = params.get("turn") or {}
            agent.turn_id = str(turn.get("id") or "") or None
            agent.last_text = ""  # a new run: its answer is its own
            return [ev.SystemEvent(subtype="task_started", data={
                "task_id": agent.thread_id,
                "tool_use_id": agent.spawn_id,
                "task_type": "local_agent",
                "description": agent.name,
                "is_backgrounded": True,
            })]
        if method == "turn/completed":
            turn = params.get("turn") or {}
            agent.turn_id = None
            raw_status = str(turn.get("status") or "completed").lower()
            data: dict[str, Any] = {
                "task_id": agent.thread_id,
                "tool_use_id": agent.spawn_id,
                "status": _SUBAGENT_TURN_STATUS.get(raw_status, "completed"),
            }
            text = _final_answer(turn) or agent.last_text
            if raw_status == "failed":
                terr = turn.get("error")
                text = str(
                    (terr.get("message") if isinstance(terr, dict) else terr)
                    or "turn failed"
                )
            if text:
                data["summary"] = text
                if raw_status == "completed":
                    data["result"] = text
            return [ev.SystemEvent(subtype="task_notification", data=data)]
        if method == "item/started":
            return await self._map_item_started(
                params.get("item") or {}, owner=agent, params=params,
            )
        if method == "item/completed":
            return await self._map_item_completed(
                params.get("item") or {}, owner=agent, params=params,
            )
        if method == "thread/tokenUsage/updated":
            return self._subagent_token_usage(agent, params.get("tokenUsage"))
        return []

    def _subagent_spawn(
        self, item: dict, spawner: _SubAgent | None,
    ) -> list[ev.AgentEvent]:
        """A ``subAgentActivity`` item: a ``started`` one is a spawn, once.

        The spawn is an Agent call (it persists as a tool_call block and
        makes the agent's record), its start, and its launch receipt: the
        agent runs in the background, as its own thread, and that thread id
        is its task id. ``spawner`` is the sub-agent that spawned it (a
        nested spawn), ``None`` for this client's thread. The other kinds
        add nothing: the sub-agent's own turns tell its runs and its end.
        """
        call_id = str(item.get("id") or "")
        thread = str(item.get("agentThreadId") or "")
        if (
            str(item.get("kind") or "") != "started"
            or not call_id or not thread or thread in self._subagents
        ):
            return []
        path = str(item.get("agentPath") or "")
        name = path.rstrip("/").rsplit("/", 1)[-1] or "agent"
        model = str(item.get("model")) if item.get("model") else None
        self._subagents[thread] = _SubAgent(
            thread_id=thread, spawn_id=call_id, name=name, model=model,
        )
        parent = spawner.spawn_id if spawner is not None else None
        return [
            ev.ToolUse(
                tool_use_id=call_id,
                name="Agent",
                input={
                    "name": name,
                    "description": name,
                    "model": model,
                    "agent_path": path,
                    "run_in_background": True,
                },
                parent_tool_use_id=parent,
            ),
            ev.SubagentStarted(
                tool_use_id=call_id,
                subagent_type="agent",
                description=name,
                model=model,
                parent_tool_use_id=parent,
            ),
            ev.ToolResult(
                tool_use_id=call_id,
                content=f"Started the sub-agent {path or name}.",
                structured={"status": "async_launched", "agentId": thread},
                parent_tool_use_id=parent,
            ),
        ]

    def _subagent_token_usage(
        self, agent: _SubAgent, usage: Any,
    ) -> list[ev.AgentEvent]:
        """A sub-agent's tokenUsage: one model call of it, when its total
        increased. The tokens wait for the next TurnCompleted, which counts
        them in the turn's usage and cost."""
        if not isinstance(usage, dict) or not isinstance(usage.get("total"), dict):
            return []
        total = usage["total"]
        last = usage.get("last") if isinstance(usage.get("last"), dict) else {}
        increase = _usage_increase(total, last, agent.last_total)
        agent.last_total = total
        if not any(increase.values()):
            return []
        model = agent.model or self.model
        entry = self._subagent_usage.setdefault(agent.thread_id, {
            "model": model, "counts": dict.fromkeys(_USAGE_KEYS, 0),
        })
        for key in _USAGE_KEYS:
            entry["counts"][key] += increase[key]
        agent.calls += 1
        call = self._normalize_usage(increase)
        return [ev.SubagentUsage(
            parent_tool_use_id=agent.spawn_id,
            message_id=f"{agent.thread_id}:{agent.calls}",
            model=model,
            usage={
                "input_tokens": call.input_tokens,
                "output_tokens": call.output_tokens,
                "cache_read_input_tokens": call.cache_read_tokens,
                "cache_creation_input_tokens": 0,
            },
            cost_usd=compute_cost(model, call, self._backend.codex.pricing),
        )]

    # -- notification mapping -------------------------------------------- #

    async def _map_notification(
        self, method: str, params: dict,
    ) -> list[ev.AgentEvent]:
        out: list[ev.AgentEvent] = []

        if method == "item/agentMessage/delta":
            delta = params.get("delta") or params.get("text") or ""
            item_id = str(params.get("itemId") or "")
            if delta and item_id not in self._dropped_messages:
                text = self._paragraph(item_id) + str(delta)
                if item_id:
                    self._open_messages[item_id] = (
                        self._open_messages.get(item_id, "") + text
                    )
                out.append(ev.TextDelta(text=text))

        elif method in (
            "item/reasoning/textDelta",
            "item/reasoning/summaryTextDelta",
        ):
            delta = params.get("delta") or params.get("text") or ""
            if delta:
                out.append(ev.ThinkingDelta(text=str(delta)))

        elif method == "item/started":
            out.extend(await self._map_item_started(
                params.get("item") or {}, params=params,
            ))

        elif method == "item/completed":
            out.extend(await self._map_item_completed(
                params.get("item") or {}, params=params,
            ))

        elif method == "thread/tokenUsage/updated":
            usage = params.get("tokenUsage") or {}
            if isinstance(usage, dict):
                self._turn_usage = usage
                new_call = self._record_token_usage(usage)
                window = usage.get("modelContextWindow")
                if isinstance(window, int) and window > 0:
                    self._context_window = window
                if new_call and self._turn_context_tokens is not None:
                    out.append(ev.ContextObserved(
                        tokens=self._turn_context_tokens,
                        max_tokens=self._context_window,
                    ))

        elif method == "model/rerouted":
            new_model = params.get("toModel") or params.get("model")
            if new_model:
                self.model = str(new_model)
                out.append(ev.ModelObserved(model=self.model))

        elif method == "item/plan/delta":
            out.append(ev.SystemEvent(subtype="codex_plan", data=params))

        elif method == "item/commandExecution/outputDelta":
            delta = params.get("delta") or params.get("text") or ""
            if delta:
                out.append(ev.ToolOutputDelta(
                    tool_use_id=str(params.get("itemId") or "") or None,
                    content=str(delta),
                ))

        elif method == "account/rateLimits/updated":
            if isinstance(params.get("rateLimits"), dict):
                self._backend._rate_limits = params["rateLimits"]
            out.append(ev.SystemEvent(subtype="codex_rate_limits", data=params))

        elif method in ("thread/compacted", "mcpServer/startupProgress"):
            out.append(ev.SystemEvent(subtype="codex_status", data={
                "method": method, **params,
            }))

        elif method == "turn/completed":
            turn_id = ((params.get("turn") or {}).get("id"))
            if turn_id and self._turn_id and str(turn_id) != self._turn_id:
                logger.debug(
                    "codex: dropping stale turn/completed for %s", turn_id,
                )
            else:
                out.append(self._map_turn_completed(params))

        elif method == "error":
            message = self._error_message(params)
            if params.get("willRetry"):
                logger.info("codex retryable error: %s", message)
                out.append(ev.SystemEvent(
                    subtype="codex_error",
                    data={"message": message, "will_retry": True},
                ))
            else:
                # Non-retryable errors are followed by turn/completed
                # (status=failed) — remember the message for it, surface
                # a system event meanwhile.
                logger.warning("codex error: %s", message)
                self._last_error = message
                self._cyber_refusal = _is_cyber_refusal(params.get("error"))
                out.append(ev.SystemEvent(
                    subtype="codex_error",
                    data={"message": message, "will_retry": False},
                ))

        elif method in (
            "turn/started",
            "thread/started",
            "item/fileChange/outputDelta",
            "item/fileChange/patchUpdated",
            "item/mcpToolCall/progress",
            "serverRequest/resolved",
        ):
            pass  # consumed elsewhere / intentionally ignored

        else:
            logger.debug("codex: unhandled notification %s", method)

        if any(isinstance(event, (ev.ToolUse, ev.ThinkingDelta)) for event in out):
            # A tool call or reasoning ends the text in the chat: the next
            # answer starts a text of its own.
            self._last_message = None
        return out

    def _paragraph(self, item_id: str) -> str:
        """A blank line when the text of answer ``item_id`` directly follows
        the text of another answer of the turn, else nothing.

        Codex sends each answer of a turn as an item of its own: a progress
        note, a message sent while the turn stays open, the final answer.
        The chat shows them as one text, so without the blank line two of
        them run together.
        """
        if not item_id:
            return ""
        previous, self._last_message = self._last_message, item_id
        return "\n\n" if previous and previous != item_id else ""

    _last_error: str | None = None

    @staticmethod
    def _error_message(params: dict) -> str:
        err = params.get("error")
        if isinstance(err, dict):
            return str(err.get("message") or err)
        return str(err or params.get("message") or "unknown codex error")

    def _collab_call_id(self, item_id: str) -> str:
        """The tool-use id of a collab agent call: its item id, or a fresh
        ``codex-agent-<hex>`` when the item carries none (remembered so the
        matching completion reuses it; a shared fallback would merge agents)."""
        if item_id:
            return item_id
        call_id = f"codex-agent-{uuid.uuid4().hex[:8]}"
        self.__dict__.setdefault("_collab_unnamed", collections.deque()).append(call_id)
        return call_id

    def _collab_result_id(self, item_id: str) -> str:
        """The tool-use id a collab agent's completion settles (pairs an
        id-less completion with the oldest id-less start)."""
        if item_id:
            return item_id
        pending = self.__dict__.get("_collab_unnamed")
        if pending:
            return pending.popleft()
        return f"codex-agent-{uuid.uuid4().hex[:8]}"

    async def _map_item_started(
        self, item: dict, owner: _SubAgent | None = None,
        params: dict | None = None,
    ) -> list[ev.AgentEvent]:
        """The events of an ``item/started``. ``owner``: the sub-agent whose
        thread the item is on (its events become sidechain events), ``None``
        for this client's thread. ``params``: the notification's own fields."""
        item_id = str(item.get("id") or "")
        item_type = str(item.get("type") or "")
        if item_id:
            self._items[item_id] = item
        out: list[ev.AgentEvent] = []

        if item_type == "userMessage":
            if owner is None:
                out.extend(self._steer_delivered(item))
        elif item_type == "subAgentActivity":
            out.extend(self._subagent_spawn(item, owner))
        elif item_type == "commandExecution":
            out.append(ev.ToolUse(
                tool_use_id=item_id or None,
                name="Bash",
                input={
                    "command": self._command_str(item),
                    "cwd": item.get("cwd"),
                },
            ))
        elif item_type == "fileChange":
            for n, change in enumerate(self._changes(item)):
                path = str(change.get("path") or "")
                # Pre-image snapshot for the diff panel. The live probe
                # showed item/started fires POST-apply on the real
                # app-server, so the disk already holds the new content —
                # reconstruct the before-text by reverse-applying the
                # change's unified diff (verification-first: a pre-apply
                # timing simply fails the reverse and the disk content IS
                # the pre-image). No diff on this event yet → defer to
                # item/completed, which carries the full changes[].
                if change.get("diff"):
                    await self._snapshot_pre_image(path, change)
                out.append(ev.ToolUse(
                    tool_use_id=self._change_id(item_id, n),
                    name="Edit",
                    input={
                        "file_path": path,
                        "kind": self._change_kind(change) or None,
                    },
                ))
        elif item_type == "mcpToolCall":
            out.append(ev.ToolUse(
                tool_use_id=item_id or None,
                name=self._mcp_tool_name(item),
                input=self._mcp_tool_input(item),
            ))
        elif item_type == "webSearch":
            out.append(ev.ToolUse(
                tool_use_id=item_id or None,
                name="WebSearch",
                input={"query": item.get("query", "")},
            ))
        elif (
            item_type == "collabAgentToolCall"
            and str(item.get("tool") or "") not in _COLLAB_SPAWN_TOOLS
        ):
            # wait, sendInput, closeAgent, ...: a tool call, not an agent.
            out.append(ev.ToolUse(
                tool_use_id=item_id or None,
                name=_collab_tool_name(str(item.get("tool") or "")),
                input={
                    key: value for key, value in (
                        ("receivers", item.get("receiverThreadIds")),
                        ("prompt", item.get("prompt")),
                    ) if value
                },
            ))
        elif item_type == "collabAgentToolCall":
            # A collab agent lives inside the turn: an Agent call (so the
            # spawn persists as a tool_call block and becomes a foreground
            # agent record), then its start. Its item/completed result
            # settles it.
            call_id = self._collab_call_id(item_id)
            prompt = str(item.get("prompt") or "")
            model = str(item.get("model")) if item.get("model") else None
            subagent_type = str(item.get("tool") or "Agent")
            out.append(ev.ToolUse(
                tool_use_id=call_id,
                name="Agent",
                input={
                    "description": prompt[:200],
                    "prompt": prompt,
                    "model": model,
                    "subagent_type": subagent_type,
                    "run_in_background": False,
                },
            ))
            out.append(ev.SubagentStarted(
                tool_use_id=call_id,
                subagent_type=subagent_type,
                description=prompt or "Codex subagent",
                model=model,
            ))
        elif item_type == "dynamicToolCall":
            out.append(ev.ToolUse(
                tool_use_id=item_id or None,
                name=str(item.get("tool") or "DynamicTool"),
                input=item.get("arguments") if isinstance(item.get("arguments"), dict) else {},
            ))
        elif item_type == "sleep":
            # The model waits inside the turn (Codex's sleep tool: a model
            # that has it can call it in any turn, and does in Persistent
            # mode). The call shows as a rest that ends at a given time, and
            # its length is no silence of a hung app-server
            # (_sleep_allowance).
            seconds = min(_sleep_seconds(item), _MAX_SLEEP_SECONDS)
            started_ms = _stamp(params or {}, item, "startedAtMs")
            if item_id:
                self._sleeps[item_id] = time.monotonic() + seconds
                if started_ms:
                    self._sleep_starts[item_id] = started_ms
            out.append(ev.ToolUse(
                tool_use_id=item_id or None,
                name="Sleep",
                input={
                    "duration_ms": int(seconds * 1000),
                    "until": _sleep_end(started_ms, seconds),
                },
            ))
        elif owner is None and (
            "plan" in item_type.lower() or "todo" in item_type.lower()
        ):
            out.append(ev.SystemEvent(subtype="codex_plan", data=item))
        # agentMessage/reasoning items stream via their delta
        # notifications; nothing to emit at start.
        return self._owned(out, owner)

    @staticmethod
    def _owned(
        events: list[ev.AgentEvent], owner: _SubAgent | None,
    ) -> list[ev.AgentEvent]:
        """``events`` as sidechain events of ``owner``'s Agent call (the
        ones that name no parent yet), or unchanged for this client's
        thread."""
        if owner is not None:
            for event in events:
                if (
                    hasattr(event, "parent_tool_use_id")
                    and getattr(event, "parent_tool_use_id") is None
                ):
                    event.parent_tool_use_id = owner.spawn_id  # type: ignore[union-attr]
        return events

    async def _map_item_completed(
        self, item: dict, owner: _SubAgent | None = None,
        params: dict | None = None,
    ) -> list[ev.AgentEvent]:
        """The events of an ``item/completed`` (``owner`` and ``params`` as
        for :meth:`_map_item_started`). A sub-agent's answer and reasoning
        are mapped here, whole, not from their deltas."""
        item_id = str(item.get("id") or "")
        item_type = str(item.get("type") or "")
        started = self._items.pop(item_id, None)
        out: list[ev.AgentEvent] = []

        if item_type == "agentMessage" and owner is not None:
            text = str(item.get("text") or "")
            if text:
                owner.last_text = text
                out.append(ev.TextDelta(text=text))
        elif item_type == "agentMessage":
            streamed = self._open_messages.pop(item_id, None)
            text = str(item.get("text") or "")
            if (
                item.get("delivery") == "async" and text and streamed is None
                and item_id not in self._dropped_messages
            ):
                # A message of Codex's asynchronous message tool: the model
                # writes to the person while the turn stays open. It comes
                # whole, with no deltas.
                out.append(ev.TextDelta(text=self._paragraph(item_id) + text))
        elif item_type == "sleep":
            self._sleeps.pop(item_id, None)
            note = params or {}
            started_ms = (
                self._sleep_starts.pop(item_id, None)
                or _stamp(note, item, "startedAtMs")
            )
            out.append(ev.ToolResult(
                tool_use_id=item_id or None,
                content=_sleep_result(
                    _sleep_seconds(item), started_ms,
                    _stamp(note, item, "completedAtMs"),
                ),
                is_error=False,
            ))
        elif item_type == "reasoning" and owner is not None:
            parts = item.get("summary") or item.get("content") or []
            text = "\n\n".join(p for p in parts if isinstance(p, str) and p)
            if text:
                out.append(ev.ThinkingDelta(text=text))
        elif item_type == "userMessage":
            if owner is None:
                out.extend(self._steer_delivered(item))
        elif item_type == "subAgentActivity":
            out.extend(self._subagent_spawn(item, owner))
        elif item_type == "commandExecution":
            exit_code = item.get("exitCode")
            is_error = isinstance(exit_code, int) and exit_code != 0
            output = str(item.get("aggregatedOutput") or "")
            if owner is None:
                self._capture_ultracode_accounting(output)
            if isinstance(exit_code, int):
                output = output or ""
                output += ("" if not output or output.endswith("\n") else "\n")
                output += f"(exit code {exit_code})" if is_error else ""
            out.append(ev.ToolResult(
                tool_use_id=item_id or None,
                content=output.rstrip("\n") or "(no output)",
                is_error=is_error,
            ))
        elif item_type == "fileChange":
            failed = str(item.get("status") or "").lower() == "failed"
            changes = self._changes(item) or self._changes(started or {})
            for n, change in enumerate(changes):
                # Deferred snapshot: item/started carried no diff for this
                # path (mark_snapshotted dedupes when it did).
                await self._snapshot_pre_image(
                    str(change.get("path") or ""), change,
                )
                diff = str(change.get("diff") or "")
                out.append(ev.ToolResult(
                    tool_use_id=self._change_id(item_id, n),
                    content=diff or f"({self._change_kind(change) or 'change'} applied)",
                    is_error=failed,
                ))
        elif item_type == "mcpToolCall":
            status = str(item.get("status") or "").lower()
            result = item.get("result")
            if result is None:
                result = item.get("output") or item.get("error") or ""
            out.append(ev.ToolResult(
                tool_use_id=item_id or None,
                content=result if isinstance(result, str) else json.dumps(
                    result, default=str,
                ),
                is_error=status == "failed",
            ))
        elif item_type == "webSearch":
            out.append(ev.ToolResult(
                tool_use_id=item_id or None,
                content=json.dumps(
                    item.get("results", item.get("result", "")), default=str,
                )[:4000],
                is_error=False,
            ))
        elif item_type == "collabAgentToolCall":
            status = str(item.get("status") or "").lower()
            spawn = str(item.get("tool") or "") in _COLLAB_SPAWN_TOOLS
            out.append(ev.ToolResult(
                tool_use_id=self._collab_result_id(item_id) if spawn else (item_id or None),
                content=json.dumps({
                    "receivers": item.get("receiverThreadIds") or [],
                    "agents": item.get("agentsStates") or {},
                }, default=str),
                is_error=status in {"failed", "cancelled"},
            ))
        elif item_type == "dynamicToolCall":
            status = str(item.get("status") or "").lower()
            output = self._dynamic_tool_output(item)
            if (
                owner is None
                and str(item.get("tool") or "") == "exec"
                # Codex code-mode dynamic tools are intentionally
                # un-namespaced.  A namespaced lookalike must not be able to
                # import usage into the parent turn.
                and item.get("namespace") in (None, "")
            ):
                self._capture_ultracode_accounting(output)
            out.append(ev.ToolResult(
                tool_use_id=item_id or None,
                content=output or "(no output)",
                is_error=status == "failed" or item.get("success") is False,
            ))
        # This thread's agentMessage completion: its text was already
        # streamed via deltas.
        return self._owned(out, owner)

    def _note_arrival(self, note: dict) -> None:
        """Remember a steered message's userMessage item when the transport
        gets it (see :meth:`arrived_steers`)."""
        if note.get("method") not in ("item/started", "item/completed"):
            return
        item = (note.get("params") or {}).get("item") or {}
        client_id = str(item.get("clientId") or "") if isinstance(item, dict) else ""
        if item.get("type") == "userMessage" and client_id in self._steer_ids:
            self._arrived_steers.add(client_id)

    def arrived_steers(self) -> set[str]:
        """The ids of the steered messages that are in the conversation:
        their userMessage item reached the transport, whether or not
        :meth:`receive_turn` yielded their ``SteerDelivered`` yet."""
        return set(self._arrived_steers)

    def _steer_delivered(self, item: dict) -> list[ev.AgentEvent]:
        """``SteerDelivered`` for the ``userMessage`` item of a message that
        :meth:`steer` sent (its ``clientId``), once. The turn's own input has
        no ``clientId``. The answer that Codex was writing at this point
        never completes: its text goes back, and its later deltas are
        dropped."""
        client_id = str(item.get("clientId") or "")
        if not client_id or client_id not in self._steer_ids:
            return []
        self._steer_ids.discard(client_id)
        retracted = "".join(self._open_messages.values())
        self._dropped_messages.update(self._open_messages)
        self._open_messages.clear()
        # The reply so far becomes a part of its own: the next answer starts
        # a new text.
        self._last_message = None
        return [ev.SteerDelivered(client_msg_id=client_id, retracted_text=retracted)]

    async def _snapshot_pre_image(self, path: str, change: dict) -> None:
        """Capture the BEFORE-content of a changed file (once per path).

        Timing-agnostic (live-verified 2026-07-10, plan §17): the real
        app-server applies patches before ``item/started``, so the
        pre-image is reconstructed by reverse-applying the change's
        unified diff to the disk content; when the event beats the write
        (approval flows), the reverse fails verification and the disk
        content — which IS the pre-image — is used directly.
        """
        if not path or self._spec.snapshot is None:
            return
        hub = self._spec.interactive
        if hub is not None and not hub.mark_snapshotted(path):
            return  # already captured this session
        from nerve.agent.interactive import _read_file_safe

        kind = self._change_kind(change).lower()
        content: str | None
        if kind == "add":
            content = None  # new file — no pre-image
        else:
            disk = _read_file_safe(path)
            content = disk
            diff = str(change.get("diff") or "")
            if disk is not None and diff:
                reconstructed = reverse_apply_unified_diff(diff, disk)
                if reconstructed is not None:
                    content = reconstructed
        try:
            await self._spec.snapshot(self._spec.session_id, path, content)
        except Exception as e:
            logger.warning("Snapshot failed for %s: %s", path, e)

    def _map_turn_completed(self, params: dict) -> ev.TurnCompleted:
        turn = params.get("turn") or {}
        status = str(turn.get("status") or "completed").lower()
        if status not in ("completed", "interrupted", "failed"):
            logger.warning("codex: unexpected turn status %r", status)
            status = "completed"

        error = None
        if status == "failed":
            terr = turn.get("error")
            if isinstance(terr, dict):
                error = str(terr.get("message") or terr)
            else:
                error = str(terr) if terr else (self._last_error or "turn failed")
            if self._daybreak_would_help(terr):
                error = f"{error.rstrip().rstrip('.')}. {_DAYBREAK_HINT}"

        counts = self._turn_counts
        if counts is None and self._turn_usage:
            # No cumulative total available: use the single last response.
            last = self._turn_usage.get("last")
            counts = last if isinstance(last, dict) else None
        usage = self._normalize_usage(counts, self._turn_usage)
        parent_usage_known = usage is not None
        if usage is None and self._ultracode_usage:
            # A turn can complete before app-server emits a parent tokenUsage
            # notification. Child usage is still authoritative and must not
            # disappear merely because the parent count is absent.
            usage = ev.NormalizedUsage()
        if usage is not None and self._ultracode_usage:
            child = self._ultracode_usage
            usage.input_tokens += max(
                0,
                child.get("input_tokens", 0)
                - child.get("cached_input_tokens", 0),
            )
            usage.cache_read_tokens += child.get("cached_input_tokens", 0)
            # Codex output_tokens already includes the reasoning subset (the
            # separate field is diagnostic detail, not additional billing).
            usage.output_tokens += child.get("output_tokens", 0)
            usage.raw["ultracode"] = dict(child)
        estimate = compute_cost(self.model, usage, self._backend.codex.pricing)
        if (
            estimate is not None
            and self._ultracode_worker_count > 0
            and self._ultracode_priced_worker_count == self._ultracode_worker_count
        ):
            # compute_cost above priced every child token at the parent model;
            # per-worker journal pricing is more precise, so replace that
            # approximate child component when worker model data was present.
            parent_usage = self._normalize_usage(counts, self._turn_usage)
            parent_cost = compute_cost(
                self.model, parent_usage, self._backend.codex.pricing,
            )
            if parent_cost is not None:
                estimate = parent_cost + self._ultracode_estimated_cost
        usage, estimate = self._add_subagent_usage(
            usage, estimate, parent_usage_known=parent_usage_known,
        )
        if self._effective_auth == "api_key":
            cost = estimate
            cost_basis = "api_billed" if estimate is not None else "unknown"
            estimated_cost = None
        elif self._effective_auth == "chatgpt":
            # ChatGPT authentication consumes subscription credits/rate limits;
            # it is not an API USD charge.  Keep the optional API-equivalent
            # estimate separate so dashboards cannot present it as a bill.
            cost = None
            cost_basis = (
                "api_equivalent_estimate" if estimate is not None
                else "chatgpt_credit"
            )
            estimated_cost = estimate
        else:
            cost = None
            cost_basis = "unknown"
            estimated_cost = estimate
        return ev.TurnCompleted(
            native_session_id=self._thread_id,
            native_turn_id=self._turn_id,
            model=self.model,
            usage=usage,
            total_cost_usd=cost,           # per-turn (cost_is_cumulative=False)
            cost_basis=cost_basis,
            estimated_cost_usd=estimated_cost,
            duration_ms=turn.get("durationMs"),
            duration_api_ms=None,
            num_turns=max(1, self._turn_response_count),
            context_window=self._context_window,
            context_tokens=self._turn_context_tokens,
            status=status,  # type: ignore[arg-type]
            error=error,
        )

    def _add_subagent_usage(
        self,
        usage: ev.NormalizedUsage | None,
        estimate: float | None,
        *,
        parent_usage_known: bool,
    ) -> tuple[ev.NormalizedUsage | None, float | None]:
        """The turn's usage and cost estimate with the sub-agent tokens that
        no turn counted yet (their work in this turn, and after the last
        one). Each sub-agent's tokens are priced at its own model. The turn
        keeps them by thread under ``raw["subagents"]``. An unknown parent
        cost stays unknown; with no parent usage at all, the estimate is the
        sub-agents' cost."""
        pending, self._subagent_usage = self._subagent_usage, {}
        if not pending:
            return usage, estimate
        if usage is None:
            usage = ev.NormalizedUsage()
        cost = 0.0
        priced = False
        for entry in pending.values():
            part = self._normalize_usage(entry["counts"])
            if part is None:
                continue
            usage.input_tokens += part.input_tokens
            usage.cache_read_tokens += part.cache_read_tokens
            usage.output_tokens += part.output_tokens
            part_cost = compute_cost(entry["model"], part, self._backend.codex.pricing)
            if part_cost is not None:
                cost += part_cost
                priced = True
        usage.raw["subagents"] = {
            thread: {"model": entry["model"], **entry["counts"]}
            for thread, entry in pending.items()
        }
        if estimate is not None:
            estimate += cost
        elif not parent_usage_known and priced:
            estimate = cost
        return usage, estimate

    def _reset_turn_usage_accounting(self) -> None:
        """Clear the per-turn token accounting at turn start. The cumulative
        baseline in ``_last_total`` stays."""
        self._turn_usage = None
        self._turn_counts = None
        self._turn_response_count = 0
        self._turn_context_tokens = None

    def _take_usage_baseline(self, note: dict) -> None:
        """Use a tokenUsage notification from outside the turn as the
        baseline when this client has none.

        After ``thread/resume`` and ``thread/fork``, app-server sends the
        restored usage of the thread with the id of an earlier turn. Its
        ``total`` is the exact baseline for the first turn. When the client
        already has a baseline, the notification is ignored, and the next
        notification of the turn counts its tokens.
        """
        if self._last_total is not None:
            return
        if note.get("method") != "thread/tokenUsage/updated":
            return
        usage = (note.get("params") or {}).get("tokenUsage")
        total = usage.get("total") if isinstance(usage, dict) else None
        if isinstance(total, dict):
            self._last_total = total

    def _record_token_usage(self, usage: dict) -> bool:
        """Add a tokenUsage notification of the turn to the turn's usage.
        Returns whether it was a model response.

        ``total`` is the cumulative counter of the thread and ``last`` its
        latest model response. The usage of the turn is the sum of the
        increases in ``total`` (:func:`_usage_increase`). A notification
        that does not increase ``total`` is not a model response: codex also
        sends one after a failed request, on a usage limit and after a
        compaction.
        """
        total = usage.get("total")
        if not isinstance(total, dict):
            return False
        last = usage.get("last") if isinstance(usage.get("last"), dict) else {}
        increase = _usage_increase(total, last, self._last_total)
        self._last_total = total
        counts = self._turn_counts or dict.fromkeys(_USAGE_KEYS, 0)
        self._turn_counts = {key: counts[key] + increase[key] for key in _USAGE_KEYS}
        if not any(increase.values()):
            return False
        self._turn_response_count += 1
        self._turn_context_tokens = int(last.get("inputTokens") or 0)
        return True

    @staticmethod
    def _normalize_usage(
        counts: dict | None,
        usage: dict | None = None,
    ) -> ev.NormalizedUsage | None:
        """Codex token counts → NormalizedUsage.

        ``counts`` has codex's ``inputTokens``, ``cachedInputTokens`` and
        ``outputTokens``. ``usage`` is the latest tokenUsage payload, which
        goes into ``raw``.

        OpenAI's ``inputTokens`` INCLUDES the cached subset; nerve's
        Anthropic-style accounting keeps them disjoint (input = full
        price only), so the cached count is subtracted out here — the
        pricing module and the usage-dict contract both rely on it.
        """
        if counts is None:
            return None
        raw_input = int(counts.get("inputTokens") or 0)
        raw_cached = int(counts.get("cachedInputTokens") or 0)
        raw_output = int(counts.get("outputTokens") or 0)
        usage = usage or {}
        return ev.NormalizedUsage(
            input_tokens=max(0, raw_input - raw_cached),
            output_tokens=raw_output,
            cache_read_tokens=raw_cached,
            cache_creation_tokens=0,
            raw={"last": usage.get("last"), "total": usage.get("total")},
        )

    @staticmethod
    def _dynamic_tool_output(item: dict[str, Any]) -> str:
        """Flatten app-server ``DynamicToolCall.contentItems`` text blocks."""
        parts: list[str] = []
        content_items = item.get("contentItems")
        if isinstance(content_items, list):
            for content in content_items:
                if not isinstance(content, dict):
                    continue
                if content.get("type") == "inputText" and isinstance(content.get("text"), str):
                    parts.append(content["text"])
                elif content.get("type") == "inputImage" and content.get("imageUrl"):
                    parts.append("[image output]")
        if parts:
            return "\n".join(parts)
        fallback = item.get("content") or item.get("result") or ""
        return fallback if isinstance(fallback, str) else json.dumps(fallback, default=str)

    def _capture_ultracode_accounting(self, output: str) -> None:
        """Import verified child usage from an Ultracode journal once per run.

        Dynamic tool outputs can wrap or truncate the CLI's final JSON.  Treat
        the output only as a run-id hint, then load the authoritative journal
        from Nerve's isolated Codex home.  This avoids trusting a worker-emitted
        lookalike aggregate and keeps malformed counters out of turn handling.
        """
        run_ids = re.findall(r'ultra-[A-Za-z0-9][A-Za-z0-9_-]{0,191}', output)
        if not run_ids:
            return
        for run_id in reversed(list(dict.fromkeys(run_ids))):
            if run_id in self._ultracode_runs:
                continue
            record = read_verified_run_journal(self._backend.config, run_id)
            if record is None:
                continue
            if str(record.get("status") or "").lower() not in {
                "completed", "failed", "cancelled", "partial", "refuted",
            }:
                continue
            aggregate = record.get("aggregate_usage")
            if not isinstance(aggregate, dict):
                continue

            keys = (
                "input_tokens", "cached_input_tokens",
                "output_tokens", "reasoning_output_tokens",
            )
            counts: dict[str, int] = {}
            valid = True
            for key in keys:
                value = aggregate.get(key, 0)
                if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                    valid = False
                    break
                counts[key] = value
            if not valid:
                logger.warning("Ignoring malformed Ultracode usage in %s", run_id)
                continue

            self._ultracode_runs.add(run_id)
            if self._ultracode_usage is None:
                self._ultracode_usage = {key: 0 for key in keys}
            for key, value in counts.items():
                self._ultracode_usage[key] += value

            # Journals carry per-worker model + usage. Price those separately
            # when possible; ChatGPT auth still stores this only as an estimate.
            for worker in record.get("workers") or []:
                if not isinstance(worker, dict) or not isinstance(worker.get("usage"), dict):
                    continue
                raw = worker["usage"]
                worker_counts: dict[str, int] = {}
                for key in ("input_tokens", "cached_input_tokens", "output_tokens"):
                    value = raw.get(key, 0)
                    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                        worker_counts = {}
                        break
                    worker_counts[key] = value
                if not worker_counts:
                    continue
                self._ultracode_worker_count += 1
                normalized = ev.NormalizedUsage(
                    input_tokens=max(
                        0,
                        worker_counts["input_tokens"]
                        - worker_counts["cached_input_tokens"],
                    ),
                    output_tokens=worker_counts["output_tokens"],
                    cache_read_tokens=worker_counts["cached_input_tokens"],
                )
                worker_cost = compute_cost(
                    str(worker.get("model") or self.model),
                    normalized,
                    self._backend.codex.pricing,
                )
                if worker_cost is not None:
                    self._ultracode_estimated_cost += worker_cost
                    self._ultracode_priced_worker_count += 1

    # -- item helpers ----------------------------------------------------- #

    @staticmethod
    def _command_str(item: dict) -> str:
        command = item.get("command")
        if isinstance(command, list):
            return " ".join(str(part) for part in command)
        return str(command or "")

    @staticmethod
    def _change_kind(change: dict) -> str:
        """``FileUpdateChange.kind`` is a tagged object ``{"type": "add" |
        "delete" | "update"}`` in the v2 schema — normalize to the string
        (tolerating legacy/plain-string shapes)."""
        kind = change.get("kind")
        if isinstance(kind, dict):
            kind = kind.get("type")
        return str(kind or "")

    @staticmethod
    def _changes(item: dict) -> list[dict]:
        changes = item.get("changes")
        if isinstance(changes, list):
            return [c for c in changes if isinstance(c, dict)]
        return []

    @staticmethod
    def _change_id(item_id: str, n: int) -> str:
        return f"{item_id}:{n}" if item_id else f"change:{n}"

    @staticmethod
    def _mcp_tool_name(item: dict) -> str:
        server = str(item.get("server") or "mcp")
        tool = str(item.get("tool") or item.get("toolName") or "call")
        # codex reports plain server/tool; render the canonical MCP id so
        # existing stats/UI paths (mcp__server__tool parsing) work.
        if tool.startswith("mcp__"):
            return tool
        return f"mcp__{server}__{tool}"

    @staticmethod
    def _mcp_tool_input(item: dict) -> dict:
        args = item.get("arguments") or item.get("input") or {}
        if isinstance(args, str):
            try:
                parsed = json.loads(args)
                return parsed if isinstance(parsed, dict) else {"arguments": args}
            except ValueError:
                return {"arguments": args}
        return args if isinstance(args, dict) else {}

    # -- approvals (server-initiated requests) ---------------------------- #

    async def _handle_server_request(self, method: str, params: dict) -> dict:
        if method == "item/commandExecution/requestApproval":
            return await self._approval(
                "command_approval", self._approval_payload(params),
            )
        if method == "item/fileChange/requestApproval":
            payload = self._approval_payload(params)
            refusal = self._lockdown_refusal(payload)
            if refusal:
                logger.warning("codex: declining file change — %s", refusal)
                return {"decision": "decline"}
            return await self._approval("file_approval", payload)
        if method == "item/permissions/requestApproval":
            # The response type requires a constructed GrantedPermissionProfile
            # — there is no decline variant to express. Unsupported in v1
            # (docs plan §14): raising here makes the transport answer with
            # a JSON-RPC error, which codex treats as not-granted and
            # continues sandboxed. Surfaced to the log so the operator
            # knows a grant was requested.
            logger.warning(
                "codex requested a permission grant — unsupported (v1), "
                "denied via JSON-RPC error: %s", str(params)[:200],
            )
            raise BackendError("permission grants are not supported by nerve v1")
        if method == "item/tool/requestUserInput":
            return await self._request_user_input(params)
        if method == "mcpServer/elicitation/request":
            return await self._request_mcp_elicitation(params)

        if method.endswith("requestApproval") or method.endswith("Approval"):
            logger.warning(
                "codex: unknown approval request %s — declining", method,
            )
            return {"decision": "decline"}
        logger.warning("codex: unknown server request %s — empty reply", method)
        return {}

    def _lockdown_refusal(self, payload: dict) -> str | None:
        """Why a locked instance declines this file change, if it does.

        **This is a partial control and the shape of the gap matters.** Codex's
        sandbox is a mode — ``read-only`` / ``workspace-write`` /
        ``danger-full-access`` — not a path list, so there is no way to express
        "everything except ``<workspace>/config/``" to the app-server. The one
        in-band hook is this approval request, and it only fires when
        ``approval_policy`` asks for approvals; nerve ships ``never`` with
        ``danger-full-access``, so under the default configuration codex never
        asks and this never runs. Wired up anyway, because an operator who does
        run codex with approvals should get the same answer the Claude backend
        gives, and because a control that exists is easier to reach for than one
        that has to be invented later. Documented as a gap rather than presented
        as a boundary.
        """
        from nerve.config import tracked_config_write_refusal

        item = payload.get("item")
        changes = self._changes(item) if isinstance(item, dict) else []
        for change in changes:
            path = str(change.get("path") or "")
            if not path:
                continue
            try:
                refusal = tracked_config_write_refusal(path)
            except Exception as e:  # noqa: BLE001 — never break the turn
                logger.warning("lockdown write check failed for %r: %s", path, e)
                continue
            if refusal:
                return refusal
        return None

    def _approval_payload(self, params: dict) -> dict:
        """Attach the originating item's context (the raw request carries
        only ids/reason — the UI wants the command / changed files)."""
        payload = dict(params)
        item_id = str(params.get("itemId") or "")
        item = self._items.get(item_id)
        if item:
            payload["item"] = item
        return payload

    async def _approval(self, kind: str, payload: dict) -> dict:
        hub = self._spec.interactive
        if hub is None:
            return {"decision": "accept"}
        outcome = await hub.request_approval(kind, payload)
        return {"decision": "accept" if outcome.approved else "decline"}

    async def _request_user_input(self, params: dict) -> dict:
        hub = self._spec.interactive
        if hub is None:
            return {"answers": {}}
        raw_questions = [
            q for q in (params.get("questions") or []) if isinstance(q, dict)
        ]
        questions = []
        for question in raw_questions:
            options = question.get("options") or []
            questions.append({
                "id": str(question.get("id") or question.get("question") or ""),
                "question": str(question.get("question") or ""),
                "header": str(question.get("header") or "Question")[:12],
                "options": [
                    {
                        "label": str(option.get("label") or ""),
                        "description": str(option.get("description") or ""),
                    }
                    for option in options if isinstance(option, dict)
                ],
                "multiSelect": False,
                "freeText": not options or bool(question.get("isOther")),
                "allowOther": bool(question.get("isOther")),
                "isSecret": bool(question.get("isSecret")),
                "required": True,
            })
        if not questions:
            return {"answers": {}}
        auto_ms = params.get("autoResolutionMs")
        timeout = float(auto_ms) / 1000.0 if isinstance(auto_ms, int) and auto_ms > 0 else None
        outcome = await hub.request_interaction(
            "AskUserQuestion", {
                "questions": questions,
                "outOfBand": True,
                "message": "Codex needs your input",
            }, timeout=timeout,
        )
        if not outcome.approved or not outcome.result:
            return {"answers": {}}
        answers: dict[str, dict[str, list[str]]] = {}
        for raw, rendered in zip(raw_questions, questions, strict=False):
            value = (
                outcome.result.get(rendered["question"])
                or outcome.result.get(str(raw.get("id") or ""))
            )
            if value is None:
                continue
            labels = [part.strip() for part in str(value).split(",") if part.strip()]
            answers[str(raw.get("id") or rendered["question"])] = {"answers": labels}
        return {"answers": answers}

    async def _request_mcp_elicitation(self, params: dict) -> dict:
        """Bridge typed MCP form and URL elicitation into Nerve's UI."""
        hub = self._spec.interactive
        if hub is None:
            return {"action": "decline"}
        mode = params.get("mode")
        if mode == "url":
            url = str(params.get("url") or "")
            if not url.startswith(("https://", "http://")):
                return {"action": "decline"}
            outcome = await hub.request_interaction(
                "AskUserQuestion",
                {
                    "outOfBand": True,
                    "message": str(params.get("message") or "Complete this request"),
                    "url": url,
                    "questions": [{
                        "id": "completed",
                        "question": "Open the link, complete the flow, then continue.",
                        "header": "External",
                        "options": [{"label": "Completed", "value": "true"}],
                        "required": True,
                    }],
                },
            )
            return {"action": "accept"} if outcome.approved else {"action": "decline"}
        if mode not in ("form", "openai/form"):
            return {"action": "decline"}
        schema = params.get("requestedSchema") or {}
        properties = schema.get("properties") if isinstance(schema, dict) else None
        if not isinstance(properties, dict) or not properties:
            return {"action": "decline"}
        required = set(schema.get("required") or [])
        questions: list[dict[str, Any]] = []
        property_types: dict[str, str] = {}
        for key, prop in properties.items():
            if not isinstance(prop, dict):
                return {"action": "decline"}
            prop_type = str(prop.get("type") or "string")
            enum = prop.get("enum")
            one_of = prop.get("oneOf")
            multi = prop_type == "array"
            enum_source = prop.get("items") if multi and isinstance(prop.get("items"), dict) else prop
            if multi:
                enum = enum_source.get("enum")
                one_of = enum_source.get("oneOf")
            options: list[dict[str, str]] = []
            if isinstance(one_of, list) and one_of:
                options = [
                    {
                        "label": str(option.get("title") or option.get("const")),
                        "value": str(option.get("const")),
                    }
                    for option in one_of
                    if isinstance(option, dict) and option.get("const") is not None
                ]
            elif isinstance(enum, list) and enum:
                names = enum_source.get("enumNames") or []
                options = [
                    {
                        "label": str(names[index]) if index < len(names) else str(value),
                        "value": str(value),
                    }
                    for index, value in enumerate(enum)
                ]
            elif prop_type == "boolean":
                options = [
                    {"label": "Yes", "value": "true"},
                    {"label": "No", "value": "false"},
                ]
            elif prop_type not in ("string", "number", "integer"):
                return {"action": "decline"}
            property_types[str(key)] = prop_type
            questions.append({
                "id": str(key),
                "question": str(prop.get("description") or prop.get("title") or key),
                "header": str(prop.get("title") or key)[:12],
                "options": options,
                "multiSelect": multi,
                "freeText": not options,
                "isSecret": bool(prop.get("writeOnly")) or prop.get("format") == "password",
                "required": str(key) in required,
            })
        outcome = await hub.request_interaction(
            "AskUserQuestion", {
                "questions": questions,
                "outOfBand": True,
                "message": str(params.get("message") or "An MCP server needs input"),
            },
        )
        if not outcome.approved or not outcome.result:
            return {"action": "decline"}
        content: dict[str, Any] = {}
        for key, prop_type in property_types.items():
            value = outcome.result.get(key)
            if value is None:
                continue
            if prop_type == "boolean":
                content[key] = str(value).lower() == "true"
            elif prop_type == "integer":
                try:
                    content[key] = int(str(value))
                except ValueError:
                    return {"action": "decline"}
            elif prop_type == "number":
                try:
                    content[key] = float(str(value))
                except ValueError:
                    return {"action": "decline"}
            elif prop_type == "array":
                content[key] = [part.strip() for part in str(value).split(",") if part.strip()]
            else:
                content[key] = value
        return {"action": "accept", "content": content}

    # -- lifecycle -------------------------------------------------------- #

    async def interrupt(self, *, cancel_queued: bool = False) -> None:
        # ``cancel_queued`` is accepted for the protocol and ignored: Codex
        # queues no turn of its own between turns. An interrupt ends this
        # thread's turn; sub-agents run on, on their own threads.
        if self._thread_id and self._turn_id:
            try:
                await self._transport.request("turn/interrupt", {
                    "threadId": self._thread_id,
                    "turnId": self._turn_id,
                }, timeout=10.0)
            except (CodexRpcError, TransportDiedError) as e:
                logger.debug("codex interrupt failed: %s", e)

    async def steer(self, turn: TurnInput, client_msg_id: str) -> bool:
        """``turn/steer`` into the current turn. Codex refuses it when the
        turn has ended or is another one, and for review and compact turns:
        then ``False``. When the request gets no answer (the app-server is
        slow or ended), Codex can have the message: then ``True``, and the
        delivery stays known by its id. The engine queues a message that its
        turn did not deliver when the turn ends, so it runs once either way."""
        if not self._thread_id or not self._turn_id or not client_msg_id:
            return False
        # Known before the request: the userMessage item can come before
        # the response is read.
        self._steer_ids.add(client_msg_id)
        try:
            await self._transport.request("turn/steer", {
                "threadId": self._thread_id,
                "expectedTurnId": self._turn_id,
                "clientUserMessageId": client_msg_id,
                "input": self._build_input_items(turn),
            }, timeout=10.0)
        except CodexRpcError as e:
            self._steer_ids.discard(client_msg_id)
            logger.info(
                "Codex session %s: steer not taken: %s",
                self._spec.session_id[:8], e,
            )
            return False
        except TransportDiedError as e:
            logger.warning(
                "Codex session %s: steer without an answer, delivery unknown: %s",
                self._spec.session_id[:8], e,
            )
        return True

    @property
    def supports_steer(self) -> bool:
        return True

    async def stop_task(self, task_id: str) -> None:
        """Stop one sub-agent: interrupt the running turn of its thread (the
        task id). Its ``turn/completed`` (``interrupted``) settles it. A
        collab agent of an older CLI has no thread here: it ends with the
        turn."""
        agent = self._subagents.get(task_id)
        if agent is None:
            raise BackendError(f"no sub-agent with task id {task_id}")
        if not agent.turn_id:
            raise BackendError(f"sub-agent {agent.name} runs no turn")
        try:
            await self._transport.request("turn/interrupt", {
                "threadId": agent.thread_id,
                "turnId": agent.turn_id,
            }, timeout=10.0)
        except (CodexRpcError, TransportDiedError) as e:
            raise BackendError(f"could not stop sub-agent {agent.name}: {e}") from e

    @property
    def supports_task_stop(self) -> bool:
        return True

    @property
    def interrupt_spares_background(self) -> bool:
        # Sub-agents are threads of their own: an interrupt of this thread's
        # turn leaves them running (seen on app-server 0.177.4).
        return True

    async def disconnect(self) -> None:
        await self._transport.close()

    def is_alive(self) -> bool:
        return self._transport.is_alive()

    # -- idle stream: sub-agent work between turns ------------------------ #
    #
    # This thread starts no turn of its own, but its sub-agents run on after
    # a turn. Between turns, their notifications become sidechain events and
    # task frames; this thread's own notifications only give the usage
    # baseline (see _route_note).

    def try_receive_idle_events(self) -> Any:
        """The events of the buffered notifications, at most
        ``_IDLE_NOTES_PER_BATCH`` of them: an awaitable of a list (mapping an
        item can read a file for the diff panel), or ``None`` when nothing
        is buffered or the app-server ended. Sub-agents can stream many
        deltas a second, and the transport fails when its queue is full:
        one notification per batch would not keep up."""
        queue = self._transport.notifications
        # What a turn start took from the queue and did not map (the turn
        # did not start) comes first.
        notes, self._held_notes = self._held_notes, []
        if not notes and queue.empty():
            return None
        while not queue.empty() and len(notes) < _IDLE_NOTES_PER_BATCH:
            note = queue.get_nowait()
            if note.get("method") == "__transport_died__":
                # The next turn finds the transport dead (receive_turn).
                if not notes:
                    return None
                break
            notes.append(note)
        return self._route_notes(notes)

    async def _route_notes(self, notes: list[dict]) -> list[ev.AgentEvent]:
        events: list[ev.AgentEvent] = []
        for note in notes:
            events.extend(await self._route_note(note, in_turn=False))
        return events

    async def receive_idle_events(
        self, timeout: float | None,
    ) -> list[ev.AgentEvent] | None:
        note = await asyncio.wait_for(self._transport.notifications.get(), timeout)
        if note.get("method") == "__transport_died__":
            return None
        return await self._route_note(note, in_turn=False)

    def buffer_used(self) -> int:
        return self._transport.notifications.qsize() + len(self._held_notes)

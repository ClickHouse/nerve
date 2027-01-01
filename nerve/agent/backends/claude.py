"""Claude backend — the Claude Agent SDK behind the backend seam.

Everything Claude-specific that used to live inline in
``nerve/agent/engine.py`` moved here unchanged in behavior:

* ``ClaudeAgentOptions`` assembly (system-prompt file spill, thinking /
  effort / betas / extra_args / env / plugins / per-session MCP servers)
* PreToolUse / PostToolUse hooks (file snapshots, image validation,
  background-agent permission parity, the elapsed-time note)
* the ``can_use_tool`` permission adapter (interactive built-ins →
  :class:`~nerve.agent.interactive.InteractiveToolHandler`)
* resume-target validation (the ``~/.claude/projects`` .jsonl check)
* the hardened disconnect path (subprocess kill + anyio task-group disarm)
* SDK message → normalized :mod:`nerve.agent.backends.events` translation
* the between-turns idle stream (autonomous CLI turns)

The engine never imports ``claude_agent_sdk`` — this module is the only
place those types exist on the agent path.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import math
import os
import re
import stat
import time
import uuid
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, AsyncIterator

from claude_agent_sdk import (
    AssistantMessage,
    ClaudeAgentOptions,
    ClaudeSDKClient,
    ResultMessage,
    SystemMessage,
    TextBlock,
    ToolResultBlock,
    ToolUseBlock,
    UserMessage,
)
from claude_agent_sdk._errors import CLIConnectionError
from claude_agent_sdk.types import (
    HookMatcher,
    PermissionResult,
    PermissionResultAllow,
    PermissionResultDeny,
    ToolPermissionContext,
)

from nerve import mcp_apps, notes
from nerve.agent.backends import events as ev
from nerve.agent.backends.base import (
    AgentClient,
    BackendCapabilities,
    BackendError,
    SessionSpec,
    SIDE_QUESTION_SECONDS,
    SideAnswer,
    TransportDiedError,
    TurnInput,
    config_excluded_tools,
    runtime_only_catalog_tools,
)
from nerve.agent.backends.images import validate_image_data, validate_image_file
from nerve.agent.backends.pdfs import PdfPageBudget
from nerve.agent.cache_policy import cache_ttl_env
from nerve.agent import github_gate
from nerve.agent.context_window import CLI_ENV as CONTEXT_WINDOW_ENV
from nerve.agent.interactive import (
    FILE_MODIFY_TOOLS,
    INTERACTIVE_TOOLS,
    UNREACHABLE_MESSAGE,
    InteractiveToolHandler,
    _read_file_safe,
    defer_idle_timeout,
)
from nerve.inference_principal import custom_headers_env
from nerve.observability import langfuse as lf_observability
from nerve.utils.fs import atomic_write_text

logger = logging.getLogger(__name__)

try:
    from claude_agent_sdk import ThinkingBlock
except ImportError:  # pragma: no cover - depends on SDK version
    ThinkingBlock = None

# The system prompt is confidential, so it never travels in argv.
#
# What Nerve assembles into it is the instance's whole private context:
# SOUL.md / IDENTITY.md / USER.md (the operator's name, addresses, health
# notes), AGENTS.md and TOOLS.md (which is an index of where every
# credential on the host lives), MEMORY.md, and the recalled-memory block.
# The SDK's default transport is `--system-prompt <STRING>`, and argv is
# world-readable on every OS Nerve runs on: any process under any uid can
# `ps -ww` the lot out of a running session, for every session at once,
# unprivileged and untraced. Every MCP server Nerve spawns and every
# command an agent shells out to is such a process.
#
# So `_build_options` always passes `SystemPromptFile = {"type": "file",
# "path": ...}` — the SDK turns that into `--system-prompt-file <PATH>`,
# and only the short path reaches the process table. The file itself is
# written 0600 in a 0700 directory (see ``_write_system_prompt_file``).
# There is no size threshold and no inline branch: a small prompt is not
# less secret than a large one, and prompt-cache behavior is keyed on the
# prompt's *content*, not on how it reached the CLI.
#
# Two consequences worth naming, both of which used to be the whole
# rationale for this path:
#
#  * execve() caps a single argv element at MAX_ARG_STRLEN (PAGE_SIZE * 32
#    = 131,072 bytes on common Linux configs). A full bundle crosses that
#    and the CLI fails to start with E2BIG. Off argv, it cannot happen.
#  * Workspace-file text in argv makes every string in SOUL/TOOLS/MEMORY a
#    `pkill -f` pattern that matches *every* concurrent session on the
#    box. Off argv, an ordinary cleanup command stops being a fleet-wide
#    kill switch.

# CLI env vars that remap model *aliases* (the short names accepted by the
# Agent/Workflow tools' model option, skill frontmatter, `--model opus`,
# etc.) to concrete model IDs. Consumed by the Claude Code CLI at process
# start; emitted from agent.model_aliases config in ``_build_env``.
_MODEL_ALIAS_ENV_VARS: dict[str, str] = {
    "opus": "ANTHROPIC_DEFAULT_OPUS_MODEL",
    "sonnet": "ANTHROPIC_DEFAULT_SONNET_MODEL",
    "haiku": "ANTHROPIC_DEFAULT_HAIKU_MODEL",
    "fable": "ANTHROPIC_DEFAULT_FABLE_MODEL",
}

# ``schedule_wakeup`` as the CLI names it: a tool of the session's own
# server, the "nerve" entry of ``_build_mcp_servers``.
_WAKEUP_TOOL = "mcp__nerve__schedule_wakeup"

# The ``agent_type`` of a sub-agent that is a fork of the conversation.
_FORK_AGENT_TYPE = "fork"

# The most characters of ``additionalContext`` that one hook gives. The CLI
# writes a text of more than 10,000 into a file, and the agent gets only the
# path and the first 2 KB.
_MAX_HOOK_TEXT_CHARS = 9_000

# The variable in which a launcher (agent.cli_launcher) finds the CLI it is to
# start, in the CLI's own environment.
CLI_PATH_ENV = "NERVE_AGENT_CLI_PATH"
# The launchers that could not be used, each reported once per process: the
# setting is read at every start of a CLI.
_refused_launchers: set[str] = set()

# The CLI keeps a session's history in ~/.claude/projects/<name>/, where
# <name> is the cwd with every character outside [a-zA-Z0-9] replaced by
# '-'. When that name is longer than _PROJECT_DIR_MAX_LEN, the CLI cuts it
# to that length and adds '-' plus a hash of the cwd.
_PROJECT_DIR_MAX_LEN = 200
_PROJECT_DIR_UNSAFE = re.compile(r"[^a-zA-Z0-9]")


def _encode_project_dir(path: str) -> str:
    """Return the CLI's project directory name for *path*, before the cut.

    The CLI's regex works on UTF-16 code units, so a character outside
    the Basic Multilingual Plane becomes two '-'.
    """
    return _PROJECT_DIR_UNSAFE.sub(
        lambda m: "--" if ord(m.group()) > 0xFFFF else "-", path,
    )


def _long_project_dir_names(projects: str, encoded: str) -> list[str]:
    """Return the entries of *projects* that can hold the history of a
    cwd whose encoded name is longer than _PROJECT_DIR_MAX_LEN.

    The CLI matches such directories on the cut name plus '-' when it
    looks up a session, so do the same and do not compute the hash.
    """
    prefix = encoded[:_PROJECT_DIR_MAX_LEN] + "-"
    try:
        with os.scandir(projects) as entries:
            return [e.name for e in entries if e.name.startswith(prefix)]
    except FileNotFoundError:
        return []


# A CLI process that ends normally writes the total of its cost counter to
# the session's history, as an entry of this type. A process that resumes
# the session, or forks from it, starts its counter at the last such entry.
_COST_STATE_TYPE = "cost-state"
_COST_STATE_MARK = b'"' + _COST_STATE_TYPE.encode() + b'"'
_HISTORY_CHUNK = 1 << 20


def _saved_cost(line: bytes) -> float | None:
    """Return the total of a cost entry of the history, or None when
    *line* is any other entry."""
    try:
        entry = json.loads(line)
    except ValueError:
        return None
    if not isinstance(entry, dict) or entry.get("type") != _COST_STATE_TYPE:
        return None
    total = entry.get("totalCostUSD")
    if isinstance(total, bool) or not isinstance(total, (int, float)):
        return None
    if not math.isfinite(total) or total < 0:
        return None
    return float(total)


def _last_saved_cost(path: str) -> float:
    """Return the total of the last cost entry in the history file at
    *path*, or 0.0 when the file has none.

    Reads the file from its end, because a process that ended normally
    wrote its entry last.
    """
    with open(path, "rb") as history:
        pos = history.seek(0, os.SEEK_END)
        # The end of a line whose start is in an earlier chunk.
        rest = b""
        while pos > 0:
            size = min(_HISTORY_CHUNK, pos)
            pos -= size
            history.seek(pos)
            data = history.read(size) + rest
            if pos > 0:
                first_end = data.find(b"\n")
                if first_end < 0:
                    rest = data
                    continue
                rest, data = data[:first_end], data[first_end + 1:]
            if _COST_STATE_MARK not in data:
                continue
            for line in reversed(data.split(b"\n")):
                if _COST_STATE_MARK in line:
                    total = _saved_cost(line)
                    if total is not None:
                        return total
    return 0.0


# A CLI process that resumes a conversation loads it from its last
# compaction: the entries after that one, and the earlier entries that the
# compaction kept. The history file still has every entry.
_COMPACTION_SUBTYPE = "compact_boundary"
_COMPACTION_MARK = b'"' + _COMPACTION_SUBTYPE.encode() + b'"'


def _history_entry(line: bytes) -> dict[str, Any] | None:
    """Return the entry on one line of a history file, or None when the
    line holds no entry."""
    try:
        entry = json.loads(line)
    except ValueError:
        return None
    return entry if isinstance(entry, dict) else None


def _kept_by_compaction(entry: dict[str, Any]) -> set[str] | None:
    """Return the ids of the earlier entries that the compaction *entry*
    kept, or None when *entry* is not a compaction of the conversation."""
    if (
        entry.get("type") != "system"
        or entry.get("subtype") != _COMPACTION_SUBTYPE
        or entry.get("isSidechain")
    ):
        return None
    kept: set[str] = set()
    meta = entry.get("compactMetadata")
    if not isinstance(meta, dict):
        return kept
    messages = meta.get("preservedMessages")
    if isinstance(messages, dict) and isinstance(messages.get("uuids"), list):
        kept.update(u for u in messages["uuids"] if isinstance(u, str))
    segment = meta.get("preservedSegment")
    if isinstance(segment, dict):
        kept.update(
            u for u in (segment.get("headUuid"), segment.get("tailUuid"))
            if isinstance(u, str)
        )
    return kept


def _compacted_away(path: str, entry_uuid: str) -> bool:
    """Return True when a CLI process that resumes the history file at
    *path* does not load the entry *entry_uuid*: the conversation was
    compacted after the entry, and the last compaction did not keep it.

    False also when the file has no such entry.
    """
    mark = entry_uuid.encode()
    found = away = False
    with open(path, "rb") as history:
        for line in history:
            if not found:
                if mark in line:
                    entry = _history_entry(line)
                    found = entry is not None and entry.get("uuid") == entry_uuid
            elif _COMPACTION_MARK in line:
                entry = _history_entry(line)
                kept = _kept_by_compaction(entry) if entry is not None else None
                if kept is not None:
                    away = entry_uuid not in kept
    return away


def _copy_history(
    path: str, target: str, last_uuid: str, old_id: str, new_id: str,
) -> bool:
    """Write to *target* the history file at *path* up to the entry
    *last_uuid*, as the history of the conversation *new_id*.

    The copy is what the file held when that entry was its last one. The
    entries keep their ids and get the session id *new_id* in place of
    *old_id*, as in a fork that the CLI makes itself. Returns False, and
    writes no file, when *path* has no such entry.
    """
    mark = last_uuid.encode()
    old = b'"sessionId":"' + old_id.encode() + b'"'
    new = b'"sessionId":"' + new_id.encode() + b'"'
    partial = target + ".partial"
    complete = False
    try:
        # 0600, as the CLI writes its history files.
        fd = os.open(partial, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with open(path, "rb") as history, open(fd, "wb") as copy:
            for line in history:
                copy.write(line.replace(old, new))
                if mark not in line:
                    continue
                entry = _history_entry(line)
                if entry is not None and entry.get("uuid") == last_uuid:
                    if not line.endswith(b"\n"):
                        copy.write(b"\n")
                    complete = True
                    break
        if complete:
            os.replace(partial, target)
    finally:
        if not complete:
            with contextlib.suppress(OSError):
                os.unlink(partial)
    return complete


# ------------------------------------------------------------------ #
#  SDK message → normalized events                                     #
# ------------------------------------------------------------------ #

def translate_message(message: Any) -> list[ev.AgentEvent]:
    """Translate one SDK stream message into normalized agent events.

    One message may yield several events (a multi-block
    ``AssistantMessage``). Unknown message types yield nothing.
    """
    out: list[ev.AgentEvent] = []

    if isinstance(message, AssistantMessage):
        parent_id = getattr(message, "parent_tool_use_id", None)
        # Serving-model observation — main-agent messages only: sub-agents
        # legitimately run different models (Agent tool `model` opt,
        # built-in agent defaults), which must not pollute turn cost
        # attribution or fire serving-model change events.
        msg_model = getattr(message, "model", None)
        if msg_model and msg_model != ev.SYNTHETIC_MODEL and parent_id is None:
            out.append(ev.ModelObserved(model=msg_model))

        for block in message.content:
            if isinstance(block, TextBlock):
                out.append(ev.TextDelta(
                    text=block.text, parent_tool_use_id=parent_id,
                ))
            elif ThinkingBlock is not None and isinstance(block, ThinkingBlock):
                thinking = getattr(block, "thinking", "") or ""
                if not thinking:
                    # Empty thinking block (e.g. display="omitted", or
                    # simple queries on low effort). Nothing visible to
                    # render — never fall back to str(block) as that
                    # leaks the ThinkingBlock(...) repr into the UI.
                    continue
                out.append(ev.ThinkingDelta(
                    text=thinking, parent_tool_use_id=parent_id,
                ))
            elif isinstance(block, ToolUseBlock):
                tool_input = getattr(block, "input", {})
                tool_name = getattr(block, "name", None) or str(block)
                tool_use_id = getattr(block, "id", None)
                out.append(ev.ToolUse(
                    tool_use_id=tool_use_id,
                    name=tool_name,
                    input=tool_input,
                    parent_tool_use_id=parent_id,
                ))
                # Sub-agent lifecycle. Claude Code 2.1.x renamed the
                # subagent-spawning tool from ``Task`` → ``Agent``; match
                # both so old session history still opens panels on replay.
                if tool_name in ("Task", "Agent") and tool_use_id:
                    out.append(ev.SubagentStarted(
                        tool_use_id=tool_use_id,
                        subagent_type=str(
                            tool_input.get(
                                "subagent_type", tool_input.get("model", "agent"),
                            )
                        ),
                        description=str(tool_input.get("description", "")),
                        model=str(tool_input.get("model", "")) or None,
                        # Set for a nested spawn (an agent's own Agent call).
                        parent_tool_use_id=parent_id,
                    ))
            elif isinstance(block, ToolResultBlock):
                out.append(_translate_tool_result(block, parent_id))

        # A sub-agent's model call: keep its model and usage for the agent's
        # own tokens and cost (the parent turn never sees them). Frames of
        # one call share a message id; the registry keeps the last one.
        usage = getattr(message, "usage", None)
        if parent_id is not None and isinstance(usage, dict) and usage:
            out.append(ev.SubagentUsage(
                parent_tool_use_id=parent_id,
                message_id=(
                    getattr(message, "message_id", None)
                    or getattr(message, "uuid", None)
                ),
                model=msg_model or None,
                usage=dict(usage),
            ))

    elif isinstance(message, UserMessage):
        parent_id = getattr(message, "parent_tool_use_id", None)
        content = getattr(message, "content", [])
        if isinstance(content, list):
            results = [b for b in content if isinstance(b, ToolResultBlock)]
            # The structured tool output describes the message's one tool
            # result; with several results it cannot be attributed.
            structured = getattr(message, "tool_use_result", None)
            # In its place the CLI puts a fixed notice when the person
            # stopped the call or refused it.
            rejected = len(results) == 1 and structured == USER_REJECTED_TOOL_USE
            if len(results) != 1 or not isinstance(structured, dict):
                structured = None
            for block in results:
                out.append(_translate_tool_result(
                    block, parent_id, structured=structured, rejected=rejected,
                ))

    elif isinstance(message, SystemMessage):
        subtype = getattr(message, "subtype", "") or ""
        data = dict(getattr(message, "data", None) or {})
        # Older SDK shapes put some fields at the message top level —
        # merge them so the engine reads one dict.
        for key in ("task_id", "description", "status", "tool_use_id", "summary"):
            if key not in data:
                value = getattr(message, key, None)
                if value is not None:
                    data[key] = value
        out.append(ev.SystemEvent(subtype=subtype, data=data))

    elif isinstance(message, ResultMessage):
        usage = (
            ev.NormalizedUsage.from_anthropic(message.usage)
            if message.usage else None
        )
        status, error = _result_outcome(message)
        out.append(ev.TurnCompleted(
            native_session_id=message.session_id,
            model=None,  # claude reports the model per AssistantMessage
            usage=usage,
            # A running total, which a process that resumes a
            # conversation continues — the engine diffs it
            # (cost_is_cumulative capability).
            total_cost_usd=getattr(message, "total_cost_usd", None),
            duration_ms=getattr(message, "duration_ms", None),
            duration_api_ms=getattr(message, "duration_api_ms", None),
            num_turns=getattr(message, "num_turns", None),
            status=status,
            error=error,
        ))

    return out


def _result_outcome(message: ResultMessage) -> tuple[ev.TurnStatus, str | None]:
    reason = getattr(message, "terminal_reason", None)
    if reason in {"aborted_streaming", "aborted_tools"}:
        return "interrupted", reason.replace("_", " ")

    subtype = getattr(message, "subtype", "")
    if not getattr(message, "is_error", False) and subtype == "success":
        return "completed", None

    errors = getattr(message, "errors", None)
    if errors:
        detail = "; ".join(errors)
    elif reason == "max_turns":
        turns = getattr(message, "num_turns", None)
        detail = f"max turns ({turns}) exhausted" if turns is not None else "max turns exhausted"
    elif status := getattr(message, "api_error_status", None):
        detail = f"API error (HTTP {status})"
    elif getattr(message, "stop_reason", None) == "refusal":
        # The model's safeguards stopped the response, and no other model
        # answered in its place: agent.refusal_fallback is off, or the CLI
        # has no model to switch to. The CLI reports it as an API error
        # without a status; its own words, with the category, are the turn's
        # last text.
        detail = "model refusal: safeguards stopped the response"
    else:
        detail = (reason or subtype or "Claude turn failed").replace("_", " ")
    return "failed", detail


# Categories of the CLI's context report that are not part of its
# ``totalTokens``: the room that is still free and the room kept back for
# auto-compact. Deferred categories (``isDeferred``, tools that load only
# when the model searches for them) are not part of it either.
_CONTEXT_ROOM_CATEGORIES = frozenset({"Free space", "Autocompact buffer"})


def context_breakdown(report: dict[str, Any]) -> dict[str, Any]:
    """The ``AgentClient.context_usage`` shape of the CLI's context report
    (``get_context_usage``). Categories with no tokens are left out."""
    categories = [
        {"name": str(c.get("name") or ""), "tokens": int(c.get("tokens") or 0)}
        for c in report.get("categories") or []
        if not c.get("isDeferred")
        and c.get("name") not in _CONTEXT_ROOM_CATEGORIES
        and (c.get("tokens") or 0) > 0
    ]
    threshold = report.get("autoCompactThreshold")
    return {
        "total_tokens": int(report.get("totalTokens") or 0),
        "max_tokens": int(report.get("rawMaxTokens") or report.get("maxTokens") or 0),
        "auto_compact_threshold": (
            int(threshold) if threshold and report.get("isAutoCompactEnabled") else None
        ),
        "categories": categories,
    }


# What the CLI reports as ``tool_use_result`` for a tool use that the person
# stopped while it ran, or refused: the tool gave no result, and the content
# of the tool result is the CLI's notice to the model.
USER_REJECTED_TOOL_USE = "User rejected tool use"


def _translate_tool_result(
    block: ToolResultBlock, parent_id: str | None,
    *, structured: dict[str, Any] | None = None, rejected: bool = False,
) -> ev.ToolResult:
    return ev.ToolResult(
        tool_use_id=getattr(block, "tool_use_id", None),
        content=block.content,
        is_error=bool(getattr(block, "is_error", False) or False),
        parent_tool_use_id=parent_id,
        structured=structured,
        rejected=rejected,
    )


def lockdown_denial(tool_name: str, tool_input: dict[str, Any]) -> str | None:
    """Why a locked instance refuses this file-writing tool call, if it does.

    A locked instance promises that the config it runs came from a reviewed,
    merged change. The write guards on the REST and MCP surfaces enforce that for
    callers coming in over the network; the agent's own ``Write``/``Edit`` did not
    go through any of them, and every non-interactive tool here is auto-approved.
    This is where that gap closes.

    **Scope, precisely.** It covers the tools that name a path — ``Write``,
    ``Edit``, ``NotebookEdit`` — and nothing else. It is emphatically not a
    sandbox: ``Bash`` is auto-approved on the same code path, so an agent that
    means to write ``<workspace>/config/`` can still do it through a shell. That
    is a known and documented limitation. Filtering command strings is not the
    answer — quoting, ``sh -c``, redirection, ``python -c``, ``tee`` and every
    editor defeat it — and a filter that looks like a boundary without being one
    is worse than a gap someone can read about. Real sandboxing is separate work.

    What this does buy is that the ordinary way an agent edits a file no longer
    silently rewrites the config the box is promising to run, and that the refusal
    says what to do instead.
    """
    if tool_name not in FILE_MODIFY_TOOLS:
        return None
    path = tool_input.get("file_path") or tool_input.get("notebook_path")
    if not path:
        return None
    from nerve.config import tracked_config_write_refusal

    try:
        return tracked_config_write_refusal(path)
    except Exception as e:  # noqa: BLE001 — a broken guard must not kill the turn
        logger.warning("lockdown write check failed for %r: %s", path, e)
        return None


# ------------------------------------------------------------------ #
#  GitHub write gate                                                   #
# ------------------------------------------------------------------ #

def github_gate_check(
    hub: Any, tool_name: str, tool_input: dict[str, Any],
) -> tuple[str, dict[str, Any] | None, list[github_gate.Write]]:
    """What the GitHub write gate makes of one tool call.

    ``("pass", None, [])``: not a GitHub write. ``("allow", input, writes)``:
    runs without a card (CI reruns, or the person's "push"/"post" message
    ordered exactly these writes); ``input`` is the rewritten tool input that
    carries the approval for the git/gh wrappers, or None to run as is.
    ``("ask", None, writes)``: the person has to approve it.
    """
    if tool_name != "Bash":
        return "pass", None, []
    command = tool_input.get("command")
    if not isinstance(command, str) or not command:
        return "pass", None, []
    writes = github_gate.classify_command(command)
    if not writes:
        return "pass", None, []
    message_of = getattr(hub, "turn_person_message", None)
    message = message_of() if callable(message_of) else None
    verbs = github_gate.message_verbs(message)
    if github_gate.runs_without_card(writes, verbs):
        if not github_gate.needs_person(writes):
            return "allow", None, writes
        logger.info(
            "Session %s: GitHub write allowed by the person's message %r: %s",
            getattr(hub, "session_id", "?"), message, github_gate.describe(writes),
        )
        return "allow", _approved_input(tool_input, writes), writes
    return "ask", None, writes


def _github_gate_on(config: Any) -> bool:
    """``agent.github_write_gate`` (minimal test configs lack it: off).
    On, it also points the gate at ``~/.nerve/github-gate`` (nerve.paths)."""
    on = bool(getattr(getattr(config, "agent", None), "github_write_gate", False))
    if on and not os.environ.get(github_gate.GATE_DIR_ENV):
        from nerve.paths import nerve_path

        github_gate.configure(nerve_path("github-gate"))
    return on


def _approved_input(tool_input: dict[str, Any], writes: list[github_gate.Write]) -> dict[str, Any]:
    nonce = github_gate.issue_approval(github_gate.describe(writes))
    return {**tool_input, "command": github_gate.approved_command(tool_input["command"], nonce)}


def github_approval_payload(
    tool_input: dict[str, Any], writes: list[github_gate.Write],
) -> dict[str, Any]:
    """The ``command_approval`` card's input (see web ApprovalCard)."""
    return {
        "title": "Agent wants to write to GitHub",
        "item": {"command": tool_input.get("command", "")},
        "reason": github_gate.describe(writes),
        "github": True,
    }


# ------------------------------------------------------------------ #
#  can_use_tool adapter                                                #
# ------------------------------------------------------------------ #

class ClaudeToolPermissions:
    """Adapts the backend-neutral :class:`InteractiveToolHandler` into the
    SDK's ``can_use_tool`` callback.

    * File-modifying tools trigger a pre-execution snapshot (redundant
      with the PreToolUse hook, kept as belt-and-suspenders).
    * Interactive built-ins are denied on a non-interactive channel. On an
      interactive one, ``AskUserQuestion`` and ``ExitPlanMode`` pause via the
      hub and translate its outcome into ``PermissionResultAllow/Deny``;
      ``EnterPlanMode`` is allowed without a pause.
    * With ``github_gate``, a Bash command that writes to GitHub waits for
      the person's approval (:func:`github_gate_check`). The PreToolUse grant
      hook leaves exactly these commands undecided so they come here.
    * Everything else auto-approves with zero overhead.
    """

    def __init__(self, hub: InteractiveToolHandler, *, github_gate: bool = False):
        self._hub = hub
        self._github_gate = github_gate

    async def can_use_tool(
        self,
        tool_name: str,
        tool_input: dict[str, Any],
        context: ToolPermissionContext,
    ) -> PermissionResult:
        hub = self._hub
        # Checked before the snapshot: a refused write has nothing to snapshot,
        # and marking it snapshotted would suppress the snapshot of a later,
        # allowed write to the same path.
        denial = lockdown_denial(tool_name, tool_input)
        if denial:
            logger.info(
                "Session %s: denying %s under lockdown (%s)",
                hub.session_id, tool_name,
                tool_input.get("file_path") or tool_input.get("notebook_path"),
            )
            return PermissionResultDeny(message=denial)

        # Capture pre-execution file snapshot for diff tracking
        # (also done via PreToolUse hook in the backend as primary path).
        if hub.snapshot_fn and tool_name in FILE_MODIFY_TOOLS:
            file_path = tool_input.get("file_path") or tool_input.get("notebook_path")
            if file_path and hub.mark_snapshotted(file_path):
                content = _read_file_safe(file_path)
                try:
                    await hub.snapshot_fn(hub.session_id, file_path, content)
                except Exception as e:
                    logger.warning(
                        "Failed to save file snapshot for %s: %s", file_path, e,
                    )

        if self._github_gate and tool_name == "Bash":
            gate, updated, writes = github_gate_check(hub, tool_name, tool_input)
            if gate == "allow":
                return PermissionResultAllow(updated_input=updated) if updated else PermissionResultAllow()
            if gate == "ask":
                logger.info(
                    "Session %s: asking the person about a GitHub write: %s",
                    hub.session_id, github_gate.describe(writes),
                )
                outcome = await hub.request_github_approval(
                    github_approval_payload(tool_input, writes),
                )
                if outcome.approved:
                    return PermissionResultAllow(updated_input=_approved_input(tool_input, writes))
                return PermissionResultDeny(
                    message=f"GitHub write not approved: {outcome.message or 'declined'}",
                )

        if tool_name not in INTERACTIVE_TOOLS:
            return PermissionResultAllow()

        # Non-interactive channels: deny immediately to prevent deadlocks
        if not hub.interactive_capable:
            deny_messages = {
                "AskUserQuestion": (
                    "AskUserQuestion is not available in this channel. "
                    "Use the Nerve `ask_user` tool to ask the user questions asynchronously."
                ),
                "EnterPlanMode": (
                    "Plan mode is not available in non-web sessions. "
                    "Proceed with implementation directly."
                ),
                "ExitPlanMode": (
                    "Plan mode is not available in non-web sessions."
                ),
            }
            logger.info(
                "Session %s: auto-denying %s (non-interactive channel)",
                hub.session_id, tool_name,
            )
            return PermissionResultDeny(
                message=deny_messages.get(
                    tool_name,
                    f"{tool_name} is not available in this channel.",
                )
            )

        # Entering plan mode only restricts the agent (it reads and writes
        # its plan file until ExitPlanMode), so asking the person to allow it
        # is a click without a decision: allow it at once. The decision is
        # ExitPlanMode's, which still pauses below. (The bundled CLI does not
        # even ask: it switches to plan mode itself. This covers one that does.)
        if tool_name == "EnterPlanMode":
            return PermissionResultAllow()

        # A foreground sub-agent's question names the agent that asked.
        agent_task_id = getattr(context, "agent_id", None)
        if agent_task_id:
            outcome = await hub.request_interaction(
                tool_name, tool_input, agent_task_id=agent_task_id,
            )
        else:
            outcome = await hub.request_interaction(tool_name, tool_input)
        if outcome.cancelled:
            return PermissionResultDeny(
                message=outcome.message or "Session stopped by user.",
                interrupt=True,
            )
        if outcome.denied:
            return PermissionResultDeny(
                message=outcome.message or "Declined by user.",
            )
        # For AskUserQuestion: inject answers into the tool input
        if tool_name == "AskUserQuestion" and outcome.result:
            updated = {**tool_input, "answers": outcome.result}
            return PermissionResultAllow(updated_input=updated)
        # ExitPlanMode approved with the person's edit of the plan
        # (``{"plan": text}``): the CLI saves the text to the plan file and
        # tells the agent the approved plan was edited by the user.
        edited = _edited_plan(outcome.result) if tool_name == "ExitPlanMode" else None
        if edited is not None:
            return PermissionResultAllow(updated_input={**tool_input, "plan": edited})
        # Otherwise just allow (a refusal carried the person's words as the
        # deny message above)
        return PermissionResultAllow()


def _edited_plan(result: Any) -> str | None:
    """The plan text a person approved with their edits, from the answer of an
    ``ExitPlanMode`` pause: ``{"plan": "<non-empty text>"}``. ``None`` for a
    plain approval (no result) or anything else."""
    if not isinstance(result, dict):
        return None
    plan = result.get("plan")
    return plan if isinstance(plan, str) and plan.strip() else None


# ------------------------------------------------------------------ #
#  Backend                                                             #
# ------------------------------------------------------------------ #

def _hook_texts(text: str) -> list[str]:
    """``text`` in parts of at most :data:`_MAX_HOOK_TEXT_CHARS` characters,
    one for each hook. A part ends at the end of a line, and a line that is
    longer than that is a part of its own."""
    parts: list[str] = []
    part = ""
    for line in text.splitlines(keepends=True):
        if part and len(part) + len(line) > _MAX_HOOK_TEXT_CHARS:
            parts.append(part)
            part = ""
        part += line
    return [*parts, part]


class ClaudeBackend:
    """Claude Agent SDK backend."""

    name = "claude"
    capabilities = BackendCapabilities(
        cost_is_cumulative=True,
        supports_idle_stream=True,
        supports_cache_ttl=True,
        supports_context_window=True,
        interactive_builtins=True,
        reports_context_window=False,
        supports_task_stop=True,
        supports_task_background=True,
        supports_agent_transcripts=True,
        supports_context_usage=True,
        supports_compact=True,
        supports_side_question=True,
        supports_steer=True,
    )

    def __init__(self, deps: Any):
        self._deps = deps

    @property
    def config(self):
        """The live config, resolved per read rather than captured.

        Everything below builds SDK options straight off this — the model, the
        thinking budget, the 1M-context header, the sub-agent permission mode.
        Holding a reference would freeze all of them at start-up while the
        engine's own copy moved on with a reload, so the context bar could show
        a 200k budget for sessions still being opened with the 1M header.
        """
        return self._deps.config()

    # -- policy -------------------------------------------------------- #

    def default_model(self, source: str) -> str:
        if source in ("cron", "hook"):
            return self.config.agent.cron_model
        return self.config.agent.model

    def excluded_tools(self) -> set[str]:
        # No exclusion of the runtime's own: the CLI's wakeup tool is
        # removed (see ``disallowed_tools``), so ``schedule_wakeup`` is
        # served here as on every other backend.
        return config_excluded_tools(self.config, self._deps.library())

    def validate_resume_target(self, native_id: str, cwd: str) -> bool:
        """Check whether Claude Code still has the conversation .jsonl
        for the given SDK session ID on this filesystem.

        The CLI stores history at::

            ~/.claude/projects/<encoded-cwd>/<sdk_session_id>.jsonl

        where <encoded-cwd> is the absolute cwd path with every character
        outside [a-zA-Z0-9] replaced by '-'. A name over 200 characters
        gets a hash suffix (see ``_PROJECT_DIR_MAX_LEN``).  The CLI
        resolves the cwd symlink before encoding, so when the workspace
        is itself a symlink the history lives under the
        *realpath*-encoded directory. Check the realpath first and fall
        back to the unresolved path.

        Best-effort: any unexpected error returns True so we still
        attempt the resume and let the CLI surface the real error.
        """
        try:
            return self._history_file(native_id, cwd) is not None
        except Exception as e:
            logger.debug(
                "Could not stat resume jsonl for %s: %s, assuming present",
                native_id[:12], e,
            )
            return True

    def _history_file(self, native_id: str, cwd: str) -> str | None:
        """Return the path of the conversation .jsonl of *native_id*, or
        None when this filesystem has none (see
        :meth:`validate_resume_target` for where the CLI keeps it)."""
        projects = os.path.expanduser("~/.claude/projects")
        bases = [os.path.realpath(cwd)]
        if cwd not in bases:
            bases.append(cwd)
        for base in bases:
            encoded = _encode_project_dir(base)
            if len(encoded) <= _PROJECT_DIR_MAX_LEN:
                names = [encoded]
            else:
                names = _long_project_dir_names(projects, encoded)
            for name in names:
                jsonl = projects + "/" + name + "/" + native_id + ".jsonl"
                if os.path.isfile(jsonl):
                    return jsonl
        return None

    def cost_counter_start(self, native_id: str, cwd: str) -> float:
        """Return the cost at which a new CLI process starts its counter
        when it resumes the conversation *native_id* or forks from it.

        A CLI process reports ``total_cost_usd`` as a running total. When
        the process ends normally, it writes that total to the
        conversation's history. The next process that resumes the
        conversation, or forks from it, continues from the last total in
        the history. A conversation whose history has no total starts at
        zero. A process that is still running, or that was killed, wrote
        no total for its own turns. :meth:`ClaudeClient.disconnect` kills
        the process, so the history gets a total when the process ends by
        itself: when its input closes or it gets SIGTERM, as at a stop of
        the gateway.

        Returns 0.0 when the history has no total or cannot be read.
        """
        try:
            path = self._history_file(native_id, cwd)
            return _last_saved_cost(path) if path else 0.0
        except Exception as e:
            logger.warning(
                "Could not read the saved cost of %s: %s; the counter is "
                "taken to start at zero", native_id[:12], e,
            )
            return 0.0

    def write_fork_conversation(
        self, native_id: str, turn_id: str, cwd: str,
    ) -> str | None:
        """Write the conversation of a fork of *native_id* that ends with
        the turn *turn_id*, when the CLI cannot make that fork, and return
        its id. Returns None when the CLI can.

        The CLI makes a fork that ends at a turn with
        ``--resume-session-at``, and it looks for the turn's last entry
        among the entries that it loads on a resume. It does not load an
        entry that a later compaction did not keep
        (:func:`_compacted_away`): the process then ends with "No message
        found with message.uuid of ...", for every message to the fork.

        The history file still has that entry and the ones before it. The
        fork's conversation is a copy of the file up to the entry, under a
        new id (:func:`_copy_history`). A CLI process that resumes the copy
        has the conversation as it was when the turn ended.
        """
        path = self._history_file(native_id, cwd)
        if path is None or not _compacted_away(path, turn_id):
            return None
        fork_id = str(uuid.uuid4())
        target = os.path.join(os.path.dirname(path), fork_id + ".jsonl")
        if not _copy_history(path, target, turn_id, native_id, fork_id):
            return None
        return fork_id

    # -- client construction ------------------------------------------- #

    async def create_client(self, spec: SessionSpec) -> "ClaudeClient":
        options = self._build_options(spec)
        client = ClaudeClient(
            spec, options,
            subagents=getattr(self.config.agent, "subagents", None),
        )
        await client.connect()
        return client

    def _build_options(self, spec: SessionSpec) -> ClaudeAgentOptions:
        """Build SDK client options for a session (moved from engine)."""
        config = self.config
        session_id = spec.session_id

        # Always via file, never inline — argv is world-readable and this
        # prompt is the instance's private context (see the module comment).
        sp_path = self._write_system_prompt_file(session_id, spec.system_prompt)
        system_prompt: dict[str, Any] = {"type": "file", "path": sp_path}
        logger.debug(
            "Session %s: system prompt %d bytes passed via file %s",
            session_id[:8], len(spec.system_prompt), sp_path,
        )

        # Local Ollama models are reached through the proxy and speak the
        # OpenAI-translated API — Anthropic-only knobs (extended thinking,
        # effort, the context-1m beta) don't apply and may break
        # translation, so suppress them for non-Claude models.
        selected_model = spec.model or config.agent.model
        is_ollama_model = (
            config.ollama.enabled and "claude" not in selected_model.lower()
        )

        effort = (
            None if is_ollama_model
            else self._effective_effort(spec.effort, selected_model)
        )
        thinking_config = (
            None if is_ollama_model
            else self._parse_thinking_config(
                config.agent.thinking, selected_model, effort,
            )
        )
        # Some subscriptions reject the context-1m beta for specific models
        # (some Sonnet models, for instance) — skip the beta header for those.
        betas = (
            ["context-1m-2025-08-07"]
            if not is_ollama_model
            and config.agent.context_1m_enabled_for(spec.model)
            else []
        )

        hooks = self._build_hooks(spec)

        def _cli_stderr(line: str) -> None:
            stripped = line.rstrip()
            if not stripped:
                return
            # Filter debug-to-stderr output by severity
            if "[ERROR]" in stripped or "[FATAL]" in stripped:
                logger.error("CLI stderr [%s]: %s", session_id[:8], stripped)
            elif "[WARN]" in stripped:
                logger.warning("CLI stderr [%s]: %s", session_id[:8], stripped)
            elif "[DEBUG]" in stripped or "[INFO]" in stripped:
                logger.debug("CLI stderr [%s]: %s", session_id[:8], stripped)
            else:
                # Non-debug lines (e.g. raw warnings from the CLI)
                logger.warning("CLI stderr [%s]: %s", session_id[:8], stripped)

        # The CLI sends each user message back when the model reads it: a
        # steered message (ClaudeClient.steer) is delivered at its echo.
        extra_args: dict[str, str | None] = {
            "debug-to-stderr": None, "replay-user-messages": None,
        }
        # Opus 4.7 defaults thinking.display to "omitted", returning empty
        # thinking blocks with only a signature (for multi-turn continuity).
        # Force "summarized" so the UI actually has thinking text to render.
        # The CLI ignores this flag when thinking is disabled.
        # NOTE: --thinking-display hangs on Bedrock (multi-turn after
        # ToolSearch never returns). Disabled for Bedrock until the
        # provider bug is fixed.
        if (
            thinking_config
            and thinking_config.get("type") != "disabled"
            and not config.provider.is_bedrock
        ):
            extra_args["thinking-display"] = "summarized"

        can_use_tool = None
        if spec.interactive is not None:
            can_use_tool = ClaudeToolPermissions(
                spec.interactive, github_gate=_github_gate_on(self.config),
            ).can_use_tool

        options = ClaudeAgentOptions(
            model=selected_model,
            system_prompt=system_prompt,
            # 0 (or anything non-positive) = no cap: None keeps `--max-turns`
            # off the CLI command line, and the turn runs to completion.
            max_turns=spec.max_turns if spec.max_turns > 0 else None,
            # No permission_mode — can_use_tool callback handles all
            # permissions. Interactive tools pause for user input;
            # everything else auto-approves.
            can_use_tool=can_use_tool,
            thinking=thinking_config,
            effort=effort,
            betas=betas,
            resume=spec.resume_native_id,
            fork_session=spec.fork,
            # Mid-conversation fork: truncate the resumed transcript at the
            # kept turn's last entry (we record it per turn as
            # native_turn_id — see ClaudeClient._translate_and_capture).
            # Guarded on spec.fork: without fork_session this flag would
            # truncate the ORIGINAL session in place.
            resume_session_at=(
                spec.fork_last_turn_id if spec.fork else None
            ),
            hooks=hooks,
            stderr=_cli_stderr,
            extra_args=extra_args,
            # Per-line cap on the CLI's stdout.  The SDK default (1 MiB) is
            # fatal to the turn the moment a Read returns a screenshot — see
            # AgentConfig.cli_max_message_bytes.
            max_buffer_size=config.agent.cli_max_message_bytes,
            # No allowed_tools — can_use_tool handles permissions.
            # External MCP server tools are discovered at connection time,
            # so we can't enumerate them upfront.
            #
            # Remove the CLI's scheduling tools — Nerve has its own cron
            # system, and a session schedules a wakeup with Nerve's
            # ``schedule_wakeup`` tool, which the cron-service sweep fires.
            # The CLI's ``ScheduleWakeup`` cannot serve: with its scheduler
            # off (CLAUDE_CODE_DISABLE_CRON in ``_build_env``) newer CLIs
            # list the tool and refuse every call, and with the scheduler
            # on the CLI fires the wakeup itself, between Nerve's turns.
            #
            # Also remove the tools of the MCP gateway's catalog that only the
            # runtime calls (``_runtime_only_tools``).
            disallowed_tools=[
                "CronCreate", "CronList", "CronDelete", "ScheduleWakeup",
                *self._runtime_only_tools(),
            ],
            env=self._build_env(
                cache_ttl=spec.cache_ttl,
                context_window=spec.context_window,
                inference_principal=spec.inference_principal,
                inference_trigger=spec.inference_trigger,
                inference_origin=spec.inference_origin,
            ),
            cwd=spec.cwd,
            # Load no filesystem settings/memory: Nerve owns the entire
            # prompt. It injects the full identity/memory bundle
            # (SOUL/IDENTITY/USER/AGENTS/TOOLS/MEMORY) via ``system_prompt``
            # and passes permissions (``can_use_tool``), MCP (``mcp_servers``),
            # hooks and env explicitly. Left at the default, the CLI would also
            # auto-load ~/.claude/CLAUDE.md — the same bundle the Claude Code
            # renderer writes for external claude-code use — duplicating tens
            # of thousands of tokens every turn. ["project"] is NOT enough: the
            # workspace lives under $HOME, so project-root detection climbs to
            # $HOME and loads the user-level CLAUDE.md under both the "user" and
            # "project" sources. Native skills/plugins are unaffected — they
            # load via ``plugins`` (--plugin-dir), independent of this setting.
            setting_sources=[],
            mcp_servers=self._build_mcp_servers(spec.session_id, spec.excluded_tools),
            # External mode: the CLI reads no MCP configuration other than
            # ``mcp_servers``, which holds the MCP gateway's servers.
            strict_mcp_config=self._deps.managed_mcp,
            # Claude Code plugins — loaded via --plugin-dir so the CLI
            # handles OAuth, credentials, and plugin lifecycle natively.
            plugins=self._deps.claude_plugins(),
            # Foreground and nested sub-agents' text and thinking reach Nerve
            # too (background agents always stream everything); the engine
            # routes all of it to the agent registry, never into the turn.
            forward_subagent_text=bool(getattr(
                getattr(config.agent, "subagents", None),
                "forward_subagent_text", False,
            )),
        )
        # A launcher stands where the CLI stood on the command line and is
        # told which CLI to become (see agent.cli_launcher).
        launch = self._cli_launch()
        if launch:
            options.cli_path, options.env[CLI_PATH_ENV] = launch
        return options

    def _system_prompt_dir(self) -> Path:
        """Owner-only directory holding the per-session system prompts.

        ``mkdir(exist_ok=True)`` does not touch the mode of a directory
        that already exists, and the pre-hardening code created this one
        at the umask default (0755 on most hosts) — so the chmod is
        unconditional, not just part of the create. That is the upgrade
        path for every install that ran the old code; without it the dir
        stays world-traversable forever.
        """
        d = Path(self.config.workspace) / ".nerve" / "cache" / "system_prompts"
        d.mkdir(parents=True, exist_ok=True, mode=0o700)
        try:
            os.chmod(d, 0o700)
        except OSError as e:  # read-only FS, or someone else owns it
            logger.warning("Could not restrict %s to 0700: %s", d, e)
        return d

    def _write_system_prompt_file(self, session_id: str, content: str) -> str:
        """Write the system prompt to disk 0600 and return its path.

        Deterministic filename so a session that reconnects (resume) gets
        the same prompt without re-writing. The write is atomic and the
        mode is in place *before* the content is, so the bundle is never
        briefly readable at the process umask — same discipline the Codex
        backend uses for the files it generates.
        """
        dir_path = self._system_prompt_dir()
        self._sweep_system_prompt_dir(dir_path)

        safe_id = re.sub(r"[^A-Za-z0-9_.-]", "_", session_id)[:120]
        path = dir_path / f"{safe_id}.md"
        atomic_write_text(path, content, mode=0o600)
        return str(path)

    @staticmethod
    def _sweep_system_prompt_dir(dir_path: Path) -> None:
        """Drop spills older than 7d; clamp whatever is left to 0600.

        Two jobs, one pass over the directory. The GC is what keeps a
        long-lived workspace from accumulating a prompt file per session
        forever. The clamp is the upgrade path for files the
        pre-hardening code already wrote at 0644: they hold the full
        identity bundle and would otherwise sit there world-readable
        until they aged out.

        Best-effort throughout — a file that cannot be removed or
        chmod'd (foreign owner, read-only mount) must not stop a session
        from starting.

        ``lstat``, not ``stat``: a symlink here is skipped rather than
        followed, so neither the unlink nor the chmod can be aimed at a
        file outside this directory by planting one.
        """
        cutoff = time.time() - 7 * 24 * 3600
        try:
            entries = list(dir_path.iterdir())
        except OSError:
            return
        for old in entries:
            try:
                st = old.lstat()
                if not stat.S_ISREG(st.st_mode):
                    continue
                if st.st_mtime < cutoff:
                    old.unlink()
                elif st.st_mode & 0o077:
                    os.chmod(old, 0o600)
            except OSError:
                pass

    def _cli_launch(self) -> tuple[str, str] | None:
        """``(launcher, cli)`` when a launcher starts the CLI
        (``agent.cli_launcher``): the program to run and the CLI it is to
        become. ``None`` when no launcher is set, or the one set cannot be
        used: the CLI then starts as it does without one, since an agent that
        works outside the launcher's limits is better than one that cannot
        start. The refusal is logged once per launcher.
        """
        launcher = os.path.expanduser(
            getattr(self.config.agent, "cli_launcher", "") or "",
        )
        if not launcher:
            return None
        if not os.path.isabs(launcher):
            problem = "is not an absolute path"
        elif not os.path.isfile(launcher):
            problem = "is not a file"
        elif not os.access(launcher, os.X_OK):
            problem = "is not executable"
        else:
            try:
                import importlib

                claude_transport = importlib.import_module(
                    "nerve.agent.backends.claude_transport",
                )
                return launcher, claude_transport.default_cli_path()
            except Exception as e:  # noqa: BLE001 — a moved seam must not break the session
                problem = f"cannot be told which CLI to start ({e})"
        if launcher not in _refused_launchers:
            _refused_launchers.add(launcher)
            logger.warning(
                "agent.cli_launcher %s %s; the CLI starts without it",
                launcher, problem,
            )
        return None

    def _build_env(
        self, cache_ttl: str = "5m", inference_principal: str | None = None,
        inference_trigger: str | None = None, inference_origin: str | None = None,
        context_window: int | None = None,
    ) -> dict[str, str]:
        """Build environment variables for the SDK subprocess.

        ``inference_principal``, ``inference_trigger`` and
        ``inference_origin``: the principal, the trigger and the origin that
        every model request of the process names (external mode; see
        nerve.inference_principal). ``context_window``: the size at which
        the CLI compacts the conversation; ``None`` leaves it to the CLI.
        """
        config = self.config
        env: dict[str, str] = {}
        # Prompt-cache TTL: the CLI natively supports the 1-hour TTL via
        # this env var. Resolved per client build by
        # nerve.agent.cache_policy — see that module for the policy.
        env.update(cache_ttl_env(cache_ttl, config.provider.is_bedrock))
        # The auto-compact window, as a plain number of tokens (every CLI
        # version reads that form). Nerve loads no settings files
        # (``setting_sources=[]``), so this variable is the only route of
        # the size into the CLI; without it the CLI picks a window for the
        # model. See nerve.agent.context_window.
        if context_window:
            env[CONTEXT_WINDOW_ENV] = str(int(context_window))
        # Disable the CLI's built-in cron/wakeup scheduler: nothing the CLI
        # scheduled may fire inside its process, where no turn of Nerve
        # reads it. Nerve owns wakeup timing (the ``schedule_wakeup`` tool
        # + the cron-service sweep); the CLI's own scheduling tools are
        # removed in ``disallowed_tools``.
        env["CLAUDE_CODE_DISABLE_CRON"] = "1"
        # Agent teams: gates the CLI's ``SendMessage`` tool. Without it the
        # Agent tool still tells the model to resume sub-agents via
        # SendMessage — in its own description and in every spawn result —
        # so the model reaches for a tool that was never registered. Nerve
        # loads no settings files (``setting_sources=[]``), so this env dict
        # is the flag's only route into the CLI. See agent.agent_teams.
        if config.agent.agent_teams:
            env["CLAUDE_CODE_EXPERIMENTAL_AGENT_TEAMS"] = "1"
        # A response that the model's safeguards stop twice: by default the
        # CLI lets another model answer for the rest of the session. Off, no
        # other model answers and the turn fails (``_result_outcome`` names
        # the reason). See agent.refusal_fallback.
        if not getattr(config.agent, "refusal_fallback", True):
            env["CLAUDE_CODE_DISABLE_REFUSAL_FALLBACK"] = "1"
        # MCP Apps host: the CLI tells MCP servers that this client shows
        # their ui:// views, and keeps tools that are for a view only out of
        # the model's tool list. See mcp_apps (docs/mcp-apps.md). Local mode
        # only: ``managed_mcp`` is external mode, where the feature is off.
        if getattr(config, "mcp_apps_active", False) and not getattr(
            self._deps, "managed_mcp", False,
        ):
            env[mcp_apps.HOST_ENV] = "1"
        if config.provider.is_bedrock:
            env["CLAUDE_CODE_USE_BEDROCK"] = "1"
            if config.provider.aws_region:
                env["AWS_REGION"] = config.provider.aws_region
            if config.provider.aws_profile:
                env["AWS_PROFILE"] = config.provider.aws_profile
            if config.provider.aws_access_key_id:
                env["AWS_ACCESS_KEY_ID"] = config.provider.aws_access_key_id
                env["AWS_SECRET_ACCESS_KEY"] = config.provider.aws_secret_access_key
        else:
            api_key = config.effective_api_key
            if api_key:
                env["ANTHROPIC_API_KEY"] = api_key
            elif getattr(config, "claude_oauth_token", ""):
                # A subscription token from `claude setup-token`: the CLI
                # reads it from this variable. An API key wins when both exist.
                env["CLAUDE_CODE_OAUTH_TOKEN"] = config.claude_oauth_token
            if config.proxy.enabled or config.anthropic_base_url:
                # The endpoint of Nerve's own SDK clients. The CLI adds /v1.
                env["ANTHROPIC_BASE_URL"] = (
                    config.anthropic_api_base_url.removesuffix("/v1/")
                )
        # Model-alias remapping: short aliases ("opus", "sonnet", ...) used
        # in Agent/Workflow tool model options, skill frontmatter, and cron
        # overrides resolve INSIDE the CLI via ANTHROPIC_DEFAULT_<ALIAS>_MODEL
        # env vars. Nerve defaults "opus" → nerve.config.DEFAULT_MODEL,
        # "sonnet" → nerve.config.DEFAULT_SONNET_MODEL, "haiku" →
        # nerve.config.DEFAULT_FAST_MODEL and "fable" →
        # nerve.config.DEFAULT_FALLBACK_MODEL (skipped on Bedrock, where
        # model IDs need a geo prefix — set agent.model_aliases with explicit
        # prefixed IDs there). Every alias is set because the CLI's own
        # mapping moves with its version: a newer CLI resolves an unset
        # alias to a newer model, and an endpoint that does not serve that
        # model yet answers with an error. The haiku value is also the CLI's
        # small fast model for background calls: the CLI reads
        # ANTHROPIC_SMALL_FAST_MODEL first and falls back to
        # ANTHROPIC_DEFAULT_HAIKU_MODEL.
        # User-configured aliases merge over the defaults; an empty value
        # unsets one (CLI built-in mapping wins).
        from nerve.config import (
            DEFAULT_FALLBACK_MODEL,
            DEFAULT_FAST_MODEL,
            DEFAULT_MODEL,
            DEFAULT_SONNET_MODEL,
        )

        aliases: dict[str, str] = {}
        if not config.provider.is_bedrock:
            aliases["opus"] = DEFAULT_MODEL
            aliases["sonnet"] = DEFAULT_SONNET_MODEL
            aliases["haiku"] = DEFAULT_FAST_MODEL
            aliases["fable"] = DEFAULT_FALLBACK_MODEL
        aliases.update(config.agent.model_aliases)
        for alias, target in aliases.items():
            env_name = _MODEL_ALIAS_ENV_VARS.get(alias.strip().lower())
            if env_name is None:
                logger.warning(
                    "Unknown model alias %r in agent.model_aliases "
                    "(supported: %s) — ignored",
                    alias, ", ".join(sorted(_MODEL_ALIAS_ENV_VARS)),
                )
                continue
            if target:
                env[env_name] = str(target)
        # The SDK merges this dict over Nerve's own environment, so an
        # inherited ANTHROPIC_CUSTOM_HEADERS is kept and extended here.
        env.update(custom_headers_env(
            inference_principal, trigger=inference_trigger, origin=inference_origin,
        ))
        # GitHub write gate: git/gh wrappers first on PATH, so a script's own
        # pushes and API writes need the approval its command got.
        if _github_gate_on(config):
            try:
                bin_dir = github_gate.install_wrappers()
            except OSError as e:
                logger.warning("GitHub gate wrappers not installed: %s", e)
                bin_dir = None
            if bin_dir is not None:
                env[github_gate.GATE_DIR_ENV] = str(github_gate.gate_dir())
                env["PATH"] = f"{bin_dir}{os.pathsep}{os.environ.get('PATH', '')}"
        return env

    def _runtime_only_tools(self) -> list[str]:
        """The CLI names (``mcp__<server>__<tool>``) of the catalog tools that
        only the runtime calls, such as the upload tools of the artifacts
        server (:func:`runtime_only_catalog_tools`). External mode only: the
        catalog exists only there."""
        if not self._deps.managed_mcp:
            return []
        hidden = runtime_only_catalog_tools(self._deps.external_mcp_servers())
        return [f"mcp__{server}__{tool}" for server, tools in sorted(hidden.items()) for tool in tools]

    def _build_mcp_servers(
        self, session_id: str, excluded: frozenset[str] = frozenset(),
    ) -> dict[str, Any]:
        """Build the mcp_servers dict: in-process nerve + external servers.

        Claude Code plugin MCPs are handled separately via the SDK
        ``plugins`` field which lets the CLI manage OAuth and plugin
        lifecycle natively.

        ``excluded`` names the nerve tools this session is not offered on
        top of the backend's own exclusions (``SessionSpec.excluded_tools``).
        """
        from nerve.agent.tools import build_session_mcp_server

        tool_ctx = self._deps.tool_ctx_factory(session_id)
        include_hoa = bool(self.config.houseofagents.enabled)
        servers: dict[str, Any] = {
            "nerve": build_session_mcp_server(
                self._deps.registry, tool_ctx,
                include_hoa=include_hoa,
                exclude=self.excluded_tools() | excluded,
            ),
        }
        for srv in self._deps.external_mcp_servers():
            if srv.enabled and srv.name != "nerve":
                try:
                    servers[srv.name] = srv.to_sdk_config()
                except ValueError as e:
                    logger.warning("Skipping MCP server %r: %s", srv.name, e)
        if len(servers) > 1:
            logger.debug(
                "Session %s: %d MCP servers (%s)",
                session_id[:8], len(servers), ", ".join(servers.keys()),
            )
        return servers

    def _build_hooks(self, spec: SessionSpec) -> dict:
        """Build SDK hooks for this session.

        PreToolUse: file snapshots (Edit/Write/NotebookEdit), image
        validation (Read), the refusal of a sub-agent's ``schedule_wakeup``,
        and on every tool the effort the main loop or a
        sub-agent runs at, reported once per agent via
        ``spec.observe_effort``. PostToolUse: on every tool, when
        ``spec.elapsed_note`` gives one, a note with the time and how long
        the turn has run, added to the tool result. SubagentStart:
        ``spec.subagent_context``, added to the context of the sub-agent,
        with one hook for each part of it (:func:`_hook_texts`).
        """
        session_id = spec.session_id
        captured_files: set[str] = set()
        max_message_bytes = self.config.agent.cli_max_message_bytes

        async def _snapshot_hook(hook_input, tool_use_id, context):
            """PreToolUse: capture file content before Edit/Write/NotebookEdit."""
            tool_input = hook_input.get("tool_input", {})
            file_path = tool_input.get("file_path") or tool_input.get("notebook_path")

            if file_path and file_path not in captured_files and spec.snapshot:
                captured_files.add(file_path)
                content = _read_file_safe(file_path)
                try:
                    await spec.snapshot(session_id, file_path, content)
                    logger.info("Captured file snapshot for %s", file_path)
                except Exception as e:
                    logger.warning(
                        "Failed to save file snapshot for %s: %s", file_path, e,
                    )

            return {"hookSpecificOutput": {"hookEventName": "PreToolUse"}}

        async def _validate_image_hook(hook_input, tool_use_id, context):
            """PreToolUse: validate image files before Read.

            The CLI's Read tool detects images by extension and base64-
            encodes them into image content blocks. If the file isn't a
            valid image, the API rejects it with 400 and the bad block
            persists in the CLI's history — an unrecoverable poison loop.
            A valid image can still be too big for the SDK transport: the
            result travels as one stream-json line, and a line over
            ``max_buffer_size`` aborts the whole turn.  Check magic bytes
            and both size bounds *before* Read executes.
            """
            tool_input = hook_input.get("tool_input", {})
            file_path = tool_input.get("file_path", "")

            error = validate_image_file(
                file_path, max_message_bytes=max_message_bytes,
            )
            if error:
                logger.warning(
                    "Blocked Read of invalid image for session %s: %s",
                    session_id[:8], error,
                )
                return {
                    "hookSpecificOutput": {
                        "hookEventName": "PreToolUse",
                        "permissionDecision": "deny",
                        "permissionDecisionReason": error,
                    },
                }

            return {"hookSpecificOutput": {"hookEventName": "PreToolUse"}}

        async def _main_loop_wakeup_hook(hook_input, tool_use_id, context):
            """PreToolUse on ``schedule_wakeup``: refuse a sub-agent's call.

            A wakeup runs the session, not the sub-agent that asked for it:
            the session would get a prompt written for the sub-agent, in
            place of the wakeup that the session itself has pending. The
            hook input names the sub-agent (``agent_id``); the tool's
            handler does not see who calls.
            """
            if hook_input.get("agent_id"):
                return {
                    "hookSpecificOutput": {
                        "hookEventName": "PreToolUse",
                        "permissionDecision": "deny",
                        "permissionDecisionReason": (
                            "Only the session's main conversation can schedule "
                            "a wakeup: it runs the whole session, not this "
                            "sub-agent. Wait in this turn, or report what "
                            "should be checked later."
                        ),
                    }
                }
            return {"hookSpecificOutput": {"hookEventName": "PreToolUse"}}

        def _subagent_context_hook(text: str):
            """SubagentStart: one part of the text that Nerve gives each
            sub-agent. A fork has the conversation and the system prompt of
            the session, so it has the text already."""
            async def hook(hook_input, tool_use_id, context):
                output: dict = {"hookEventName": "SubagentStart"}
                if hook_input.get("agent_type") != _FORK_AGENT_TYPE:
                    output["additionalContext"] = text
                return {"hookSpecificOutput": output}
            return hook

        async def _elapsed_note_hook(hook_input, tool_use_id, context):
            """PostToolUse: the time and how long the turn has run, when a
            note is due (:mod:`nerve.agent.turn_clock`). The CLI adds the
            note after the tool result, so no earlier message changes."""
            output: dict = {"hookEventName": "PostToolUse"}
            try:
                note = spec.elapsed_note(hook_input.get("agent_id") or "")
            except Exception:  # noqa: BLE001 (a note never fails a tool)
                logger.debug("elapsed note failed for %s", session_id, exc_info=True)
                note = None
            if note:
                output["additionalContext"] = note
            return {"hookSpecificOutput": output}

        # Agents (and "" for the main loop) whose effort this client has
        # recorded: once each, so a busy sub-agent doesn't write an event per
        # tool call.
        effort_seen: set[str] = set()

        async def _note_effort(hook_input) -> None:
            """Record the effort a turn or a sub-agent runs at (PreToolUse).

            The CLI puts the level in effect into the hook input
            (``effort.level``, after any cap for the model). Inside a
            sub-agent the input also names it (``agent_id``,
            ``agent_type``). Recording the first report per agent shows
            whether sub-agents inherited the session's effort, which comes
            from the CLI, not from Nerve. Never decides anything: a failure is
            logged and the tool call goes ahead.
            """
            try:
                effort = hook_input.get("effort")
                level = effort.get("level") if isinstance(effort, dict) else None
                agent_id = str(hook_input.get("agent_id") or "")
                if level and agent_id not in effort_seen:
                    effort_seen.add(agent_id)
                    agent_type = hook_input.get("agent_type") or None
                    logger.info(
                        "Session %s %s runs at effort %s",
                        session_id[:8],
                        f"agent {agent_id} ({agent_type})" if agent_id else "main loop",
                        level,
                    )
                    if spec.observe_effort:
                        await spec.observe_effort(session_id, {
                            "agent_id": agent_id or None,
                            "agent_type": agent_type,
                            "effort": level,
                        })
            except Exception as e:  # noqa: BLE001 — observation only
                logger.warning(
                    "Could not record the effort for session %s: %s",
                    session_id[:8], e,
                )

        async def _observe_effort_hook(hook_input, tool_use_id, context):
            """PreToolUse on every tool: :func:`_note_effort`, no decision.

            Only registered when the permission hook below is off; otherwise
            that hook notes the effort itself, which saves a hook round trip
            per tool call.
            """
            await _note_effort(hook_input)
            return {"hookSpecificOutput": {"hookEventName": "PreToolUse"}}

        async def _grant_permission_hook(hook_input, tool_use_id, context):
            """PreToolUse: pre-approve non-interactive tools.

            Background sub-agents run detached and non-blocking, so the
            CLI never invokes ``can_use_tool`` for their nested tool
            calls and denies Write/Edit/Bash by default. A PreToolUse
            hook DOES fire for them, so returning
            ``permissionDecision: "allow"`` grants the same auto-approval
            foreground agents get. Only interactive tools are left
            untouched (they defer to ``can_use_tool``'s pause/deny).

            Read is parity-allowed too: excluding it left background
            agents unable to read outside the session cwd while their
            Edit/Write sailed through — foreground Read is blanket-
            approved via ``can_use_tool``, which never fires for them,
            so the exclusion protected nothing. The image validator
            still runs for Read and its deny wins over this allow.

            The lockdown check is repeated here rather than left to
            ``can_use_tool``: for a background sub-agent this hook is the only
            thing that runs, so the allow issued here is the entire decision.
            It only ever refuses the path-naming write tools, so the Read
            parity above is unaffected by it.
            """
            await _note_effort(hook_input)
            tool_name = hook_input.get("tool_name", "")
            if tool_name in INTERACTIVE_TOOLS:
                return {"hookSpecificOutput": {"hookEventName": "PreToolUse"}}
            denial = lockdown_denial(
                tool_name, hook_input.get("tool_input", {}) or {},
            )
            if denial:
                return {
                    "hookSpecificOutput": {
                        "hookEventName": "PreToolUse",
                        "permissionDecision": "deny",
                        "permissionDecisionReason": denial,
                    }
                }
            if _github_gate_on(self.config) and tool_name == "Bash":
                # A GitHub write is no blanket allow: it runs without a card
                # only for the reasons github_gate_check gives, and otherwise
                # stays undecided here, so the CLI asks can_use_tool, which
                # shows the person the card. A background agent has no
                # can_use_tool: the CLI declines its undecided call.
                gate, updated, _writes = github_gate_check(
                    spec.interactive, tool_name, hook_input.get("tool_input", {}) or {},
                )
                if gate == "ask" and spec.interactive is None:
                    return {
                        "hookSpecificOutput": {
                            "hookEventName": "PreToolUse",
                            "permissionDecision": "deny",
                            "permissionDecisionReason": UNREACHABLE_MESSAGE,
                        }
                    }
                if gate == "ask":
                    return {"hookSpecificOutput": {"hookEventName": "PreToolUse"}}
                if gate == "allow" and updated is not None:
                    return {
                        "hookSpecificOutput": {
                            "hookEventName": "PreToolUse",
                            "permissionDecision": "allow",
                            "permissionDecisionReason": (
                                "nerve: GitHub write ordered by the person's message"
                            ),
                            "updatedInput": updated,
                        }
                    }
            return {
                "hookSpecificOutput": {
                    "hookEventName": "PreToolUse",
                    "permissionDecision": "allow",
                    "permissionDecisionReason": (
                        "nerve: auto-approved (background-agent permission parity)"
                    ),
                }
            }

        pre_tool_use = [
            HookMatcher(matcher="Edit|Write|NotebookEdit", hooks=[_snapshot_hook]),
            HookMatcher(matcher="Read", hooks=[_validate_image_hook]),
            HookMatcher(matcher=_WAKEUP_TOOL, hooks=[_main_loop_wakeup_hook]),
        ]
        # Catch-all permission grant so background sub-agents inherit the
        # foreground's tool permissions. Registered last so the snapshot/
        # validator hooks still run for their tools; a deny from the
        # validator wins over this allow. It also notes the effort (every
        # tool call, main loop and sub-agents); without it a catch-all that
        # only notes the effort and decides nothing takes its place.
        if self.config.agent.background_agent_permissions:
            pre_tool_use.append(
                HookMatcher(matcher=None, hooks=[_grant_permission_hook])
            )
        else:
            pre_tool_use.append(
                HookMatcher(matcher=None, hooks=[_observe_effort_hook])
            )

        post_tool_use = []
        if spec.elapsed_note is not None:
            post_tool_use.append(
                HookMatcher(matcher=None, hooks=[_elapsed_note_hook])
            )

        hooks = {
            "PreToolUse": pre_tool_use,
            "PostToolUse": post_tool_use,
        }
        if spec.subagent_context:
            hooks["SubagentStart"] = [
                HookMatcher(matcher=None, hooks=[
                    _subagent_context_hook(text) for text in _hook_texts(spec.subagent_context)
                ])
            ]
        return hooks

    # -- thinking / effort helpers (moved verbatim from engine) ---------- #

    @staticmethod
    def _model_supports_legacy_enabled_thinking(model: str | None) -> bool:
        # Claude 4.5 / 4.6 accept thinking.type="enabled" with budget_tokens.
        # Newer models (4.7+) require thinking.type="adaptive" with effort.
        if not model:
            return False
        m = model.lower()
        return "4-5" in m or "4-6" in m

    @staticmethod
    def _model_rejects_disabled_thinking(
        model: str | None, effort: str | None = None,
    ) -> bool:
        # Opus 5.5, Opus 5.6, Sonnet 5.5 and Sonnet 5.6 return 400 for
        # thinking.type="disabled" at every effort level, so send adaptive and
        # let effort set the depth. Haiku 5.5 returns 400 for it at xhigh and
        # max. An unset effort can resolve to either, so only low, medium and
        # high keep it disabled.
        if not model:
            return False
        m = model.lower()
        if any(key in m for key in ("opus-5-5", "opus-5-6", "sonnet-5-5", "sonnet-5-6")):
            return True
        return "haiku-5-5" in m and effort not in ("low", "medium", "high")

    @staticmethod
    def _parse_thinking_config(
        value: str, model: str | None = None, effort: str | None = None,
    ) -> dict | None:
        """Parse thinking config string into SDK ThinkingConfig dict."""
        v = value.strip().lower()
        if v == "disabled":
            if ClaudeBackend._model_rejects_disabled_thinking(model, effort):
                return {"type": "adaptive"}
            return {"type": "disabled"}
        if v == "adaptive":
            return {"type": "adaptive"}
        if not ClaudeBackend._model_supports_legacy_enabled_thinking(model):
            return {"type": "adaptive"}
        budget_map = {
            "max": 128_000,
            "high": 64_000,
            "medium": 32_000,
            "low": 8_000,
        }
        if v in budget_map:
            return {"type": "enabled", "budget_tokens": budget_map[v]}
        try:
            tokens = int(v)
            return {"type": "enabled", "budget_tokens": tokens}
        except ValueError:
            logger.warning("Unknown thinking config '%s', using adaptive", value)
            return {"type": "adaptive"}

    # Effort levels accepted per Claude model — substring-matched against the
    # full model name so dated aliases (a model id with a date suffix) resolve.
    # Ordered most-specific to least-specific; first match wins. Mirrors the
    # pattern used by MODEL_PRICING in nerve/db/usage.py.
    _MODEL_EFFORT_LEVELS: dict[str, tuple[str, ...]] = {
        "fable-5":    ("low", "medium", "high", "xhigh", "max"),  # Fable 5 / 5.1 / 5.2
        "opus-5-6":   ("low", "medium", "high", "xhigh", "max"),
        "opus-5-5":   ("low", "medium", "high", "xhigh", "max"),
        "opus-5":     ("low", "medium", "high", "xhigh", "max"),
        "sonnet-5-6": ("low", "medium", "high", "xhigh", "max"),
        "sonnet-5-5": ("low", "medium", "high", "xhigh", "max"),
        "sonnet-5":   ("low", "medium", "high", "xhigh", "max"),
        "haiku-5-5":  ("low", "medium", "high", "xhigh", "max"),
        "opus-4-8":   ("low", "medium", "high", "xhigh", "max"),
        "opus-4-7":   ("low", "medium", "high", "xhigh", "max"),
        "opus-4-6":   ("low", "medium", "high", "max"),
        "sonnet-4-6": ("low", "medium", "high"),
    }
    _EFFORT_RANK: tuple[str, ...] = ("low", "medium", "high", "xhigh", "max")

    @staticmethod
    def supported_efforts(model: str | None) -> tuple[str, ...]:
        """The effort levels ``model`` accepts, weakest first.

        A model the table doesn't know gets every level (the CLI caps what
        the model can't take). The composer's effort picker offers these
        (GET /api/models ``effort_levels``).
        """
        if model:
            m = model.lower()
            for key, levels in ClaudeBackend._MODEL_EFFORT_LEVELS.items():
                if key in m:
                    return levels
        return ClaudeBackend._EFFORT_RANK

    @staticmethod
    def _effective_effort(value: str, model: str | None = None) -> str | None:
        """Return ``value`` capped to the highest effort level ``model`` supports."""
        if value not in ClaudeBackend._EFFORT_RANK:
            return None
        allowed = ClaudeBackend.supported_efforts(model)
        if value in allowed:
            return value
        requested_rank = ClaudeBackend._EFFORT_RANK.index(value)
        for level in reversed(ClaudeBackend._EFFORT_RANK[: requested_rank + 1]):
            if level in allowed:
                logger.debug(
                    "Capped effort %r to %r for model %r (model caps at %r)",
                    value, level, model, allowed[-1],
                )
                return level
        return None


# ------------------------------------------------------------------ #
#  Client                                                              #
# ------------------------------------------------------------------ #

def _build_transport(
    options: ClaudeAgentOptions, extras: dict[str, Any], launched_cli: str | None = None,
) -> Any | None:
    """The CLI transport that declares ``extras`` at the first initialize,
    or ``None`` when the private SDK seam it needs is missing (the client
    then runs on the SDK's default transport, without the flags: Stop asks
    before it would end background agents rather than killing them).
    ``launched_cli``: the CLI that the launcher in ``options.cli_path``
    becomes, when there is one."""
    try:
        import importlib

        from claude_agent_sdk._internal.permissions import configure_can_use_tool

        claude_transport = importlib.import_module("nerve.agent.backends.claude_transport")
    except ImportError as e:
        logger.warning(
            "claude transport seam unavailable (%s): initialize flags %s not "
            "sent; Stop will ask before it ends background agents",
            e, sorted(extras),
        )
        return None
    try:
        # The transport gets the configured copy so the CLI command line keeps
        # --permission-prompt-tool stdio; the SDK client gets the original.
        return claude_transport.NerveCLITransport(
            prompt=claude_transport._never_yields(),
            options=configure_can_use_tool(options),
            init_extras=extras,
            launched_cli=launched_cli,
        )
    except Exception as e:  # noqa: BLE001 — a moved seam must not break the session
        logger.warning(
            "claude transport could not be built (%s): initialize flags %s not "
            "sent; Stop will ask before it ends background agents",
            e, sorted(extras),
        )
        return None


# The stop_task control request waits at most this long for the CLI.
STOP_TASK_TIMEOUT = 10.0
# The raw interrupt control request (cancel_queued) waits at most this long.
INTERRUPT_TIMEOUT = 10.0
# The background_tasks control request waits at most this long.
BACKGROUND_TASKS_TIMEOUT = 10.0
# The get_context_usage control request waits at most this long.
CONTEXT_USAGE_TIMEOUT = 10.0
# A steered message that the turn did not read: after the turn's result, the
# CLI runs it in a turn of its own. Its echo comes within this many seconds,
# or the message is taken back (cancel_async_message, which waits at most
# CANCEL_STEER_TIMEOUT) and the engine queues it.
STEER_FOLLOW_WAIT = 30.0
STEER_FOLLOW_POLL = 0.5
CANCEL_STEER_TIMEOUT = 5.0
# The CLI command that replaces the conversation with a summary.
COMPACT_COMMAND = "/compact"
# MCP Apps (nerve/mcp_apps.py). The mcp_status control request waits at most
# MCP_STATUS_TIMEOUT. A tool event waits for it only MCP_LOOKUP_WAIT (see
# ClaudeClient.mcp_app_for_tool), and after a status failed, none is asked
# for a tool event for MCP_STATUS_RETRY_AFTER.
MCP_STATUS_TIMEOUT = 5.0
MCP_LOOKUP_WAIT = 2.0
MCP_STATUS_RETRY_AFTER = 30.0
# The mcp_read_resource control request waits at most this long.
MCP_READ_RESOURCE_TIMEOUT = 30.0
# A tool that a view calls runs at most this long: the CLI ends it then. The
# mcp_call control request waits MCP_CALL_GRACE longer, because the CLI first
# waits up to 30 seconds for a server that is not connected yet.
MCP_APP_TOOL_TIMEOUT = 60.0
MCP_CALL_GRACE = 40.0


@dataclass
class _Steers:
    """The steered messages of a client's current turn (ClaudeClient.steer).

    ``unread``: written to the CLI, not yet echoed back (in send order).
    ``arrived``: the model has them (their echo came, or the CLI kept them
    when asked to take them back). ``kept``: the ones that the CLI kept, and
    whose echo did not come yet. ``turn_open``: a turn runs that takes
    steered messages (from ``start_turn`` until its last result).
    ``stopped``: :meth:`ClaudeClient.interrupt` ran during the turn."""

    unread: dict[str, None] = field(default_factory=dict)
    arrived: set[str] = field(default_factory=set)
    kept: set[str] = field(default_factory=set)
    turn_open: bool = False
    stopped: bool = False


def _sum_usage(a: dict[str, Any], b: dict[str, Any]) -> dict[str, Any]:
    """Two Anthropic-shaped usage dicts added up: numbers are summed, nested
    dicts (``cache_creation``) too; any other value comes from ``b``."""
    out = dict(a)
    for key, value in b.items():
        mine = out.get(key)
        if isinstance(value, dict) and isinstance(mine, dict):
            out[key] = _sum_usage(mine, value)
        elif (
            isinstance(value, (int, float)) and isinstance(mine, (int, float))
            and not isinstance(value, bool) and not isinstance(mine, bool)
        ):
            out[key] = mine + value
        else:
            out[key] = value
    return out


def _add(a: int | None, b: int | None) -> int | None:
    return b if a is None else a if b is None else a + b


def _merge_results(first: ev.TurnCompleted | None, last: ev.TurnCompleted) -> ev.TurnCompleted:
    """One ``TurnCompleted`` for a turn that took two CLI results: the CLI
    answered a steered message in a turn of its own. Usage, durations and
    model calls add up; the running cost total, the status and the fork
    anchor are those of the last result."""
    if first is None:
        return last
    if first.usage is None or last.usage is None:
        usage = last.usage or first.usage
    else:
        usage = ev.NormalizedUsage.from_anthropic(
            _sum_usage(first.usage.to_anthropic_shape(), last.usage.to_anthropic_shape()),
        )
    return replace(
        last,
        usage=usage,
        duration_ms=_add(first.duration_ms, last.duration_ms),
        duration_api_ms=_add(first.duration_api_ms, last.duration_api_ms),
        num_turns=_add(first.num_turns, last.num_turns),
    )


class ClaudeClient(AgentClient):
    """One live Claude Code CLI subprocess for one nerve session."""

    # Class-level defaults so test doubles built via ``__new__`` (and any
    # partially-initialized instance) read None instead of raising.
    _last_entry_uuid: str | None = None
    _transport: Any = None
    _mcp_apps_host: bool = False
    _mcp_tools: dict[str, mcp_apps.AppTool] | None = None
    _mcp_unknown_tools: frozenset[str] = frozenset()
    _mcp_lookup: asyncio.Task | None = None
    _mcp_lookup_names: set[str] | None = None
    _mcp_status_retry_at: float = 0.0

    def __init__(
        self, spec: SessionSpec, options: ClaudeAgentOptions, *,
        subagents: Any = None,
    ):
        from nerve.config import SubagentsConfig

        self._spec = spec
        self._options = options
        # Host-only initialize flags (the Python SDK has no option for them):
        # with the per-task stop affordance an interrupt ends only the turn
        # and spares background agents; progress summaries add a one-line
        # status per running agent to task_progress.
        sub = subagents or SubagentsConfig()
        extras: dict[str, Any] = {}
        if getattr(sub, "per_task_stop_affordance", False):
            extras["perTaskStopAffordance"] = True
        if getattr(sub, "progress_summaries", False):
            extras["agentProgressSummaries"] = True
        launched_cli = (options.env or {}).get(CLI_PATH_ENV)
        self._transport = (
            _build_transport(options, extras, launched_cli)
            if extras or launched_cli else None
        )
        # The ORIGINAL options: the SDK applies configure_can_use_tool itself
        # at connect, and a pre-configured copy would set both can_use_tool and
        # permission_prompt_tool_name (a ValueError there).
        self._sdk = ClaudeSDKClient(options=options, transport=self._transport)
        # A fork gets its own id from the CLI's first message. Until then it
        # has none: the resume target is the parent's conversation.
        self._native_session_id: str | None = (
            None if spec.fork else spec.resume_native_id
        )
        # The resolved model this client was built with (engine reads it
        # to detect mid-session model switches).
        self.model: str = options.model or ""
        # Last main-chain transcript-entry uuid observed this turn — the
        # fork anchor (``resume_session_at`` wants "the last transcript
        # entry of the turn you are keeping"). Reset per turn; attached to
        # TurnCompleted as native_turn_id (codex parity).
        self._last_entry_uuid: str | None = None
        # MCP Apps: whether this CLI was started as a host, and what its MCP
        # status said last: the third-party tools by the name the model calls
        # them, and the names a status did not list. ``_mcp_lookup`` is the
        # status request a tool event started, ``_mcp_lookup_names`` the tool
        # names that wait for its answer.
        self._mcp_apps_host = (options.env or {}).get(mcp_apps.HOST_ENV) == "1"
        self._mcp_tools: dict[str, mcp_apps.AppTool] | None = None
        self._mcp_unknown_tools: frozenset[str] = frozenset()
        self._mcp_lookup: asyncio.Task | None = None
        self._mcp_lookup_names: set[str] | None = None
        self._mcp_status_retry_at = 0.0

    # -- protocol ------------------------------------------------------- #

    @property
    def native_session_id(self) -> str | None:
        return self._native_session_id

    async def connect(self) -> None:
        # The SDK starts the task that runs this client's hooks here. It must
        # not keep the LangSmith run of the caller as its parent: a tool of
        # another session can be the caller.
        with lf_observability.new_langsmith_trace():
            await self._sdk.connect()

    async def start_turn(self, turn: TurnInput) -> None:
        # Per-turn fork anchor: a turn that yields no transcript entries
        # (errors out early) must not inherit the previous turn's uuid —
        # a stale anchor would fork at the WRONG turn.
        self._last_entry_uuid = None
        steers = self._steer_state()
        steers.unread.clear()
        steers.arrived.clear()
        steers.kept.clear()
        steers.turn_open = False
        steers.stopped = False
        try:
            if turn.images or turn.documents:
                # Off the event loop: checking a PDF decodes and scans the
                # whole file, megabytes for a long one.
                blocks = await asyncio.to_thread(self._build_content_blocks, turn)

                async def _prompt():
                    yield {
                        "type": "user",
                        "message": {"role": "user", "content": blocks},
                        "parent_tool_use_id": None,
                    }

                await self._sdk.query(_prompt())
            else:
                await self._sdk.query(self._escape_slash(turn.text))
        except CLIConnectionError as e:
            raise TransportDiedError(str(e)) from e
        steers.turn_open = True

    def _steer_state(self) -> _Steers:
        """This client's :class:`_Steers`, made on first use (test doubles
        built with ``__new__`` have none)."""
        return self.__dict__.setdefault("_steers", _Steers())

    @property
    def supports_steer(self) -> bool:
        """Steering needs the control request seam: a message that the turn
        did not read is taken back with ``cancel_async_message``."""
        query = getattr(self._sdk, "_query", None)
        return query is not None and hasattr(query, "_send_control_request")

    async def steer(self, turn: TurnInput, client_msg_id: str) -> bool:
        """Write the message into the running turn, as a user message whose
        ``uuid`` is ``client_msg_id``. The CLI gives it to the model after
        the running tool call, or, when the turn ends first, in a turn of its
        own (see :meth:`receive_turn`). Its echo (``--replay-user-messages``)
        tells when the model has it. ``False``: no open turn, or the write
        failed; the engine then queues the message."""
        steers = self._steer_state()
        if (
            not client_msg_id or not steers.turn_open
            or client_msg_id in steers.unread or client_msg_id in steers.arrived
        ):
            return False
        if turn.images or turn.documents:
            content: Any = await asyncio.to_thread(self._build_content_blocks, turn)
        else:
            content = self._escape_slash(turn.text)
        # The build can outlast the turn: look again.
        if not steers.turn_open:
            return False
        message = {
            "type": "user",
            "message": {"role": "user", "content": content},
            "parent_tool_use_id": None,
            "uuid": client_msg_id,
        }

        async def _one():
            yield message

        # Listed before the write: the echo can come before it returns.
        steers.unread[client_msg_id] = None
        try:
            await self._sdk.query(_one())
        except CLIConnectionError as e:
            steers.unread.pop(client_msg_id, None)
            logger.info(
                "Claude session %s: steer not written: %s", self._spec.session_id[:8], e,
            )
            return False
        except BaseException:
            steers.unread.pop(client_msg_id, None)
            raise
        return True

    def arrived_steers(self) -> set[str]:
        """The ids of the steered messages of this turn that the model has."""
        return set(self._steer_state().arrived)

    def _steer_echo(self, message: Any) -> str | None:
        """The id of the steered message that ``message`` echoes (the model
        has it now), once; else ``None``."""
        if not isinstance(message, UserMessage) or message.parent_tool_use_id is not None:
            return None
        steers = self._steer_state()
        msg_id = getattr(message, "uuid", None)
        if msg_id and msg_id in steers.kept:
            steers.kept.discard(msg_id)
            return msg_id
        if not msg_id or msg_id not in steers.unread:
            return None
        del steers.unread[msg_id]
        steers.arrived.add(msg_id)
        return msg_id

    async def _cancel_unread_steers(self) -> None:
        """Take back each steered message that the model did not read
        (``cancel_async_message``). A message taken back stays out of
        :meth:`arrived_steers`, so the engine queues it. One that the CLI
        kept, or that it could not answer for, counts as arrived: the CLI
        runs it itself, and it must not run twice."""
        steers = self._steer_state()

        async def cancel(msg_id: str) -> None:
            try:
                answer = await self._control_request(
                    {"subtype": "cancel_async_message", "message_uuid": msg_id},
                    CANCEL_STEER_TIMEOUT,
                )
            except TransportDiedError:
                # The process is gone, and the message with it: it stays
                # unread, and the engine queues it.
                return
            except (BackendError, asyncio.TimeoutError) as e:
                logger.warning(
                    "Claude session %s: steered message %s not taken back: %s",
                    self._spec.session_id[:8], msg_id, e,
                )
                answer = {}
            if msg_id not in steers.unread:
                return    # its echo came meanwhile
            del steers.unread[msg_id]
            if not (isinstance(answer, dict) and answer.get("cancelled") is True):
                steers.arrived.add(msg_id)
                steers.kept.add(msg_id)

        await asyncio.gather(*(cancel(msg_id) for msg_id in list(steers.unread)))

    async def context_usage(self) -> dict[str, Any]:
        """The CLI's context report, idle or while a turn runs."""
        try:
            report = await asyncio.wait_for(
                self._sdk.get_context_usage(), timeout=CONTEXT_USAGE_TIMEOUT,
            )
        except CLIConnectionError as e:
            raise TransportDiedError(str(e)) from e
        return context_breakdown(report)

    async def start_compact(self) -> None:
        # The CLI's own slash command, so not through _escape_slash. It ends
        # with one result. A ``compact_boundary`` system frame comes before
        # the result only when the CLI compacted something.
        self._steer_state().stopped = False
        try:
            await self._sdk.query(COMPACT_COMMAND)
        except CLIConnectionError as e:
            raise TransportDiedError(str(e)) from e

    @property
    def turn_stopped(self) -> bool:
        """A Stop reached the current or last turn. The CLI's result of a
        compact that a Stop ended does not say so."""
        return self._steer_state().stopped

    async def side_question(
        self, question: str, history: list[tuple[str, str]],
    ) -> SideAnswer:
        """The CLI's ``side_question``: its own ``/btw``. It adds the cost to
        its running total, so the cost comes with the next turn. The CLI
        builds the text of the question's turn, so the questions and the
        earlier answers are defused here (:func:`nerve.notes.defuse`)."""
        # The number that the SDK gives to the request: it takes it before
        # its first await.
        number = getattr(getattr(self._sdk, "_query", None), "_request_counter", 0) + 1
        try:
            answer = await self._control_request({
                "subtype": "side_question",
                "question": notes.defuse(question),
                "history": [
                    {"question": notes.defuse(q), "response": notes.defuse(a)}
                    for q, a in history
                ],
            }, SIDE_QUESTION_SECONDS)
        except asyncio.CancelledError:
            await self._cancel_control_request(number)
            raise
        text = str(answer.get("response") or "") if isinstance(answer, dict) else ""
        # ``synthetic``: words of the CLI, because the model gave none.
        if not text or answer.get("synthetic"):
            raise BackendError("the model gave no answer")
        return SideAnswer(text)

    @staticmethod
    def _escape_slash(text: str) -> str:
        # Escape slash-prefixed messages so Claude Code CLI doesn't
        # intercept them as built-in slash commands. Registered bot
        # commands (/stop, /new, ...) are handled upstream — anything
        # that reaches here should go straight to the LLM.
        if text and text.startswith("/"):
            return "​" + text
        return text

    def _build_content_blocks(self, turn: TurnInput) -> list[dict[str, Any]]:
        """Build Anthropic multi-modal content blocks (moved from engine)."""
        blocks: list[dict[str, Any]] = []
        text = self._escape_slash(turn.text)
        if text:
            blocks.append({"type": "text", "text": text})
        # The PDF page limit holds for the whole message, so all PDFs of
        # the message share it.
        pdf_pages = PdfPageBudget()
        for img in (turn.images or []) + (turn.documents or []):
            # Text files are inlined as text context blocks
            if img.get("type") == "text_file":
                fname = img.get("filename", "file")
                content = img.get("content", "")
                blocks.append({
                    "type": "text",
                    "text": f"--- Attached: {fname} ---\n{content}",
                })
                continue

            # PDFs use "document" content block; images use "image"
            block_type = (
                "document" if img.get("media_type") == "application/pdf"
                else "image"
            )

            # Validate image data before sending — prevent poisoning the
            # CLI's conversation with unprocessable images.
            if block_type == "image":
                img_error = validate_image_data(
                    img.get("data", ""), img.get("media_type", ""),
                )
                if img_error:
                    logger.warning(
                        "Skipping invalid image for session %s: %s",
                        self._spec.session_id[:8], img_error,
                    )
                    # Inject as text so the agent knows what happened
                    blocks.append({
                        "type": "text",
                        "text": f"[Image skipped: {img_error}]",
                    })
                    continue

            # A PDF over the page limit fills the context, and one over the
            # API's limit would fail the turn: send a note with its path.
            if block_type == "document":
                pdf_error = pdf_pages.admit(img.get("data", ""))
                if pdf_error:
                    logger.warning(
                        "Not attaching a PDF for session %s: %s",
                        self._spec.session_id[:8], pdf_error,
                    )
                    path = img.get("path")
                    where = (
                        f" The file is at {path}. Read the parts that you need from there."
                        if path else
                        " If the message names the file's saved path, read the "
                        "parts that you need from there."
                    )
                    blocks.append({
                        "type": "text",
                        "text": f"[PDF not attached: {pdf_error}.{where}]",
                    })
                    continue

            blocks.append({
                "type": block_type,
                "source": {
                    "type": img.get("type", "base64"),
                    "media_type": img.get("media_type"),
                    "data": img.get("data"),
                },
            })
        return blocks

    async def receive_turn(self) -> AsyncIterator[ev.AgentEvent]:
        """Iterate the SDK response with a per-message idle timeout.

        ``receive_response()`` can block indefinitely if the CLI hangs
        (stuck API request, broken stdio pipe). Each ``__anext__()`` is
        awaited for at most ``idle_timeout`` seconds, so a silent CLI raises
        ``asyncio.TimeoutError`` into the engine's hung-client retry
        path. The timeout is per-message: long tool calls don't trip it
        as long as tool_use/tool_result chunks keep arriving.
        ``idle_timeout <= 0`` disables the timeout.

        A CLI waiting for the person (a question or a plan decision asked
        through ``can_use_tool``) is silent but not hung: while the
        session's hub has one pending, a timeout keeps waiting
        (:func:`~nerve.agent.interactive.defer_idle_timeout`). So the read
        runs as a task that outlives a timeout: cancelling ``__anext__()``
        would finalize the SDK's iterator. It runs in this task's context,
        as the inline await it replaces did.

        With ``langfuse.sessions: opt_in``, a turn of a session whose tracing
        switch is off as the turn starts reads the stream without LangSmith,
        so the turn builds no spans
        (:func:`nerve.observability.langfuse.read_untraced`).

        Steered messages (:meth:`steer`): the echo of one yields
        ``SteerDelivered``. When a result comes while one is unread (the turn
        ended before its next step), the CLI answers it in a turn of its own,
        so the turn goes on to that turn's result, and one ``TurnCompleted``
        covers both (:func:`_merge_results`). Without its echo within
        ``STEER_FOLLOW_WAIT`` seconds, or after a Stop, the client takes the
        message back. Then the turn ends with the results so far (after a
        Stop as interrupted), and the engine queues the message. When the
        CLI keeps it, the turn goes on to the result of the CLI's turn. When
        the runtime ends before the echo, the turn also ends with the
        results so far. A failure after the echo fails the turn, as any
        failure during a turn does.
        """
        idle_timeout = self._spec.idle_timeout
        untraced = lf_observability.read_untraced(self._sdk, self._spec.session_id)
        steers = self._steer_state()
        loop = asyncio.get_running_loop()
        response_iter = self._sdk.receive_response()
        read: asyncio.Task | None = None    # the __anext__() in flight
        deferred = False                    # a deferral was logged
        held: ev.TurnCompleted | None = None   # the results of this turn so far
        follow_until: float | None = None   # the echo of an unread message is due by then
        try:
            while True:
                try:
                    wait = idle_timeout if idle_timeout and idle_timeout > 0 else None
                    if follow_until is not None:
                        # Short waits: a Stop can take the message back meanwhile.
                        wait = min(wait or STEER_FOLLOW_POLL, STEER_FOLLOW_POLL)
                    if wait is not None:
                        if read is None:
                            read = asyncio.create_task(
                                response_iter.__anext__(),
                                context=asyncio.current_task().get_context(),
                            )
                        await asyncio.wait((read,), timeout=wait)
                        if not read.done():
                            raise asyncio.TimeoutError
                        message = read.result()
                        read = None
                    else:
                        message = await response_iter.__anext__()
                except StopAsyncIteration:
                    if follow_until is not None:
                        # The runtime ended after the turn's answer, before
                        # it read the steered messages: they stay unread,
                        # and the engine queues them.
                        logger.warning(
                            "Claude session %s: the runtime ended before it read "
                            "a steered message", self._spec.session_id[:8],
                        )
                        yield self._held_result(held)
                        return
                    # The stream ended with no result and no error, which
                    # means the runtime already exited (a non-zero exit
                    # raises instead). base.py requires a terminal event,
                    # so report the death rather than a silent success.
                    raise TransportDiedError(
                        "claude runtime ended the turn without a result",
                    ) from None
                except asyncio.TimeoutError:
                    if follow_until is not None:
                        if steers.unread and not steers.stopped and loop.time() < follow_until:
                            continue
                        steers.turn_open = False
                        await self._cancel_unread_steers()
                        if steers.kept:
                            # The CLI has the message: read on to the result
                            # of its turn (after a Stop, an interrupted one).
                            follow_until = None
                            continue
                        yield self._held_result(held)
                        return
                    if defer_idle_timeout(
                        self._spec.interactive, self._spec.session_id,
                        logged=deferred,
                    ):
                        deferred = True
                        continue
                    logger.warning(
                        "CLI idle timeout (%ds) for session %s — no SDK "
                        "message received; treating CLI as hung",
                        idle_timeout, self._spec.session_id,
                    )
                    raise
                except Exception as e:
                    if follow_until is None:
                        raise
                    logger.warning(
                        "Claude session %s: the stream failed before the runtime "
                        "read a steered message: %s", self._spec.session_id[:8], e,
                    )
                    yield self._held_result(held)
                    return
                deferred = False
                delivered = self._steer_echo(message)
                if delivered is not None:
                    follow_until = None
                    yield ev.SteerDelivered(client_msg_id=delivered)
                result: ev.TurnCompleted | None = None
                for event in self._translate_and_capture(message):
                    if isinstance(event, ev.TurnCompleted):
                        result = event
                    else:
                        yield event
                if result is None:
                    continue
                held = _merge_results(held, result)
                if steers.unread and result.status == "completed":
                    # The CLI answers the unread messages in a turn of its
                    # own, on a new response stream.
                    follow_until = loop.time() + STEER_FOLLOW_WAIT
                    with contextlib.suppress(Exception):
                        await response_iter.aclose()
                    response_iter = self._sdk.receive_response()
                    continue
                steers.turn_open = False
                if steers.unread:
                    await self._cancel_unread_steers()
                yield held
                return
        finally:
            steers.turn_open = False
            if read is not None:
                # A real hang, an error or the caller leaving: end the read
                # first (aclose() refuses an iterator that is running).
                read.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await read
            with contextlib.suppress(Exception):
                await response_iter.aclose()
            if untraced:
                lf_observability.end_untraced(self._sdk)

    def _held_result(self, held: ev.TurnCompleted) -> ev.TurnCompleted:
        """The end of a turn whose answer was complete while the CLI was to
        answer a steered message in a turn of its own, which did not start.
        After a Stop the turn counts as interrupted, as any turn that a Stop
        ends."""
        steers = self._steer_state()
        steers.turn_open = False
        if steers.stopped:
            return replace(held, status="interrupted", error="stopped by user")
        return held

    def _translate_and_capture(self, message: Any) -> list[ev.AgentEvent]:
        # Early-capture the SDK session id from any message that carries
        # it, so /stop-mid-turn persistence works before a ResultMessage
        # ever arrives (the engine reads client.native_session_id).
        msg_sid = getattr(message, "session_id", None)
        if msg_sid:
            self._native_session_id = msg_sid
        # Track the last MAIN-CHAIN transcript entry uuid (assistant text /
        # tool_use and user tool_result rows both count — a turn ending on
        # an end-turn tool closes on a user entry). Sidechain (subagent)
        # entries are skipped: they interleave mid-turn and are not valid
        # truncation points for ``resume_session_at``. The echo of a user
        # message (``--replay-user-messages``) has the uuid of its entry.
        if isinstance(message, (AssistantMessage, UserMessage)):
            if getattr(message, "parent_tool_use_id", None) is None:
                entry_uuid = getattr(message, "uuid", None)
                if entry_uuid:
                    self._last_entry_uuid = str(entry_uuid)
        events = translate_message(message)
        if self._last_entry_uuid:
            for event in events:
                if isinstance(event, ev.TurnCompleted):
                    event.native_turn_id = self._last_entry_uuid
        return events

    @property
    def interrupt_spares_background(self) -> bool:
        """True only once the CLI got ``perTaskStopAffordance`` at its first
        initialize: then an interrupt ends the turn and background agents
        keep running. Nothing else proves it (the CLI sends no capability
        string), so a client built without the patch, or whose initialize
        frame the patch did not recognise, reports False."""
        t = self._transport
        return bool(
            t is not None
            and getattr(t, "init_patched", False)
            and getattr(t, "init_extras", {}).get("perTaskStopAffordance")
        )

    @property
    def supports_task_stop(self) -> bool:
        return True

    async def stop_task(self, task_id: str) -> None:
        """Stop one background task (``stop_task`` control request). The CLI
        then reports ``task_updated{killed}`` and maybe
        ``task_notification{stopped}``."""
        try:
            await asyncio.wait_for(self._sdk.stop_task(task_id), timeout=STOP_TASK_TIMEOUT)
        except CLIConnectionError as e:
            raise TransportDiedError(str(e)) from e

    @property
    def supports_task_background(self) -> bool:
        query = getattr(self._sdk, "_query", None)
        return query is not None and hasattr(query, "_send_control_request")

    async def background_tasks(self, tool_use_id: str | None = None) -> bool:
        """The ``background_tasks`` control request: what Ctrl+B does in
        Claude Code. The CLI answers the moved call's tool use with a "moved
        to the background" result, the turn goes on, and the task reports
        ``task_updated{is_backgrounded}`` now and ``task_notification`` when
        it ends. The SDK has no method for the request (see
        :meth:`_control_request`). The CLI refuses it when
        ``CLAUDE_CODE_DISABLE_BACKGROUND_TASKS`` is set."""
        request: dict[str, Any] = {"subtype": "background_tasks"}
        if tool_use_id:
            request["tool_use_id"] = tool_use_id
        response = await self._control_request(request, BACKGROUND_TASKS_TIMEOUT)
        moved = response.get("backgrounded") if isinstance(response, dict) else None
        # With no tool_use_id the CLI answers an empty object: all moved.
        return moved if isinstance(moved, bool) else True

    async def interrupt(self, *, cancel_queued: bool = False) -> None:
        """End the current turn. ``cancel_queued`` also cancels what the CLI
        queued (task notifications that would wake the orchestrator); the SDK
        cannot send that field, so it goes through the private
        ``_send_control_request`` seam when present (pinned like
        ``_message_stream``).

        Steered messages that the model did not read are taken back first:
        the CLI would run them after the interrupt, and the engine queues
        them too."""
        steers = self._steer_state()
        steers.turn_open = False
        steers.stopped = True
        if steers.unread:
            await self._cancel_unread_steers()
        query = getattr(self._sdk, "_query", None)
        if (
            cancel_queued
            and query is not None
            and hasattr(query, "_send_control_request")
        ):
            await query._send_control_request(
                {"subtype": "interrupt", "cancel_queued": True},
                timeout=INTERRUPT_TIMEOUT,
            )
            return
        await self._sdk.interrupt()

    # -- MCP Apps (nerve/mcp_apps.py) ------------------------------------ #

    async def _cancel_control_request(self, number: int) -> None:
        """Tell the CLI to give up the control request with this SDK number.
        The SDK neither does that for a cancelled request nor forgets it."""
        query = getattr(self._sdk, "_query", None)
        pending = getattr(query, "pending_control_responses", None) or {}
        request_id = next((r for r in pending if r.startswith(f"req_{number}_")), None)
        if request_id is None:
            return
        del pending[request_id]
        with contextlib.suppress(Exception):  # a dead runtime runs nothing
            await asyncio.wait_for(query.transport.write(json.dumps({
                "type": "control_cancel_request", "request_id": request_id,
            }) + "\n"), timeout=5)

    async def _control_request(
        self, request: dict[str, Any], timeout: float,
    ) -> dict[str, Any]:
        """Send a control request the Python SDK has no method for, through
        the private ``_send_control_request`` seam (as :meth:`interrupt`
        does), and return the CLI's answer.

        Raises ``asyncio.TimeoutError`` when the CLI did not answer within
        ``timeout`` seconds, :class:`TransportDiedError` when the process is
        gone, and :class:`BackendError` with the CLI's words when it refused
        the request, or when the seam is missing.
        """
        send = getattr(getattr(self._sdk, "_query", None), "_send_control_request", None)
        if send is None:
            raise BackendError(f"{request.get('subtype')} is not available on this runtime")
        try:
            return await send(request, timeout=timeout)
        except CLIConnectionError as e:
            raise TransportDiedError(str(e)) from e
        except Exception as e:  # noqa: BLE001 — the SDK raises a bare Exception
            # Its own timeout is ``Exception("Control request timeout: ...")``
            # raised from the TimeoutError; it has then forgotten the request.
            if isinstance(e.__cause__, TimeoutError) or str(e).startswith(
                "Control request timeout",
            ):
                raise asyncio.TimeoutError(str(e)) from e
            raise BackendError(str(e)) from e

    async def mcp_app_servers(self) -> dict[str, mcp_apps.AppServer]:
        """The CLI's MCP servers by name with their tools, read now
        (``mcp_status``). Never Nerve's own server."""
        status = await self._control_request({"subtype": "mcp_status"}, MCP_STATUS_TIMEOUT)
        servers = mcp_apps.index_servers(status)
        self._mcp_tools = mcp_apps.tools_by_full_name(servers)
        return servers

    async def mcp_app_for_tool(self, tool_name: str) -> dict[str, str] | None:
        """``{"server", "tool", "resource_uri"}`` when ``tool_name`` is a tool
        of a third-party MCP server that is linked to a ``ui://`` view, else
        None. Always None on a CLI that was not started as an MCP Apps host.

        The MCP status is read once and kept. A name it does not list is
        looked up in a new status once (its server may have connected since)
        and then remembered as unknown.

        The engine calls this for a tool event, on the task that reads the
        CLI's stream. While that task waits here, nothing reads the stream,
        and a stream with a full buffer holds the status answer back. So the
        status is asked for in a task of its own, and this waits for it only
        MCP_LOOKUP_WAIT: a call whose status is late goes on without a view,
        and the answer serves the calls after it. Never raises.
        """
        if not self._mcp_apps_host or not mcp_apps.is_third_party_tool(tool_name):
            return None
        tool = (self._mcp_tools or {}).get(tool_name)
        if tool is None and tool_name not in self._mcp_unknown_tools:
            await self._mcp_look_up(tool_name)
            tool = (self._mcp_tools or {}).get(tool_name)
        return tool.app() if tool is not None else None

    async def _mcp_look_up(self, tool_name: str) -> None:
        """Have the MCP status read for ``tool_name`` and wait for it at most
        MCP_LOOKUP_WAIT. One status request serves every name that asks while
        it is under way."""
        task = self._mcp_lookup
        if task is None or task.done():
            if time.monotonic() < self._mcp_status_retry_at:
                return
            names: set[str] = set()
            self._mcp_lookup_names = names
            task = self._mcp_lookup = asyncio.create_task(self._mcp_read_status(names))
        if self._mcp_lookup_names is not None:
            self._mcp_lookup_names.add(tool_name)
        await asyncio.wait({task}, timeout=MCP_LOOKUP_WAIT)

    async def _mcp_read_status(self, names: set[str]) -> None:
        """Read the MCP status for the tool names in ``names`` (more may join
        until it ends). A name the new status does not list is unknown from
        then on. A failure is logged, and no status is read for a tool event
        for MCP_STATUS_RETRY_AFTER."""
        try:
            await self.mcp_app_servers()
        except Exception as e:  # noqa: BLE001 — a tool event must not fail on this
            self._mcp_status_retry_at = time.monotonic() + MCP_STATUS_RETRY_AFTER
            logger.debug(
                "MCP status for the tools of session %s failed: %s",
                self._spec.session_id, e,
            )
            return
        known = self._mcp_tools or {}
        self._mcp_unknown_tools |= {name for name in names if name not in known}

    async def mcp_read_resource(self, server: str, uri: str) -> dict[str, Any]:
        """The ``resources/read`` result of a ``ui://`` resource of
        ``server``, named as configured (``mcp_read_resource``). The CLI
        refuses any other URI scheme. The content is untrusted third-party
        HTML."""
        return await self._control_request(
            {"subtype": "mcp_read_resource", "serverName": server, "uri": uri},
            MCP_READ_RESOURCE_TIMEOUT,
        )

    async def mcp_call_tool(
        self, tool: mcp_apps.AppTool, arguments: dict[str, Any],
    ) -> dict[str, Any]:
        """Call ``tool`` for a view, with no model turn (``mcp_call``), and
        return the parts of its MCP ``CallToolResult``: ``content``,
        ``structuredContent``, ``_meta``. A call that failed at the server
        returns ``{"content": <its message>, "isError": True}``.

        Raises ``asyncio.TimeoutError`` when the tool ran longer than
        MCP_APP_TOOL_TIMEOUT, and :class:`BackendError` when the CLI could
        not make the call. Nothing here checks who may call the tool: the
        route does.
        """
        answer = await self._control_request(
            {
                "subtype": "mcp_call",
                "tool": tool.full_name,
                "arguments": arguments,
                # For a view, not for a model: the server's own content
                # blocks, with nothing cut, resized or saved to a file.
                "result_not_for_model": True,
                # The CLI ends a call that runs longer, and says in
                # ``staging`` how the call ended.
                "timeout_ms": int(MCP_APP_TOOL_TIMEOUT * 1000),
            },
            MCP_APP_TOOL_TIMEOUT + MCP_CALL_GRACE,
        )
        staging = answer.get("staging")
        if isinstance(staging, dict) and staging.get("ok") is False:
            code, detail = staging.get("error_code"), str(staging.get("detail") or "")
            if code == "timeout":
                raise asyncio.TimeoutError(detail or "the tool call timed out")
            if code == "tool_error":
                return {
                    "content": detail.removeprefix("tool call failed: "),
                    "isError": True,
                }
            raise BackendError(detail or f"the tool call failed ({code})")
        return answer

    async def reconnect_failed_mcp_servers(self) -> dict[str, str]:
        """Reconnect the MCP servers this client's CLI reports as failed.

        The CLI connects its MCP servers once, at start. A server that timed
        out then stays failed for the life of the process, so a config reload
        alone never revives it here. Returns ``{server: outcome}`` for each
        failed server: ``"reconnected"`` or ``"failed: <reason>"``. Servers
        that are connected, pending or disabled are left alone. A status
        query that fails yields ``{}``.
        """
        try:
            status = await self._sdk.get_mcp_status()
        except Exception as e:
            logger.warning("get_mcp_status failed: %s", e)
            return {}
        out: dict[str, str] = {}
        for srv in status.get("mcpServers", []):
            name = srv.get("name")
            if not name or srv.get("status") != "failed":
                continue
            try:
                await self._sdk.reconnect_mcp_server(name)
                out[name] = "reconnected"
            except Exception as e:
                out[name] = f"failed: {e}"
        return out

    def is_alive(self) -> bool:
        transport = getattr(self._sdk, "_transport", None)
        if not transport:
            return False
        process = getattr(transport, "_process", None)
        if process is None:
            return False
        return process.returncode is None

    async def disconnect(self, timeout: float = 5.0) -> None:
        """Disconnect without risking an event-loop spin (moved from
        engine._safe_disconnect).

        The SDK's Query.close() cancels its anyio task group before
        closing the transport. If any task inside that group cannot exit
        promptly, the anyio _deliver_cancellation callback spins at 100%
        CPU forever. Strategy: kill the subprocess first so every I/O
        wait unblocks, try a clean disconnect with a timeout, then
        forcibly disarm the task group if needed.
        """
        client = self._sdk
        # An MCP status request still under way for a tool event has no
        # process left to answer it.
        lookup = self._mcp_lookup
        if lookup is not None and not lookup.done():
            lookup.cancel()
        # --- 1. Kill subprocess immediately ---
        transport = getattr(getattr(client, "_query", None), "transport", None)
        proc = getattr(transport, "_process", None)
        if proc is not None and proc.returncode is None:
            try:
                proc.kill()
            except Exception:
                pass

        # --- 2. Try a clean disconnect with a timeout ---
        try:
            await asyncio.wait_for(client.disconnect(), timeout=timeout)
            return
        except asyncio.TimeoutError:
            logger.warning(
                "SDK client disconnect timed out after %.1fs — "
                "force-clearing task group to stop _deliver_cancellation spin",
                timeout,
            )
        except Exception:
            pass

        # --- 3. Forcibly disarm the stuck task group ---
        query = getattr(client, "_query", None)
        if query is None:
            return
        tg = getattr(query, "_tg", None)
        if tg is None:
            return

        cs = getattr(tg, "cancel_scope", None)
        handle = getattr(cs, "_cancel_handle", None)
        if handle is not None:
            handle.cancel()
            cs._cancel_handle = None

        if cs is not None:
            cs._tasks.clear()
        tg._tasks.clear()

        try:
            await asyncio.wait_for(query.transport.close(), timeout=2.0)
        except Exception:
            pass

        client._query = None
        client._transport = None

    # -- idle stream (autonomous CLI turns between run() calls) --------- #

    def _message_stream(self) -> Any | None:
        """The SDK client's internal receive stream.

        Private-API access (``client._query._message_receive``), pinned
        to the bundled SDK version. Callers degrade gracefully (drain and
        watcher become no-ops) when the attribute shape changes.
        """
        return getattr(getattr(self._sdk, "_query", None), "_message_receive", None)

    def buffer_used(self) -> int:
        stream = self._message_stream()
        if stream is None:
            return 0
        try:
            return int(stream.statistics().current_buffer_used)
        except Exception:
            return 0

    def try_receive_idle_events(self) -> list[ev.AgentEvent] | None:
        """Non-parking probe: translated events of one buffered message.

        Returns ``None`` when nothing is buffered or the stream is
        closed; ``[]`` for messages that parse to nothing (skip and call
        again).
        """
        import anyio

        stream = self._message_stream()
        if stream is None:
            return None
        try:
            data = stream.receive_nowait()
        except anyio.WouldBlock:
            return None
        except (anyio.EndOfStream, anyio.ClosedResourceError):
            return None
        except Exception:
            return None
        return self._parse_idle_payload(data)

    async def receive_idle_events(
        self, timeout: float | None,
    ) -> list[ev.AgentEvent] | None:
        """Park up to ``timeout`` seconds for the next idle message.

        Returns ``None`` when the stream ended/closed; raises
        ``asyncio.TimeoutError`` on timeout (caller applies hung-CLI
        treatment); ``[]`` for skip-and-continue payloads.
        """
        import anyio

        stream = self._message_stream()
        if stream is None:
            return None
        try:
            data = await asyncio.wait_for(stream.receive(), timeout=timeout)
        except (anyio.EndOfStream, anyio.ClosedResourceError):
            return None
        return self._parse_idle_payload(data)

    def _parse_idle_payload(self, data: Any) -> list[ev.AgentEvent] | None:
        """Raw stream payload → events. ``None`` = stream over."""
        from claude_agent_sdk._errors import MessageParseError
        from claude_agent_sdk._internal.message_parser import parse_message

        mtype = data.get("type") if isinstance(data, dict) else None
        if mtype == "end":
            # Reader sentinel — stream is closed.
            return None
        if mtype == "error":
            logger.error(
                "SDK stream error during idle drain for %s: %s",
                self._spec.session_id, data.get("error"),
            )
            return None

        try:
            message = parse_message(data)
        except MessageParseError as pe:
            logger.warning(
                "Unparseable SDK message during drain for %s: %s",
                self._spec.session_id, pe,
            )
            return []
        if message is None:
            return []
        return self._translate_and_capture(message)

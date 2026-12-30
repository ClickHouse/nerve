"""Loom memory backend — memory kept in a Loom service, reached through the
MCP gateway.

Selected with ``memory.backend: loom``. Agents use Loom's own tools: the MCP
gateway's catalog lists Loom as the server ``loom``, and every catalog
server reaches the agent as an MCP server (its tools are
``mcp__loom__<tool>``). Nerve's nine memory tools are not offered then
(:func:`nerve.agent.backends.base.config_excluded_tools`).

Nerve itself makes only the lifecycle calls, through the same gateway, as
the same agent, so Loom attributes them to that agent's credential:

* **startup recall** — the memories a new session starts with: Loom's
  ``context.pack`` in startup mode, memories section only (tool
  ``loom_context_pack``). A pack that brings none gets ``loom_search``
  instead: Loom builds each section on its own and answers without one that
  failed, while the search fails as long as Loom does, so a failed section
  freezes nothing into the session.
* **code indexes** — the code indexes a new session is told about:
  ``code.repos``, which lists the ones the agent may read. Loom's default
  tool list has no tool for it, so it runs through ``loom_op``. A code index
  has a namespace of its own, so this call names neither
  ``memory.loom.org`` nor ``memory.loom.namespace``. It is tried once: a
  call that Loom or the gateway's policy refuses has nothing to name, and a
  Loom that cannot answer leaves the session without the notice.
* **transcript extraction** — at session close, rotation and in the
  indexing sweep: ``memory.set_from_messages`` (tool
  ``loom_memory_set_from_messages``), waiting while Loom extracts each
  batch, so a batch Loom could not extract fails the call and the sweep
  offers the window again. ``memory.loom.defer_extraction`` queues the
  batches instead: Loom then tries a failed batch three times within about a
  minute and gives up, and how a batch ended is not on MCP
  (``memory.extraction_status`` is kept for people and operators), so the
  memory audit log names each queued batch's ``queue_id``.
* **identity and health** — ``namespace.summary`` (tool
  ``loom_namespace_summary``) with the namespace Loom resolves for the
  agent: its answer names the org and namespace, and carries the counts the
  Diagnostics page shows. Loom's MCP has no ``whoami``; this is the probe.

Loom fills ``org``, ``namespace`` and ``agent`` from the agent's credential
when a call leaves them out; ``memory.loom.org`` and ``memory.loom.namespace``
make Nerve's calls name them instead.

Failure contract, the part the rest of Nerve depends on: a gateway or Loom
that cannot answer — no gateway URL, no ``loom`` server in the catalog, a
policy refusal (``-32001``, :class:`LoomToolRefused`), a condition that may
pass (``-32002``), a server fault, a timeout, a rate limit — raises
:class:`~nerve.memory.backend.MemoryBackendUnavailable`, so a session starts
without priors instead of crashing and the sweep keeps its watermark. A
request Loom refused as invalid raises :class:`LoomRequestError`. An
extraction Loom refuses because it makes no model call for the agent
(``MODEL_CALL_REFUSED``, ``MODEL_CALLS_DISABLED``) is unavailable as well and
holds extraction for ten minutes: the refusal is about the agent, so every
other window of the sweep would get the same answer. A call the
gateway did not send, because the session it kept with Loom had ended, is
sent again at once, a transcript for extraction too. An extraction request
Loom refuses over text it was told to forget (Loom 1.4) goes again with less
in it, until Loom takes it or one message is left: a message that quotes the
text is skipped, and one Loom cannot check against it is cut shorter.

Recalled text is data from anyone who writes to the namespaces the agent
reads. It reaches the session inside the block of its ``context`` note, so the
startup recall keeps it as Loom escapes it (``<`` and ``>`` as ``&lt;`` and
``&gt;``), escapes the fallback search's text the same way, and puts each
item on one line. The names in a code index's row are data as well, from
whoever registered the repository: each index is one line, escaped the same
way.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import re
import time
from collections.abc import Awaitable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any
from urllib.parse import quote, unquote

from nerve.config import NerveConfig
from nerve.mcp_gateway import (
    POLICY_REFUSED,
    RETRY_LATER,
    SERVER_FAULT,
    SESSION_ENDED_MESSAGE,
    UPSTREAM_TIMEOUT_MESSAGE,
    GatewayCallError,
    GatewayToolResult,
    McpGatewayCatalog,
    McpGatewayServer,
)
from nerve.memory.backend import MemoryBackendUnavailable

logger = logging.getLogger(__name__)

# The catalog server that is Loom.
LOOM_SERVER_ID = "loom"
# The synthetic tool that runs an op the roster does not list.
LOOM_OP = "loom_op"


@dataclass(frozen=True)
class LoomCall:
    """One Loom operation Nerve calls: the MCP tool that runs it, the
    arguments Nerve may send, the result fields it reads (``name[].field``
    for a field of each item of a list), and the values Nerve sends for an
    argument Loom takes from a fixed set. ``tests/test_loom_contract.py``
    checks them against Loom's own op schemas
    (``tests/fixtures/loom_lifecycle_ops.json``)."""

    tool: str
    fields: frozenset[str]
    reads: frozenset[str]
    values: Mapping[str, frozenset[str]] = field(default_factory=dict)


LOOM_CALLS: dict[str, LoomCall] = {
    "context.pack": LoomCall(
        "loom_context_pack",
        frozenset({
            "org", "namespace", "query", "mode", "only_sections", "top_k",
            "section_token_budgets", "include_decisions",
        }),
        frozenset({"rendered", "sections"}),
        {"mode": frozenset({"startup"}), "only_sections": frozenset({"memories"})},
    ),
    "search.query": LoomCall("loom_search", frozenset({"query", "top_k"}), frozenset({"memory"})),
    "memory.set_from_messages": LoomCall(
        "loom_memory_set_from_messages",
        frozenset({
            "org", "namespace", "session_id", "messages", "last_messages", "defer",
            "extra_tags", "observation_date",
        }),
        frozenset({"queue_id", "written"}),
    ),
    "namespace.summary": LoomCall(
        "loom_namespace_summary",
        frozenset({"org", "namespace", "top_entities_limit"}),
        frozenset({
            "org", "namespace", "total_memories", "type_counts[].memory_type", "type_counts[].n",
        }),
    ),
    "code.repos": LoomCall(
        LOOM_OP,
        frozenset(),
        frozenset({
            "repos[].repo", "repos[].branch", "repos[].namespace", "repos[].readable",
            "repos[].stage",
        }),
    ),
}

# Ops safe to send again after a failure: reads only. A transcript is not
# sent again after a failure, since the lost answer may have queued it; the
# one exception is a call the gateway did not send (below).
_RETRIED_OPS = frozenset({"context.pack", "search.query", "namespace.summary"})
_MAX_ATTEMPTS = 2
_BACKOFF_S = 0.5
# A call the gateway answers with its session-ended message did not reach
# Loom: the session the gateway kept with Loom had ended, and the next call
# opens a new one. Such a call goes again at once, a transcript too, and
# does not use up a read's second try. The gateway can give the answer a few
# times in a row, so Nerve sends the call again at most this many times;
# after that the answer is a failure like any other.
_SESSION_ENDED_RESENDS = 3
# Seconds a lifecycle call may take through the gateway, which gives the
# upstream call up to two minutes: the startup read is on a session's way in
# and must be quick; extraction waits for Loom's model pass, so it gets a bit
# more than the gateway's own limit and hears the gateway's answer first.
_STARTUP_TIMEOUT_S = 5.0
_READ_TIMEOUT_S = 10.0
_EXTRACT_TIMEOUT_S = 130.0
# After the gateway was not reached, or a read got no answer in time, fail
# fast for this long, doubling with each such failure in a row up to the
# second figure, instead of making every session start wait out the timeout
# again. The gateway's own circuit does not see these: a call Nerve gave up
# on does not count there. A connection that broke under a call does not
# start it: a gateway that restarts closes the connections it holds, and the
# next call opens a new one.
_BREAKER_S = 15.0
_BREAKER_MAX_S = 300.0
# A Retry-After up to this long (the gateway's per-agent limit sends 1) is
# waited out once by a read; a longer one holds the op, at most the second
# figure.
_RETRY_AFTER_WAIT_S = 2.0
_HOLD_MAX_S = 60.0
# An op that is no memory call does not open the breaker when it gets no
# answer in time: it alone is held, for the longest hold, so a slow listing
# of code indexes fails no recall and no extraction.
_HELD_ALONE_OPS = frozenset({"code.repos"})
# A catalog without Loom is read again at most this often.
_CATALOG_RETRY_S = 30.0
# The health note: probed this often in the background, and probed again on
# a read when it is older than the second figure.
_HEALTH_INTERVAL_S = 300.0
_HEALTH_FRESH_S = 60.0
# Codes in a Loom refusal that mean "not now" rather than "never".
_TRANSIENT_CODES = frozenset({
    "RATE_LIMITED", "OVERLOADED", "BACKEND_TIMEOUT", "EMBED_TIMEOUT", "SCHEMA_PENDING",
    "AUTH_UNAVAILABLE", "BACKEND_UNAVAILABLE", "GRANT_BUSY",
})
# Loom's answer when it makes no model call for the agent: the gateway in
# front of its models refuses the agent (a budget that is used up, for one),
# or the org's model calls are switched off. Neither is about the request,
# so every extraction gets the same answer until the refusal ends. One such
# answer holds extraction for this long, as long as Loom's background jobs
# leave the work of an agent the gateway refused (by default): the windows a
# sweep has left fail at once instead of each costing a refused call.
_MODEL_REFUSALS = frozenset({"MODEL_CALL_REFUSED", "MODEL_CALLS_DISABLED"})
_MODEL_REFUSAL_HOLD_S = 600.0
# How Loom words a fault of its own it gives no code: the one fault (JSON-RPC
# -32000) taken as possibly about the request itself. Every coded fault is
# Loom saying "not now". Loom 1.4 words it the second way.
_UNCODED_FAULTS = (
    "tool execution failed: internal error",
    "Loom hit an internal error while running ",
)
# Loom 1.4 keeps a fingerprint of text it was told to forget (memory.delete)
# and refuses to store that text again: HTTP 422. It checks all an extraction
# request holds: the messages, the context turns, and the tag and the date
# Nerve adds. A request that quotes such text is refused whole with the
# reason below. One whose check would pass Loom's work limit is refused in
# the words of the second constant: Loom counts the work message by message,
# from the message's length and the lengths of the deleted values, so one
# long message can be over the limit alone.
_REFUSED_CONTENT_STATUS = 422
_FORGOTTEN = "forgotten"
_UNVERIFIABLE = "too large to verify"
# A message Loom cannot check alone is cut shorter, a quarter at a time, down
# to this (the bytes of the turn's JSON): little of the message is left by
# then, and a window that waits on it holds every message after it.
_UNVERIFIABLE_MIN_BYTES = 256

# What the startup recall may freeze into a session: items of this many
# characters, this many bytes in all, from a memories section of this many
# tokens.
_ITEM_MAX_CHARS = 500
_STARTUP_MAX_BYTES = 4000
_STARTUP_SECTION_TOKENS = 1000
# The code-index notice keeps to the same two bounds, an index being an item,
# and names at most this many indexes.
_CODE_INDEXES_MAX = 20

# A window is cut into batches within a message and a byte budget. Loom
# extracts a batch while the call waits, so a batch is what one model pass
# handles well inside the gateway's two minutes. Queued batches
# (memory.loom.defer_extraction) may be as large as memory.set_from_messages
# takes (400 messages) and the gateway's 1 MiB body limit allows, with room
# for the envelope and the context turns. A gateway that refuses a batch as
# too large (413) halves the byte budget for the rest of the process, down to
# the minimum.
_BATCH_MAX_MESSAGES = 100
_BATCH_MAX_BYTES = 128 * 1024
_DEFERRED_BATCH_MAX_MESSAGES = 400
_DEFERRED_BATCH_MAX_BYTES = 768 * 1024
_BATCH_MIN_BYTES = 16 * 1024
_BATCH_MIN_MESSAGES = 10
# A budget cut after a timeout grows back, doubling, after this many batches
# in a row went through; one cut after a body too large stays.
_BATCH_GROW_AFTER = 10
# A batch Loom keeps failing with its uncoded internal error is isolated
# after this many failures in a row: cut in halves while the halves fail,
# down to one message. That message is skipped (with an audit row) only once
# the next batch goes through, so Loom is shown working at that moment; a
# failure first skips nothing.
_BATCH_FAULTS_BEFORE_ISOLATING = 3
_BATCH_FAULTS_MAX = 1024
# Turns of the previous batch handed to the next as context (Loom's cap is
# 20), each clipped: they only resolve references, they are not extracted.
# Each takes at most a 64th of the batch budget (at least 256 bytes), so the
# context shrinks with the batches.
_CONTEXT_MESSAGES = 10
_CONTEXT_MAX_BYTES = 2000
_CONTEXT_MIN_BYTES = 256
# Messages Loom took (or that were skipped), remembered so a window offered
# again does not send them twice, whatever the batches look like then (in
# this process).
_ACCEPTED_TTL_S = 24 * 3600
_ACCEPTED_MAX = 32768
# Every fact Loom extracts from a Nerve conversation carries this tag.
EXTRACTION_TAG = "source:nerve"

# One item of a context pack's memories section:
# `- [<citation> <labels>] <text>`, later lines indented by two spaces, the
# citation percent-encoded. A section cut to its budget ends in a line of its
# own that says so.
_PACK_LINE_RE = re.compile(r"- \[(?P<cite>[^\s\]]+)[^\]]*\] ?(?P<text>.*)")
_PACK_TRUNCATED = "...[truncated]"
_SECTION_OPEN = "<memories>\n"
_SECTION_CLOSE = "\n</memories>"

# A memory with no Nerve type is shown in the words of memU's types.
_LOOM_TYPE_NAMES = {
    "preference": "profile",
    "procedural": "behavior",
    "semantic": "knowledge",
    "episodic": "event",
}


class LoomRequestError(RuntimeError):
    """Loom understood a request and refused it; the same request gets the
    same answer. ``code`` is Loom's code for the refusal, ``reason`` the
    reason Loom gives with it (empty when it gives none)."""

    def __init__(
        self, op: str, status: int | None, code: str, message: str, reason: str = "",
    ) -> None:
        status_text = f"HTTP {status} " if status else ""
        super().__init__(
            f"Loom refused {op} ({status_text}{code})" + (f": {message}" if message else "")
        )
        self.op = op
        self.status = status
        self.code = code
        self.message = message
        self.reason = reason

    @property
    def quotes_forgotten_text(self) -> bool:
        """Loom refused the request because it quotes text it was told to forget."""
        return self.status == _REFUSED_CONTENT_STATUS and self.reason == _FORGOTTEN

    @property
    def unverifiable(self) -> bool:
        """Loom refused the request as too large to check against that text."""
        return self.status == _REFUSED_CONTENT_STATUS and _UNVERIFIABLE in self.message


class LoomToolRefused(MemoryBackendUnavailable):
    """The gateway's policy refused a tool (JSON-RPC ``-32001``): Loom, or
    this one tool, is not enabled for the agent, or no credential works.
    Another Loom tool may still be allowed."""


class LoomServerFault(MemoryBackendUnavailable):
    """Loom answered with its uncoded internal error (JSON-RPC ``-32000``):
    the one fault that may be about the request itself."""


class LoomUpstreamTimeout(MemoryBackendUnavailable):
    """The call ran out of time, at the gateway (its call limit,
    ``MCP_GATEWAY_CALL_TIMEOUT``: "MCP server timed out") or at Nerve; Loom
    may still finish it."""


@dataclass(frozen=True)
class LoomIdentity:
    """The org and namespace Nerve's calls land in. ``source`` is ``config``
    (memory.loom.org and memory.loom.namespace) or ``loom`` (what Loom
    resolved for the agent's credential)."""

    org: str
    namespace: str
    source: str


# --------------------------------------------------------------------------- #
# Metrics — the shape the diagnostics page renders (see MemUMetrics)
# --------------------------------------------------------------------------- #


@dataclass
class _OpStats:
    call_count: int = 0
    error_count: int = 0
    total_duration_s: float = 0.0
    last_duration_s: float = 0.0
    last_error: str = ""
    last_success_at: str | None = None


class LoomMetrics:
    """Per-operation counters, serialized like memU's for the same page."""

    OPERATIONS = ("startup_recall", "code_indexes", "memorize_conversation", "health")

    def __init__(self) -> None:
        self.initialized_at = ""
        self.service_available = False
        self.ops: dict[str, _OpStats] = {name: _OpStats() for name in self.OPERATIONS}
        self.in_flight: dict[int, tuple[str, str, float]] = {}
        self._counter = 0

    def begin_op(self, operation: str, description: str) -> int:
        self._counter += 1
        self.in_flight[self._counter] = (operation, description, time.monotonic())
        return self._counter

    def end_op(self, op_id: int, *, success: bool, error: str = "") -> None:
        entry = self.in_flight.pop(op_id, None)
        if entry is None:
            return
        operation, _description, started = entry
        stats = self.ops.get(operation)
        if stats is None:
            return
        duration = time.monotonic() - started
        stats.call_count += 1
        stats.total_duration_s += duration
        stats.last_duration_s = duration
        if success:
            stats.last_success_at = datetime.now(UTC).isoformat()
        else:
            stats.error_count += 1
            stats.last_error = error[:200]

    def to_dict(self) -> dict[str, Any]:
        now = time.monotonic()
        return {
            "initialized_at": self.initialized_at,
            "service_available": self.service_available,
            "operations": {
                name: {
                    "call_count": s.call_count,
                    "error_count": s.error_count,
                    "avg_duration_s": round(s.total_duration_s / s.call_count, 2) if s.call_count else 0,
                    "last_duration_s": round(s.last_duration_s, 2),
                    "last_error": s.last_error,
                    "last_success_at": s.last_success_at,
                }
                for name, s in self.ops.items()
            },
            "in_flight": [
                {"operation": op, "description": desc, "elapsed_s": round(now - started, 1)}
                for op, desc, started in self.in_flight.values()
            ],
        }


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #


def _clip(text: str, limit: int = _ITEM_MAX_CHARS) -> str:
    text = text.strip()
    return text if len(text) <= limit else text[: limit - 1].rstrip() + "…"


def _text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        return value.strip()
    return json.dumps(value, ensure_ascii=False)


def _json_size(value: Any) -> int:
    """Bytes of ``value`` in a request body (compact UTF-8 JSON, as httpx sends it)."""
    return len(json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))


# A cut goes back at most this far to end at a space. A longer run without
# one (a language written without spaces, a URL, encoded data) is cut where
# it is.
_WORD_MAX_CHARS = 64


def _whole_words(text: str, keep: int) -> str:
    """The first ``keep`` characters of ``text``, less a word they would cut
    in two, when that word began within ``_WORD_MAX_CHARS`` of the cut: part
    of a word is a word the text does not hold, and Loom may know it as text
    it was told to forget."""
    head = text[:keep]
    if keep >= len(text) or not head or head[-1].isspace() or text[keep].isspace():
        return head
    for back in range(1, min(_WORD_MAX_CHARS, len(head)) + 1):
        if head[-back].isspace():
            return head[:-back].rstrip() or head
    return head


def _fit_turn(turn: dict[str, Any], max_bytes: int) -> dict[str, Any]:
    """``turn`` with its content cut, at the end of a word, until its JSON
    is at most ``max_bytes``."""
    size = _json_size(turn)
    if size <= max_bytes:
        return turn
    whole = content = str(turn.get("content") or "")
    marker = " […truncated]"
    for _ in range(8):
        keep = max(0, int(len(content) * (max_bytes - 64) / max(size, 1)))
        content = _whole_words(whole, keep)
        candidate = {**turn, "content": content + marker}
        size = _json_size(candidate)
        if size <= max_bytes:
            return candidate
    return {**turn, "content": marker.strip()}


def _within_bytes(items: list[dict[str, str]], max_bytes: int) -> list[dict[str, str]]:
    """The leading items whose summaries fit in ``max_bytes`` together."""
    kept: list[dict[str, str]] = []
    used = 0
    for item in items:
        size = len(item["summary"].encode("utf-8"))
        if kept and used + size > max_bytes:
            break
        kept.append(item)
        used += size
    return kept


def _parse_dt(value: Any) -> datetime | None:
    """A timestamp as a naive UTC datetime; None if unreadable."""
    if not value:
        return None
    text = str(value).strip().replace(" ", "T", 1)
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is not None:
        dt = dt.astimezone(UTC).replace(tzinfo=None)
    return dt


def _iso_utc(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _loom_entry(catalog: Any) -> Any:
    """The catalog's server ``loom``, or None."""
    return next((s for s in (catalog.servers if catalog else ()) if s.id == LOOM_SERVER_ID), None)


def _escape_data(text: str) -> str:
    """Recalled text as Loom escapes it in a context pack: ``<`` and ``>``
    as ``&lt;`` and ``&gt;``, so it can neither close nor open a tag."""
    return text.replace("<", "&lt;").replace(">", "&gt;")


def _one_line(text: str) -> str:
    """``text`` with every run of whitespace, newlines included, as one
    space: a recalled item cannot start a line of its own."""
    return " ".join(text.split())


def _type_name(loom_type: Any) -> str:
    native = str(loom_type or "")
    return _LOOM_TYPE_NAMES.get(native, native)


def _memories_section(structured: Any) -> str:
    """The memories section of a context pack.

    The full output names it (``sections``); over MCP, Loom answers with the
    rendered pack only, where the section is tagged ``<memories>``. A pack cut
    to its budget may have lost the closing tag: what is left ends in the cut
    marker.
    """
    if not isinstance(structured, dict):
        return ""
    sections = structured.get("sections")
    if isinstance(sections, dict) and isinstance(sections.get("memories"), str):
        return sections["memories"]
    rendered = str(structured.get("rendered") or "")
    start = rendered.find(_SECTION_OPEN)
    if start < 0:
        return ""
    body = rendered[start + len(_SECTION_OPEN):]
    end = body.find(_SECTION_CLOSE)
    return body[:end] if end >= 0 else body


# --------------------------------------------------------------------------- #
# The backend
# --------------------------------------------------------------------------- #


class LoomMemory:
    """The lifecycle side of the Loom memory backend (see the module docstring)."""

    backend = "loom"

    def __init__(
        self,
        config: NerveConfig,
        audit_db: Any = None,
        *,
        catalog: McpGatewayCatalog | None = None,
        transport: Any = None,
        health_interval: float | None = _HEALTH_INTERVAL_S,
    ) -> None:
        self.config = config
        self._cfg = config.memory.loom
        # nerve.db, for the memory audit log.
        self._db = audit_db
        self._gateway_url = config.mcp_gateway_url or ""
        # Tests hand in an httpx.MockTransport for both the catalog and the calls.
        self._transport = transport
        self._catalog = catalog
        self._server: McpGatewayServer | None = None
        self._available = False
        self._error = ""
        self._metrics = LoomMetrics()
        self._ident: LoomIdentity | None = None
        self._down_until = 0.0
        self._down_reason = ""
        self._breaker_failures = 0
        self._held: dict[str, tuple[float, str]] = {}
        self._accepted: dict[str, float] = {}
        self._backoff_s = _BACKOFF_S
        # One client for Loom's URL; one the catalog replaced is closed as
        # soon as no call uses it.
        self._server_lock = asyncio.Lock()
        self._inflight: dict[McpGatewayServer, int] = {}
        self._retired: set[McpGatewayServer] = set()
        self._catalog_read_at = float("-inf")
        # Set when a call says the catalog may have changed (a policy refusal).
        self._catalog_stale = False
        # Extraction: wait for it (the default) or queue it in Loom.
        # TODO: once Loom serves memory.extraction_status_mine and
        # memory.extraction_retry_mine over MCP (through loom_op, arguments
        # {"queue_ids": [...], "namespace"?}), the queued mode can move the
        # sweep's watermark only after status_mine reports a batch written
        # (done), and replay a failed one once with retry_mine.
        self._defer = bool(self._cfg.defer_extraction)
        self._batch_max_messages = _DEFERRED_BATCH_MAX_MESSAGES if self._defer else _BATCH_MAX_MESSAGES
        self._batch_max_bytes = _DEFERRED_BATCH_MAX_BYTES if self._defer else _BATCH_MAX_BYTES
        # The byte budget a body too large cut for good, and the batches in a
        # row that went through since the budget was last cut.
        self._batch_ceiling_bytes = self._batch_max_bytes
        self._batch_successes = 0
        # Batches Loom failed with its uncoded internal error: digest -> count.
        self._batch_faults: dict[str, int] = {}
        # Messages skipped as ones Loom keeps failing on: never context again.
        self._skipped: dict[str, None] = {}
        # The last health probe: what the Diagnostics page shows.
        self._health: dict[str, Any] = {}
        self._health_at = 0.0
        self._health_lock = asyncio.Lock()
        self._health_task: asyncio.Task | None = None
        # None: no background probe (tests); the note is then probed on read.
        self._health_interval = health_interval

    # ------------------------------------------------------------------ #
    # Lifecycle
    # ------------------------------------------------------------------ #

    async def initialize(self) -> bool:
        """Get ready to reach Loom through the gateway. Never raises, and
        makes no call: the health probe starts in the background.

        Without ``mcp_gateway_url`` nothing can reach Loom: the backend
        stays unavailable and says why. A gateway that is not up yet, or a
        catalog without ``loom``, does not fail initialization: every call
        raises :class:`MemoryBackendUnavailable` until Loom answers.
        """
        if not self._gateway_url:
            self._error = "mcp_gateway_url is not set, so Loom cannot be reached"
            logger.error("Loom memory backend not started: %s", self._error)
            return False
        if self._catalog is None:
            self._catalog = McpGatewayCatalog(self._gateway_url, transport=self._transport)
        self._available = True
        self._metrics.initialized_at = datetime.now(UTC).isoformat()
        self._metrics.service_available = True
        if self._cfg.org and self._cfg.namespace:
            self._ident = LoomIdentity(self._cfg.org, self._cfg.namespace, "config")
        logger.info("Loom memory backend via the MCP gateway at %s", self._gateway_url)
        if self._health_interval is not None:
            self._health_task = asyncio.create_task(self._health_loop(), name="loom-health")
        return True

    async def shutdown(self) -> None:
        """Stop the health probe and close the HTTP clients. Idempotent."""
        task, self._health_task = self._health_task, None
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        server, self._server = self._server, None
        retired, self._retired = self._retired, set()
        for old in [*retired, *([server] if server is not None else [])]:
            await old.close()
        self._inflight.clear()
        if self._catalog is not None:
            await self._catalog.close()
        self._available = False
        self._metrics.service_available = False

    @property
    def available(self) -> bool:
        return self._available

    @property
    def error(self) -> str:
        """Why the backend did not start, or ""."""
        return self._error

    @property
    def metrics(self) -> LoomMetrics:
        return self._metrics

    @property
    def dashboard_url(self) -> str:
        """Where a person opens this memory in Loom's dashboard, or "".

        ``memory.loom.dashboard_url``, at the home namespace when it is
        known; no link without the setting.
        """
        base = (self._cfg.dashboard_url or "").strip().rstrip("/")
        if not base:
            return ""
        namespace = self._ident.namespace if self._ident else ""
        return f"{base}/memories?namespace={quote(namespace, safe='')}" if namespace else base

    @staticmethod
    def _release_memory() -> None:
        """No-op: nothing is held in process (the sweep calls this after memU)."""

    async def apply_categories(self, categories: list[Any]) -> bool:
        """Nothing to apply: Loom keeps its own categories, and memory.categories
        is memU's. True, so setup does not wait for a restart for them."""
        return True

    # ------------------------------------------------------------------ #
    # Transport
    # ------------------------------------------------------------------ #

    async def _loom_server(self) -> McpGatewayServer:
        """The gateway server that is Loom, from the catalog.

        One client is kept across calls, refusals included. The catalog is
        read again, at most every 30 seconds (also while none could be read),
        when it lacks Loom or a refusal may have outdated it; the client is
        replaced only when Loom's URL in it changed, and dropped when Loom
        left it.
        """
        server = self._server
        if server is not None and not self._catalog_stale:
            return server
        async with self._server_lock:
            assert self._catalog is not None
            catalog = self._catalog.latest
            entry = _loom_entry(catalog)
            now = time.monotonic()
            if (entry is None or self._catalog_stale) and now - self._catalog_read_at >= _CATALOG_RETRY_S:
                self._catalog_read_at, self._catalog_stale = now, False
                catalog = await self._catalog.refresh()
                entry = _loom_entry(catalog)
            if entry is None:
                old, self._server = self._server, None
                await self._retire(old)
                raise MemoryBackendUnavailable(
                    "memory backend unavailable: "
                    + ("the MCP gateway's catalog lists no 'loom' server for this agent"
                       if catalog is not None else
                       f"the MCP gateway at {self._gateway_url} gave no catalog")
                )
            if self._server is None or self._server.url != entry.url:
                old, self._server = self._server, McpGatewayServer(entry.url, transport=self._transport)
                await self._retire(old)
            return self._server

    async def _retire(self, server: McpGatewayServer | None) -> None:
        """Close a client the catalog replaced, now or when its last call ends."""
        if server is None:
            return
        if self._inflight.get(server):
            self._retired.add(server)
        else:
            await server.close()

    async def _release(self, server: McpGatewayServer) -> None:
        """A call on ``server`` ended: close it if it was retired and idle."""
        count = self._inflight.get(server, 1) - 1
        if count > 0:
            self._inflight[server] = count
            return
        self._inflight.pop(server, None)
        if server in self._retired:
            self._retired.discard(server)
            await server.close()

    def _open_breaker(self, reason: str) -> None:
        self._breaker_failures += 1
        self._down_until = time.monotonic() + min(
            _BREAKER_S * 2 ** (self._breaker_failures - 1), _BREAKER_MAX_S,
        )
        self._down_reason = reason

    async def _call(self, op: str, arguments: dict[str, Any], *, timeout: float = _READ_TIMEOUT_S) -> Any:
        """Run the Loom op ``op`` through the gateway; the op's structured result.

        ``memory.loom.org`` and ``memory.loom.namespace`` are added when the
        op takes them and the call names none.
        """
        if not self._available:
            raise MemoryBackendUnavailable(f"memory backend unavailable: {self._error or 'not running'}")
        spec = LOOM_CALLS[op]
        unknown = set(arguments) - spec.fields
        if unknown:  # a programming error, caught by the contract test
            raise ValueError(f"{op} does not take {sorted(unknown)} from Nerve")
        args = dict(arguments)
        for key, value in (("org", self._cfg.org), ("namespace", self._cfg.namespace)):
            if value and key in spec.fields:
                args.setdefault(key, value)
        name, call_args = (LOOM_OP, {"op": op, "arguments": args}) if spec.tool == LOOM_OP else (spec.tool, args)
        now = time.monotonic()
        if now < self._down_until:
            raise MemoryBackendUnavailable(
                f"memory backend unavailable: {self._down_reason} "
                f"(not retried for another {self._down_until - now:.0f}s)"
            )
        held = self._held.get(op)
        if held and now < held[0]:
            raise MemoryBackendUnavailable(
                f"memory backend unavailable: {held[1]} (held for another {held[0] - now:.0f}s)"
            )
        attempts = _MAX_ATTEMPTS if op in _RETRIED_OPS else 1
        for attempt in range(1, attempts + 1):
            try:
                result = await self._send(op, name, call_args, timeout)
            except GatewayCallError as e:
                failure = self._gateway_failure(op, e)
                no_answer = e.status is None and e.code is None
                if no_answer and op in _HELD_ALONE_OPS:
                    self._held[op] = (time.monotonic() + _HOLD_MAX_S, str(e))
                elif no_answer and not e.cut:
                    # The gateway was not reached, or did not answer in
                    # time: a read gives up long before the gateway's own
                    # call limit, and extraction a little after it, so the
                    # gateway itself is not answering. Do not make the next
                    # caller wait too.
                    self._open_breaker(str(e))
                if e.code == POLICY_REFUSED or e.status == 404:
                    # Loom left the agent's catalog, or the policy changed:
                    # the next call reads the catalog again.
                    self._catalog_stale = True
                # A read whose connection broke goes again, on a new one.
                retry = (
                    op in _RETRIED_OPS and attempt < attempts and e.retryable
                    and (e.cut or not no_answer)
                )
                wait = e.retry_after
                if retry and wait is not None and wait <= _RETRY_AFTER_WAIT_S:
                    await asyncio.sleep(wait)
                    continue
                if wait:
                    self._held[op] = (time.monotonic() + min(wait, _HOLD_MAX_S), str(e))
                if not retry or wait:
                    raise failure from None
                await asyncio.sleep(self._backoff_s * attempt)
                continue
            self._breaker_failures = 0
            self._down_until = 0.0
            if result.is_error:
                raise self._refusal(op, result.structured, result.text)
            return result.structured
        raise AssertionError("unreachable")  # pragma: no cover

    async def _send(
        self, op: str, name: str, call_args: dict[str, Any], timeout: float,
    ) -> GatewayToolResult:
        """One tool call through the gateway, on the client of Loom's server.

        A call the gateway did not send because its session with Loom had
        ended goes again at once (see ``_SESSION_ENDED_RESENDS``); every
        other failure is the caller's.
        """
        resends = 0
        while True:
            server = await self._loom_server()
            self._inflight[server] = self._inflight.get(server, 0) + 1
            try:
                return await server.call_tool(name, call_args, timeout=timeout)
            except GatewayCallError as e:
                # The gateway's own answer, word for word and unpaced: any
                # other failure may come after the call reached Loom.
                session_ended = (
                    e.code == RETRY_LATER
                    and e.rpc_message == SESSION_ENDED_MESSAGE
                    and e.retry_after is None
                )
                if not session_ended or resends == _SESSION_ENDED_RESENDS:
                    raise
                resends += 1
                logger.info(
                    "Loom %s: the gateway's session with Loom had ended; sending the call again (%d of %d)",
                    op, resends, _SESSION_ENDED_RESENDS,
                )
            finally:
                await self._release(server)

    @staticmethod
    def _gateway_failure(op: str, e: GatewayCallError) -> Exception:
        """What a failed gateway call means to the caller: Loom unavailable
        (a policy refusal of this tool among the ways), or a refusal of the
        request itself."""
        if e.code == POLICY_REFUSED:
            return LoomToolRefused(f"memory backend unavailable: {e}")
        if e.status == 413:
            # A body over the limit of the gateway in front of Loom.
            return LoomRequestError(op, 413, "PAYLOAD_TOO_LARGE", str(e))
        if e.timed_out or (e.code == RETRY_LATER and e.rpc_message == UPSTREAM_TIMEOUT_MESSAGE):
            return LoomUpstreamTimeout(f"memory backend unavailable: {e}")
        if e.code == SERVER_FAULT and e.rpc_message.startswith(_UNCODED_FAULTS):
            return LoomServerFault(f"memory backend unavailable: {e}")
        if e.code is not None and not e.retryable:
            # A JSON-RPC error the same call gets again (invalid params,
            # method not served): a bug, not an outage.
            return LoomRequestError(op, e.status, f"JSON-RPC {e.code}", str(e))
        return MemoryBackendUnavailable(f"memory backend unavailable: {e}")

    def _refusal(self, op: str, body: Any, text: str) -> Exception:
        """A tool result with ``isError``: Loom ran the call and refused it."""
        data = body if isinstance(body, dict) else {}
        detail = data.get("detail") if isinstance(data.get("detail"), dict) else data
        code = str(detail.get("code") or data.get("code") or "") or "TOOL_ERROR"
        message = str(detail.get("message") or data.get("message") or text or "")[:300]
        status = data.get("status")
        status = status if isinstance(status, int) else None
        retry_after = data.get("retry_after_s")
        if code in _TRANSIENT_CODES or status in (401, 429, 503):
            if isinstance(retry_after, int | float) and retry_after > 0:
                self._held[op] = (time.monotonic() + min(float(retry_after), _HOLD_MAX_S), code)
            return MemoryBackendUnavailable(
                f"memory backend unavailable: Loom refused {op} for now ({code})"
                + (f": {message}" if message else "")
            )
        if op == "memory.set_from_messages" and code in _MODEL_REFUSALS:
            # Extraction only: a read keeps its own way with a refusal (a
            # refused pack gets the search).
            why = f"Loom makes no model call for the agent ({code})"
            self._held[op] = (time.monotonic() + _MODEL_REFUSAL_HOLD_S, why)
            return MemoryBackendUnavailable(
                f"memory backend unavailable: {why}" + (f": {message}" if message else "")
            )
        reason = str(detail.get("reason") or data.get("reason") or "")
        return LoomRequestError(op, status, code, message, reason)

    async def _tracked(self, operation: str, description: str, work: Awaitable[Any]) -> Any:
        op_id = self._metrics.begin_op(operation, description)
        try:
            result = await work
        except BaseException as e:
            self._metrics.end_op(op_id, success=False, error=str(e) or type(e).__name__)
            raise
        self._metrics.end_op(op_id, success=True)
        return result

    async def _audit(self, action: str, target_type: str, target_id: str | None, details: dict) -> None:
        """Best-effort row in the memory audit log (the web Log tab)."""
        if not self._db or not hasattr(self._db, "log_audit"):
            return
        try:
            await self._db.log_audit(action, target_type, target_id, "bridge", details)
        except Exception as e:  # noqa: BLE001 — the audit log never fails a call
            logger.warning("Audit log failed: %s", e)

    # ------------------------------------------------------------------ #
    # Startup recall
    # ------------------------------------------------------------------ #

    async def startup_recall(self, query: str, limit: int = 8) -> list[dict[str, str]]:
        """The memories a new session starts with; the engine freezes them for
        the whole session. ``{id, type, summary}`` items, at most ``limit``
        of 500 characters and 4,000 bytes in all.

        ``context.pack`` in startup mode, memories section only: Loom's fast
        search, whose hits it serves even where a search abstains, and no
        category blurbs. A pack that brings no memories, or one the gateway's
        policy refuses, gets ``loom_search`` (see the module docstring). Each
        call has five seconds. Raises when Loom cannot answer, so nothing is
        frozen.
        """
        if not self._available:
            return []
        return await self._tracked(
            "startup_recall", query[:80], self._startup_recall(query, int(limit)),
        )

    async def _startup_recall(self, query: str, limit: int) -> list[dict[str, str]]:
        if limit <= 0:
            return []
        try:
            pack = await self._call("context.pack", {
                "query": query,
                "mode": "startup",
                "only_sections": ["memories"],
                "top_k": max(1, min(limit, 20)),
                "section_token_budgets": {"memories": _STARTUP_SECTION_TOKENS},
                "include_decisions": False,
            }, timeout=_STARTUP_TIMEOUT_S)
        except (LoomRequestError, LoomToolRefused) as e:
            logger.info("Loom refused context.pack (%s); the startup recall searches instead", e)
            items: list[dict[str, str]] = []
        else:
            items = self._pack_items(_memories_section(pack))
        if not items:
            items = await self._search_items(query, limit)
        return _within_bytes(items[:limit], _STARTUP_MAX_BYTES)

    def _display_id(self, key: str, namespace: str) -> str:
        home = self._ident.namespace if self._ident else self._cfg.namespace
        return f"{namespace}/{key}" if namespace and namespace != home else key

    def _pack_items(self, rendered: str) -> list[dict[str, str]]:
        """The items of a pack's memories section, in its order.

        Loom escapes ``<`` and ``>`` in recalled text, and the summaries keep
        them escaped: they go into the block of the session's ``context`` note.
        An item's continuation lines (indented by two spaces) join its first
        line, so each summary is one line. A section cut to its budget ends
        in a ``...[truncated]`` line; the item the cut went through is left
        out, and a cut inside the next item's label costs nothing, since that
        line is no item.
        """
        lines = rendered.rstrip().splitlines()
        cut = bool(lines) and lines[-1].strip() == _PACK_TRUNCATED
        if cut:
            lines = lines[:-1]
        items: list[dict[str, str]] = []
        current: dict[str, str] | None = None
        for line in lines:
            if line.startswith("- ["):
                current = None
                match = _PACK_LINE_RE.fullmatch(line)
                cite = unquote(match["cite"]).removeprefix("memory:").split("#", 1)[0] if match else ""
                namespace, _, key = cite.partition("/")
                if match and key:
                    current = {"id": self._display_id(key, namespace), "type": "", "summary": match["text"]}
                    items.append(current)
            elif line.startswith("  ") and current is not None:
                current["summary"] += " " + line
            else:
                current = None
        if cut and current is not None and items and items[-1] is current:
            items.pop()  # the cut went through it
        out = []
        for item in items:
            # Escaped again in case a summary came without Loom's escaping.
            item["summary"] = _clip(_escape_data(_one_line(item["summary"])))
            if item["summary"]:
                out.append(item)
        return out

    async def _search_items(self, query: str, limit: int) -> list[dict[str, str]]:
        """The memory hits of ``loom_search``, abstaining or not: a startup
        prior is context, not an answer. Their text is escaped and put on one
        line the way a pack's items are."""
        result = await self._call(
            "search.query", {"query": query, "top_k": max(1, min(limit, 20))},
            timeout=_STARTUP_TIMEOUT_S,
        )
        section = result.get("memory") if isinstance(result, dict) else None
        hits = section.get("results") if isinstance(section, dict) else None
        items: list[dict[str, str]] = []
        seen: set[str] = set()
        for hit in hits if isinstance(hits, list) else []:
            if not isinstance(hit, dict):
                continue
            key = str(hit.get("parent_memory_key") or hit.get("memory_key") or hit.get("key") or "")
            summary = _clip(_escape_data(_one_line(
                _text(hit.get("content_excerpt") or hit.get("content") or hit.get("value")),
            )))
            if not key or not summary:
                continue
            item_id = self._display_id(key, str(hit.get("namespace") or ""))
            if item_id in seen:
                continue
            seen.add(item_id)
            items.append({"id": item_id, "type": _type_name(hit.get("memory_type")), "summary": summary})
        return items

    # ------------------------------------------------------------------ #
    # Code indexes
    # ------------------------------------------------------------------ #

    async def code_indexes(self) -> list[str]:
        """The code indexes the agent may read, one line each, for the notice
        a new session starts with; the engine freezes them for the whole
        session. A line names the index's namespace, its repository, its
        branch and a stage other than ``ready``. At most 20 lines of 500
        characters and 4,000 bytes in all; one more line counts the indexes
        left out.

        One ``code.repos``, with five seconds and no second try. Only a row
        Loom marks readable for the caller counts, and a row in which a name
        is missing or of another type is left out. The names are data:
        escaped and put on one line like recalled text. A call that Loom or
        the gateway's policy refuses has nothing to name; raises when Loom
        cannot answer, so nothing is frozen.
        """
        if not self._available:
            return []
        return await self._tracked("code_indexes", "code.repos", self._code_indexes())

    async def _code_indexes(self) -> list[str]:
        try:
            result = await self._call("code.repos", {}, timeout=_STARTUP_TIMEOUT_S)
        except (LoomRequestError, LoomToolRefused) as e:
            logger.info("Loom refused code.repos (%s); no code index is named", e)
            return []
        rows = result.get("repos") if isinstance(result, dict) else None
        lines: list[str] = []
        for row in rows if isinstance(rows, list) else []:
            if not isinstance(row, dict) or row.get("readable") is not True:
                continue
            # Loom leaves an empty stage out of the answer.
            names = [row.get("namespace"), row.get("repo"), row.get("branch"), row.get("stage", "")]
            if not all(isinstance(name, str) for name in names):
                continue
            namespace, repo, branch, stage = (name.strip() for name in names)
            if not (namespace and repo and branch):
                continue
            state = f" (not ready: {stage})" if stage not in ("", "ready") else ""
            lines.append(_clip(_escape_data(_one_line(f"`{namespace}`: {repo}, branch {branch}{state}"))))
        kept: list[str] = []
        size = 0
        for line in lines[:_CODE_INDEXES_MAX]:
            size += len(line.encode("utf-8"))
            if size > _STARTUP_MAX_BYTES:
                break
            kept.append(line)
        if len(kept) < len(lines):
            kept.append(
                f'{len(lines) - len(kept)} more are not shown: `{{"op": "code.repos"}}` lists every index'
            )
        return kept

    # ------------------------------------------------------------------ #
    # Transcript extraction
    # ------------------------------------------------------------------ #

    async def memorize_conversation(self, session_id: str, messages: list[dict]) -> bool:
        """Have Loom extract a session window's facts
        (``memory.set_from_messages``), batch by batch, waiting for each;
        with ``memory.loom.defer_extraction`` the batches are queued for
        Loom's background extraction instead.

        RAISES on any failure, the backend not running included: the sweep
        advances its watermark unless this raises, and a window Loom did not
        take must be offered again. False only when there is nothing to send.
        """
        if not messages:
            return False
        if not self._available:
            raise MemoryBackendUnavailable(
                f"memory backend unavailable: {self._error or 'the Loom backend is not running'}"
            )
        turns = [turn for turn in map(self._turn, messages) if turn is not None]
        if not turns:
            return False
        return await self._tracked(
            "memorize_conversation", f"session {session_id}",
            self._memorize_conversation(session_id or "-", turns),
        )

    def _turn(self, message: dict) -> dict[str, Any] | None:
        content = message.get("content")
        if not isinstance(content, str) or not content.strip():
            return None
        turn: dict[str, Any] = {"role": str(message.get("role") or "user"), "content": content}
        stamp = _parse_dt(message.get("created_at"))
        if stamp is not None:
            # Loom anchors what a turn says ("yesterday") to when it was said.
            turn["timestamp"] = _iso_utc(stamp)
        return turn

    def _next_batch(self, turns: list[dict[str, Any]], cap: int | None = None) -> list[dict[str, Any]]:
        """The leading turns that make one batch within the current budget
        (and at most ``cap`` turns), each cut to fit it; never empty."""
        limit = self._batch_max_bytes
        most = min(self._batch_max_messages, cap) if cap else self._batch_max_messages
        batch: list[dict[str, Any]] = []
        size = 0
        for turn in turns:
            fitted = _fit_turn(turn, limit - 1024)
            turn_size = _json_size(fitted) + 1
            if batch and (len(batch) >= most or size + turn_size > limit):
                break
            batch.append(fitted)
            size += turn_size
        return batch

    def _shrink_batches(self, why: str, *, lasting: bool) -> bool:
        """Halve the budget of a batch, bytes and messages; ``lasting`` (a
        body too large) for the rest of the process, else (a timeout) until
        batches go through again. False when it is at the minimum already."""
        if self._batch_max_bytes <= _BATCH_MIN_BYTES and self._batch_max_messages <= _BATCH_MIN_MESSAGES:
            return False
        self._batch_max_bytes = max(_BATCH_MIN_BYTES, self._batch_max_bytes // 2)
        self._batch_max_messages = max(_BATCH_MIN_MESSAGES, self._batch_max_messages // 2)
        if lasting:
            self._batch_ceiling_bytes = self._batch_max_bytes
        self._batch_successes = 0
        logger.warning(
            "%s; extraction batches are now at most %d messages in %d bytes",
            why, self._batch_max_messages, self._batch_max_bytes,
        )
        return True

    def _batch_went_through(self) -> None:
        """Count a batch Loom took; after enough in a row, grow a budget a
        timeout cut back toward the default (not past a lasting cut)."""
        self._batch_successes += 1
        if self._batch_successes < _BATCH_GROW_AFTER:
            return
        self._batch_successes = 0
        default_messages = _DEFERRED_BATCH_MAX_MESSAGES if self._defer else _BATCH_MAX_MESSAGES
        default_bytes = _DEFERRED_BATCH_MAX_BYTES if self._defer else _BATCH_MAX_BYTES
        grown = (
            min(self._batch_max_messages * 2, default_messages),
            min(self._batch_max_bytes * 2, self._batch_ceiling_bytes, default_bytes),
        )
        if grown != (self._batch_max_messages, self._batch_max_bytes):
            self._batch_max_messages, self._batch_max_bytes = grown
            logger.info("Extraction batches grow back to at most %d messages in %d bytes", *grown)

    def _note_fault(self, digest: str) -> int:
        """Count an uncoded internal error on a batch; how many in a row."""
        if len(self._batch_faults) >= _BATCH_FAULTS_MAX and digest not in self._batch_faults:
            self._batch_faults.pop(next(iter(self._batch_faults)))
        self._batch_faults[digest] = self._batch_faults.get(digest, 0) + 1
        return self._batch_faults[digest]

    def _context(self, turns: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """The context a following batch gets: the last turns, kept short."""
        each = min(_CONTEXT_MAX_BYTES, max(_CONTEXT_MIN_BYTES, self._batch_max_bytes // 64))
        return [_fit_turn(turn, each) for turn in turns[-_CONTEXT_MESSAGES:]]

    @staticmethod
    def _observation_date(turns: list[dict[str, Any]]) -> str:
        """The day a batch was said (its last turn), for relative dates."""
        for turn in reversed(turns):
            stamp = turn.get("timestamp")
            if stamp:
                return str(stamp)[:10]
        return datetime.now(UTC).strftime("%Y-%m-%d")

    async def _send_window(
        self, session_id: str, turns: list[dict[str, Any]], context: list[dict[str, Any]],
        *, plain: bool = False,
    ) -> dict[str, Any]:
        """One extraction request; ``plain`` leaves out the tag and the date
        Nerve adds, so the request holds nothing but its messages."""
        arguments: dict[str, Any] = {"session_id": session_id, "messages": turns, "defer": self._defer}
        if not plain:
            arguments["extra_tags"] = [EXTRACTION_TAG]
            arguments["observation_date"] = self._observation_date(turns)
        if context:
            arguments["last_messages"] = context
        result = await self._call("memory.set_from_messages", arguments, timeout=_EXTRACT_TIMEOUT_S)
        return result if isinstance(result, dict) else {}

    @staticmethod
    def _turn_digest(session_id: str, turn: dict[str, Any]) -> str:
        return hashlib.sha256(
            json.dumps([session_id, turn], ensure_ascii=False, sort_keys=True).encode("utf-8"),
        ).hexdigest()

    async def _memorize_conversation(self, session_id: str, all_turns: list[dict[str, Any]]) -> bool:
        """Send the window's turns Loom has not taken yet (in this process),
        in batches; see :meth:`memorize_conversation`.

        A batch Loom keeps failing with its uncoded internal error
        (``_BATCH_FAULTS_BEFORE_ISOLATING`` sweeps in a row) is cut in halves
        while the halves fail, down to the one message. That message is left
        out of the next batch and its context, and recorded as skipped only
        when that next batch goes through (or, at the end of the window, when
        a batch went through since the isolation began in this sweep): any
        failure first raises and skips nothing.

        A request Loom refuses over text it was told to forget (it quotes
        the text, or is too large for Loom to check against it) goes again
        with less in it, since a refused request costs Loom no model call:
        without its context turns; when it is refused as quoting the text,
        also without the tag and the date Nerve adds; then with half the
        messages, down to one. One message Loom cannot check alone is cut
        shorter, down to ``_UNVERIFIABLE_MIN_BYTES``; refused at that, the
        refusal raises and the window waits. One message refused as quoting
        the text with nothing else in the request is skipped: the refusal
        can only be about the message. No cut outlasts its request: the
        batches double again as they go through, and after a skip or a
        message that went cut the next one is whole.
        """
        digests = [self._turn_digest(session_id, turn) for turn in all_turns]
        todo = [n for n, digest in enumerate(digests) if not self._was_accepted(digest)]
        left_out = {n for n, digest in enumerate(digests) if digest in self._skipped}
        sent = written = 0
        queue_ids: list[str] = []
        cap: int | None = None
        isolating = False
        isolate_until = 0
        went_through_since_isolating = False
        pending: tuple[int, Exception] | None = None  # (turn, error) to skip
        # What a refusal over forgotten text has taken out of the next request.
        fewer: int | None = None  # at most this many messages
        bare = False  # no context turns
        plain = False  # nor the tag and the date Nerve adds
        cut: int | None = None  # its one message, cut to this many bytes
        cut_short = 0  # messages that went cut
        skipped: list[int] = []
        pos = 0
        while pos < len(todo):
            most = min(c for c in (cap, fewer) if c) if cap or fewer else None
            turns = self._next_batch([all_turns[n] for n in todo[pos:]], most)
            if cut is not None:
                turns = [_fit_turn(turns[0], cut)]
            taken = todo[pos:pos + len(turns)]
            context = [] if bare else self._context(
                [all_turns[n] for n in range(taken[0]) if n not in left_out],
            )
            batch_digest = hashlib.sha256(
                json.dumps([session_id, turns], ensure_ascii=False, sort_keys=True).encode("utf-8"),
            ).hexdigest()
            try:
                data = await self._send_window(session_id, turns, context, plain=plain)
            except LoomRequestError as e:
                if e.status == 413 and self._shrink_batches(
                    "The MCP gateway refused an extraction batch as too large", lasting=True,
                ):
                    continue  # the same turns again, in smaller batches
                if not (e.quotes_forgotten_text or e.unverifiable):
                    raise
                if context:
                    bare = True
                    continue  # the same turns again, without their context
                if e.quotes_forgotten_text and not plain:
                    plain = True
                    continue  # and without the tag and the date: they may be what quotes it
                if len(turns) > 1:
                    fewer, plain = len(turns) // 2, False
                    continue  # the first half of them
                if e.unverifiable:
                    size = _json_size(turns[0])
                    if size <= _UNVERIFIABLE_MIN_BYTES:
                        raise  # as short as a message is cut: the window waits
                    cut = max(_UNVERIFIABLE_MIN_BYTES, size * 3 // 4)
                    continue  # the same message, cut shorter
                # Loom refuses the message itself: it quotes the text.
                await self._skip_turn(session_id, all_turns[taken[0]], digests[taken[0]], e)
                skipped.append(taken[0])
                left_out.add(taken[0])
                pos += 1
                fewer, bare, plain, cut = None, False, False, None  # whole batches again
                continue
            except LoomUpstreamTimeout:
                # Loom may still finish this batch; the window goes again
                # with the next sweep, in batches that fit the call limit.
                self._shrink_batches("An extraction ran out of time", lasting=False)
                raise
            except LoomServerFault as fault:
                if pending is not None:
                    raise  # Loom failed again before it was shown working: skip nothing
                faults = self._note_fault(batch_digest)
                if not isolating:
                    if faults < _BATCH_FAULTS_BEFORE_ISOLATING:
                        raise  # the next sweep tries it again
                    isolating, isolate_until = True, pos + len(turns)
                    went_through_since_isolating = False
                if len(turns) > 1:
                    cap = max(1, len(turns) // 2)
                    bare = plain = False  # another request: nothing was refused of it
                    continue  # the same turns again, in halves
                # The one message Loom keeps failing on: leave it out, and
                # skip it once the next batch shows Loom working.
                pending = (taken[0], fault)
                left_out.add(taken[0])
                cap, isolating = None, False
                fewer, bare, plain, cut = None, False, False, None
                pos += 1
                continue
            sent += 1
            self._batch_faults.pop(batch_digest, None)
            self._batch_went_through()
            went_through_since_isolating = True
            for n in taken:
                self._remember_accepted(digests[n])
            written += len(data.get("written") or [])
            if data.get("queue_id"):  # queued: by request, or Loom deferred it
                queue_ids.append(str(data["queue_id"]))
            if pending is not None:
                await self._skip_turn(session_id, all_turns[pending[0]], digests[pending[0]], pending[1])
                skipped.append(pending[0])
                pending = None
            pos += len(turns)
            if cut is not None:
                cut_short += 1
                fewer = None  # the message was too long, not the batch: whole batches again
                logger.warning(
                    "Loom could not check a message of session %s whole (%s, %s); it went cut to %d bytes",
                    session_id, turns[0].get("role"), turns[0].get("timestamp"), _json_size(turns[0]),
                )
            elif fewer is not None:
                fewer *= 2
                if fewer >= self._batch_max_messages:
                    fewer = None
            bare, plain, cut = False, False, None
            if isolating and pos >= isolate_until:
                cap, isolating = None, False
        if pending is not None:
            if not went_through_since_isolating:
                raise pending[1]  # nothing shows Loom working: skip nothing
            await self._skip_turn(session_id, all_turns[pending[0]], digests[pending[0]], pending[1])
            skipped.append(pending[0])
        details: dict[str, Any] = {
            "message_count": len(all_turns), "sent": sent, "facts_written": written,
        }
        if queue_ids:
            details["queue_ids"] = queue_ids
        if skipped:
            details["skipped"] = len(skipped)
        if cut_short:
            details["cut"] = cut_short
        await self._audit("conversation_indexed", "resource", session_id, details)
        return True

    async def _skip_turn(
        self, session_id: str, turn: dict[str, Any], digest: str, error: Exception,
    ) -> None:
        """Give up on one message Loom keeps failing on, or refuses over
        text it was told to forget, so the rest of the window is extracted:
        not sent again, never context again, logged, and an audit row names
        it (not its text)."""
        self._remember_accepted(digest)
        if len(self._skipped) >= _BATCH_FAULTS_MAX:
            self._skipped.pop(next(iter(self._skipped)))
        self._skipped[digest] = None
        logger.warning(
            "Loom does not take one message of session %s (%s); it is skipped", session_id, error,
        )
        await self._audit("conversation_turn_skipped", "resource", session_id, {
            "role": turn.get("role"), "timestamp": turn.get("timestamp"), "error": str(error)[:300],
        })

    def _was_accepted(self, digest: str) -> bool:
        accepted_at = self._accepted.get(digest)
        return accepted_at is not None and time.monotonic() - accepted_at < _ACCEPTED_TTL_S

    def _remember_accepted(self, digest: str) -> None:
        """Remember ``digest``, newest last; the oldest go first when full
        (an expired one is ignored on lookup anyway)."""
        self._accepted.pop(digest, None)
        while len(self._accepted) >= _ACCEPTED_MAX:
            self._accepted.pop(next(iter(self._accepted)))
        self._accepted[digest] = time.monotonic()

    # ------------------------------------------------------------------ #
    # Health
    # ------------------------------------------------------------------ #

    async def get_health(self) -> dict[str, Any]:
        """The diagnostics snapshot, in memU's shape plus ``backend``,
        ``dashboard_url`` (a link for people, or "") and ``loom`` (the
        gateway, the identity, the last error and when it was checked).

        Served from the health note, probed again first when it is older
        than a minute.
        """
        if time.monotonic() - self._health_at >= _HEALTH_FRESH_S:
            await self._probe_health()
        result = self._metrics.to_dict()
        note = self._health
        ident = self._ident
        result["database"] = dict(note.get("database") or {
            "total_items": 0, "total_categories": 0, "total_resources": 0,
            "type_distribution": {}, "events_missing_happened_at": 0, "db_size_mb": 0,
        })
        result["service_available"] = bool(self._available and note.get("reachable"))
        result["backend"] = self.backend
        result["dashboard_url"] = self.dashboard_url
        result["loom"] = {
            "gateway_url": self._gateway_url,
            "server": LOOM_SERVER_ID,
            "org": ident.org if ident else self._cfg.org,
            "namespace": ident.namespace if ident else self._cfg.namespace,
            "identity_source": ident.source if ident else "",
            "error": self._error if not self._available else str(note.get("error") or ""),
            "checked_at": note.get("checked_at"),
        }
        return result

    async def _health_loop(self) -> None:
        """Probe every five minutes, so the Diagnostics page shows a recent
        note without making a call of its own each time."""
        while True:
            try:
                await self._probe_health()
            except Exception:  # the next round tries again
                logger.exception("Loom health probe failed")
            await asyncio.sleep(self._health_interval or _HEALTH_INTERVAL_S)

    async def _probe_health(self) -> None:
        """One ``namespace.summary``: whether Loom answers through the
        gateway, the counts, and the namespace it resolved. Never raises."""
        async with self._health_lock:
            if time.monotonic() - self._health_at < 1.0:
                return  # another caller just probed
            database: dict[str, Any] = {
                "total_items": 0, "total_categories": 0, "total_resources": 0,
                "type_distribution": {}, "events_missing_happened_at": 0, "db_size_mb": 0,
            }
            note: dict[str, Any] = {"reachable": False, "error": "", "database": database}
            if not self._available:
                note["error"] = self._error or "not running"
            else:
                try:
                    summary = await self._tracked(
                        "health", "namespace.summary",
                        self._call("namespace.summary", {"top_entities_limit": 0}),
                    )
                except (MemoryBackendUnavailable, LoomRequestError) as e:
                    note["error"] = str(e).removeprefix("memory backend unavailable: ")
                else:
                    note["reachable"] = True
                    data = summary if isinstance(summary, dict) else {}
                    database["total_items"] = int(data.get("total_memories") or 0)
                    database["type_distribution"] = {
                        str(row.get("memory_type")): int(row.get("n") or 0)
                        for row in data.get("type_counts") or []
                        if isinstance(row, dict)
                    }
                    self._note_identity(str(data.get("org") or ""), str(data.get("namespace") or ""))
            note["checked_at"] = datetime.now(UTC).isoformat()
            was = self._health.get("reachable") if self._health else None
            if note["reachable"] != was:
                if note["reachable"]:
                    ident = self._ident
                    logger.info(
                        "Loom answers through the MCP gateway: org %s, namespace %s",
                        ident.org if ident else "?", ident.namespace if ident else "?",
                    )
                else:
                    logger.warning("Loom is not usable through the MCP gateway: %s", note["error"])
            self._health, self._health_at = note, time.monotonic()

    def _note_identity(self, org: str, namespace: str) -> None:
        """Keep the identity Loom resolved current (a settings identity stays)."""
        if not org or not namespace or (self._ident and self._ident.source == "config"):
            return
        fresh = LoomIdentity(org, namespace, "loom")
        if self._ident and self._ident != fresh:
            logger.warning(
                "Loom now resolves this agent to org %s, namespace %s (was %s, %s)",
                org, namespace, self._ident.org, self._ident.namespace,
            )
        self._ident = fresh

"""memU integration — index workspace files and conversations for semantic recall.

memU is a search index over the canonical .md memory files and past conversations.
The .md files remain the source of truth; memU makes them semantically searchable.
"""

from __future__ import annotations

import asyncio
import ctypes
import gc
import json
import logging
import random
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Coroutine
from zoneinfo import ZoneInfo

# Ensure BLAS thread caps are applied before numpy loads OpenBLAS — an
# unbounded BLAS pool makes glibc fork() (subprocess spawning on the event
# loop) block in OpenBLAS's atfork handler while the memU thread runs
# vector searches.  See nerve/_env.py for the full mechanism.
import nerve._env  # noqa: F401  isort: skip

import numpy as np

from nerve import paths
from nerve.config import ANTHROPIC_CLIENT_OPTIONS, NerveConfig
from nerve.inference_principal import system_inference_headers
from nerve.memory.backend import MemoryBackendUnavailable, MemoryRecallFailed
from nerve.observability.langfuse import attributes as lf_attrs
from nerve.utils.llm import response_text

logger = logging.getLogger(__name__)

# MemoryBackendUnavailable is shared with the Loom backend and defined in
# nerve.memory.backend; importing it from here keeps working. memU raises it
# when the LLM backend (the shared proxy route) is transiently unavailable —
# HTTP 429/5xx or an auth blip (``auth_unavailable`` / revoked OAuth).


def _llm_error_status(exc: BaseException) -> int | None:
    """The HTTP status of an LLM SDK error, or None if it has none.

    Read from ``status_code`` (or ``response.status_code``), falling back to
    parsing ``"Error code: NNN"`` from the message so this stays decoupled
    from the ``openai`` and ``anthropic`` imports."""
    msg = str(exc)
    status = getattr(exc, "status_code", None)
    if status is None:
        status = getattr(getattr(exc, "response", None), "status_code", None)
    if status is None and "Error code: " in msg:
        try:
            status = int(msg.split("Error code: ", 1)[1].strip()[:3])
        except (ValueError, IndexError):
            status = None
    return status


def _is_transient_llm_error(exc: BaseException) -> bool:
    """True if ``exc`` looks like a transient proxy/auth failure — worth
    retrying, and worth surfacing as backend-down — vs a permanent/logic error.

    Detects the OpenAI-SDK ``APIStatusError`` family by HTTP status (429 / 5xx)
    plus the proxy's ``auth_unavailable`` / revoked-OAuth signatures on 401/403.
    The status comes from :func:`_llm_error_status`."""
    status = _llm_error_status(exc)
    if status in (429, 500, 502, 503, 504):
        return True
    low = str(exc).lower()
    if status in (401, 403) and ("auth_unavailable" in low or "revoked" in low):
        return True
    # Belt-and-suspenders: the proxy's stuck-cooldown signature regardless of
    # how the status surfaced.
    return "auth_unavailable" in low


# The generation of a Claude model id: the major version after the family
# name. A search, not a full match, so bare, dated, ``[1m]`` and Bedrock
# geo-prefixed ids all match.
_CLAUDE_GENERATION_RE = re.compile(r"claude-[a-z]+-(\d+)")

# Model ids that rejected ``temperature`` although :func:`_sends_temperature`
# allowed it, for example a gateway alias.
_TEMPERATURE_REJECTED: set[str] = set()


def _sends_temperature(model: str) -> bool:
    """Whether memU's OpenAI client may send ``temperature`` to ``model``.

    Claude 5 and later models reject sampling parameters with a 400
    ("`temperature` is deprecated for this model"). Older models accept it.
    An id with no readable generation (a gateway alias, for example) keeps
    it until the API rejects it once; the chat wrapper in
    :meth:`MemUBridge._instrument_llm_timeouts` then records the id in
    :data:`_TEMPERATURE_REJECTED`. The Messages API client never sends it
    (see :class:`_AnthropicLLMClient`).
    """
    if model in _TEMPERATURE_REJECTED:
        return False
    match = _CLAUDE_GENERATION_RE.search(model.lower())
    return match is None or int(match.group(1)) < 5


def _is_temperature_rejected(exc: BaseException) -> bool:
    """True if ``exc`` is the 400 a model returns when it does not accept ``temperature``."""
    return _llm_error_status(exc) == 400 and "temperature" in str(exc).lower()


def _is_sqlite_locked_error(exc: BaseException) -> bool:
    """True if ``exc`` is SQLite lock contention — worth retrying.

    Matches both the raw ``sqlite3.OperationalError`` message and the
    SQLAlchemy-wrapped form (``(sqlite3.OperationalError) database is
    locked``). Lock contention means another writer held the database
    past ``busy_timeout``; the write never happened, so a retry is safe.
    """
    msg = str(exc).lower()
    return "database is locked" in msg or "database table is locked" in msg


# Semantic dedup threshold — set from config at init time.
_SEMANTIC_DEDUP_THRESHOLD = 0.85

# Numbers, IDs, dates and times in a memory: two texts close in meaning but
# differing in one of these ("3 failures" / "4 failures", "PR #71918
# targets release/26.6" / "#71917 … release/26.4") are different facts, and
# cosine similarity alone cannot tell (bge-small rates such pairs 0.95–0.98).
_VALUE_TOKEN_RE = re.compile(r"[#@]?[a-z0-9]*\d[a-z0-9._:/-]*", re.IGNORECASE)
_MONTH_WORDS = frozenset(
    "january february march april june july august september october november december "
    "jan feb mar apr jun jul aug sep sept oct nov dec".split()
)


def _value_tokens(text: str) -> frozenset[str]:
    lower = (text or "").lower()
    tokens = {t.strip(".:/-") for t in _VALUE_TOKEN_RE.findall(lower)}
    tokens.update(w for w in re.findall(r"[a-z]+", lower) if w in _MONTH_WORDS)
    return frozenset(tokens)


def _values_differ(a: str, b: str) -> bool:
    """Whether ``a`` and ``b`` carry different numbers, IDs, dates or times
    — then they are not the same fact however close their vectors are."""
    return _value_tokens(a) != _value_tokens(b)

# Max characters for a category breadcrumb in recall() output. A category
# summary is a whole rolled-up topic document (often 5–20KB); recall must
# surface it as a short navigable pointer, not dump the document.
_CATEGORY_BREADCRUMB_MAXLEN = 200


def _category_breadcrumb(name: str, description: str, summary: str) -> str:
    """Build a short one-line breadcrumb for a category recall hit.

    Prefers the curated ``description`` (a 1-line purpose). Falls back to the
    first meaningful line of the rolled-up ``summary`` (with any ``[ref:ID]``
    citation markers stripped). Never returns the full summary — that is what
    ``memory_expand_category`` is for.
    """
    text = (description or "").strip()
    if not text:
        try:
            from memu.utils.references import strip_references
        except Exception:  # pragma: no cover - defensive
            def strip_references(t: str | None) -> str | None:
                return t
        for raw in (summary or "").splitlines():
            line = (strip_references(raw) or "").strip()
            # Skip markdown headers — they just repeat the category name,
            # which is returned separately. Take the first real content line.
            if not line or line.startswith("#"):
                continue
            line = line.lstrip("-*").strip()
            if line:
                text = line
                break
    if len(text) > _CATEGORY_BREADCRUMB_MAXLEN:
        text = text[: _CATEGORY_BREADCRUMB_MAXLEN - 1].rstrip() + "…"
    return text


class _VectorIndex:
    """Incremental brute-force vector index over memU item embeddings.

    ``cosine_topk`` re-stacks every embedding into a fresh ``(n, dim)``
    matrix on each call — ~130 MB of allocation+copy per search with 20K+
    items.  This index keeps ONE persistent float32 matrix (amortised
    capacity growth), appends rows as items are created, and answers
    similarity queries with a single mat-vec.

    Not thread-safe by itself — all mutations and searches happen on the
    dedicated memU event-loop thread, which serialises access.
    """

    __slots__ = (
        "count", "capacity", "dim", "matrix", "norms", "ids", "types",
        "id_to_row", "seen_items_len", "dirty",
    )

    def __init__(self) -> None:
        self.count = 0
        self.capacity = 0
        self.dim = 0
        self.matrix: np.ndarray | None = None
        self.norms: np.ndarray | None = None
        self.ids: list[str] = []
        self.types: np.ndarray | None = None  # dtype='U32', parallel to rows
        self.id_to_row: dict[str, int] = {}
        # Snapshot of len(repo.items) at last sync — drift triggers rebuild.
        self.seen_items_len = -1
        self.dirty = True

    def _ensure_capacity(self, extra: int = 1) -> None:
        needed = self.count + extra
        if self.matrix is not None and needed <= self.capacity:
            return
        new_cap = max(256, needed, int(self.capacity * 3 // 2))
        new_matrix = np.zeros((new_cap, self.dim), dtype=np.float32)
        new_norms = np.zeros(new_cap, dtype=np.float32)
        new_types = np.zeros(new_cap, dtype="U32")
        if self.matrix is not None and self.count:
            new_matrix[: self.count] = self.matrix[: self.count]
            new_norms[: self.count] = self.norms[: self.count]
            new_types[: self.count] = self.types[: self.count]
        self.matrix, self.norms, self.types = new_matrix, new_norms, new_types
        self.capacity = new_cap

    @staticmethod
    def _as_vec(embedding: Any) -> np.ndarray | None:
        if embedding is None:
            return None
        try:
            vec = np.asarray(embedding, dtype=np.float32)
        except (ValueError, TypeError):
            return None
        if vec.ndim != 1 or not vec.size:
            return None
        return vec

    def build(self, items: dict[str, Any]) -> None:
        """(Re)build the index from the repo's in-memory item cache."""
        rows: list[tuple[str, str, np.ndarray]] = []
        dim = 0
        for item_id, item in items.items():
            vec = self._as_vec(getattr(item, "embedding", None))
            if vec is None:
                continue
            if not dim:
                dim = int(vec.shape[0])
            if vec.shape[0] != dim:
                continue  # mixed dims — skip outliers
            rows.append((item_id, str(getattr(item, "memory_type", "")), vec))

        self.dim = dim
        self.count = len(rows)
        self.capacity = max(256, self.count * 3 // 2)
        self.ids = [r[0] for r in rows]
        self.id_to_row = {item_id: i for i, (item_id, _, _) in enumerate(rows)}
        if dim:
            self.matrix = np.zeros((self.capacity, dim), dtype=np.float32)
            self.norms = np.zeros(self.capacity, dtype=np.float32)
            self.types = np.zeros(self.capacity, dtype="U32")
            for i, (_, mtype, vec) in enumerate(rows):
                self.matrix[i] = vec
                self.types[i] = mtype
            self.norms[: self.count] = np.linalg.norm(
                self.matrix[: self.count], axis=1,
            )
        else:
            self.matrix = self.norms = self.types = None
            self.capacity = 0
        self.seen_items_len = len(items)
        self.dirty = False

    def upsert(self, item_id: str, memory_type: str, embedding: Any) -> None:
        vec = self._as_vec(embedding)
        if vec is None:
            return
        if not self.dim:
            self.dim = int(vec.shape[0])
        if vec.shape[0] != self.dim:
            self.dirty = True  # dim change — force rebuild on next search
            return
        row = self.id_to_row.get(item_id)
        if row is None:
            self._ensure_capacity()
            row = self.count
            self.count += 1
            self.ids.append(item_id)
            self.id_to_row[item_id] = row
        self.matrix[row] = vec
        self.norms[row] = float(np.linalg.norm(vec))
        self.types[row] = memory_type

    def remove(self, item_id: str) -> None:
        row = self.id_to_row.pop(item_id, None)
        if row is None:
            return
        last = self.count - 1
        if row != last:
            self.matrix[row] = self.matrix[last]
            self.norms[row] = self.norms[last]
            self.types[row] = self.types[last]
            moved_id = self.ids[last]
            self.ids[row] = moved_id
            self.id_to_row[moved_id] = row
        self.ids.pop()
        self.count = last

    def search(
        self, query_vec: Any, k: int, memory_type: str | None = None,
    ) -> list[tuple[str, float]]:
        """Cosine top-k via one mat-vec over the persistent matrix."""
        if not self.count or self.matrix is None:
            return []
        q = self._as_vec(query_vec)
        if q is None or q.shape[0] != self.dim:
            return []
        q_norm = float(np.linalg.norm(q))
        scores = (self.matrix[: self.count] @ q) / (
            self.norms[: self.count] * q_norm + 1e-9
        )
        if memory_type is not None:
            mask = self.types[: self.count] == memory_type
            if not mask.any():
                return []
            scores = np.where(mask, scores, -np.inf)
        k = min(k, self.count)
        if k <= 0:
            return []
        top = np.argpartition(scores, -k)[-k:]
        top = top[np.argsort(scores[top])[::-1]]
        return [
            (self.ids[i], float(scores[i]))
            for i in top
            if np.isfinite(scores[i])
        ]


def _vec_index_for(repo: Any) -> _VectorIndex:
    """Get (lazily building) the vector index attached to an item repo.

    Rebuilds when marked dirty or when the repo cache size drifted from the
    last sync (something mutated items without going through our hooks).
    """
    idx: _VectorIndex | None = getattr(repo, "_nerve_vec_index", None)
    if idx is None:
        idx = _VectorIndex()
        repo._nerve_vec_index = idx
    if idx.dirty or idx.seen_items_len != len(repo.items):
        idx.build(repo.items)
    return idx


def _vec_index_note(repo: Any) -> _VectorIndex | None:
    """Return the index for mutation hooks (no build) — None if not built."""
    return getattr(repo, "_nerve_vec_index", None)


def _log_audit_failure(future: Any) -> None:
    """Done-callback for cross-loop audit writes — log, never raise."""
    try:
        exc = future.exception()
    except Exception:  # pragma: no cover - cancelled
        return
    if exc is not None:
        logger.warning("Audit log failed: %s", exc)


def _content_hash_reinforce(
    repo: Any,
    *,
    resource_id: str,
    memory_type: Any,
    summary: str,
    embedding: Any,
    user_data: dict[str, Any],
) -> Any:
    """Index-sargable port of ``SQLiteMemoryItemRepo.create_item_reinforce``.

    Line-for-line copy of memu-py 1.4.0's implementation with ONE change: the
    content-hash dedup predicate is rendered as a *literal* SQL expression
    (``literal_column``) instead of ``func.json_extract(col, path)``.
    SQLAlchemy compiles the latter with the JSON path as a bound parameter
    (``json_extract(extra, ?)``), and SQLite never matches a parameterized
    expression against an expression index, so the lookup degrades to a full
    table scan of the items table. On a multi-GB corpus with a cold page
    cache one scan is minutes-to-hours of serial 4 KiB reads — and because
    the memorize pipeline is serialized on the memU loop thread and the scan
    is synchronous (uncancellable mid-statement), it wedges every memorize
    call behind it until it finishes (2026-08-07 incident: ~90 min per
    lookup on a 26 GB / 728K-item corpus, every memorize timing out).

    With the literal expression the lookup is an index seek on
    ``ix_<table>_content_hash`` (created by
    :meth:`MemUBridge._ensure_sqlite_indexes`). The *value* being compared
    stays a bound parameter — only the indexed expression must be literal.
    """
    from sqlalchemy import literal_column
    from sqlmodel import select as _sel

    from memu.database.models import MemoryItem, compute_content_hash

    content_hash = compute_content_hash(summary, memory_type)

    with repo._sessions.session() as session:
        # Check for existing item with same hash in same scope (deduplication).
        # Literal JSON path — required for the expression index to apply.
        content_hash_col = literal_column("json_extract(extra, '$.content_hash')")
        filters = [content_hash_col == content_hash]
        filters.extend(repo._build_filters(repo._memory_item_model, user_data))

        existing = session.exec(_sel(repo._memory_item_model).where(*filters)).first()

        if existing:
            # Reinforce existing memory instead of creating duplicate
            current_extra = existing.extra or {}
            current_count = current_extra.get("reinforcement_count", 1)
            existing.extra = {
                **current_extra,
                "reinforcement_count": current_count + 1,
                "last_reinforced_at": repo._now().isoformat(),
            }
            existing.updated_at = repo._now()
            session.add(existing)
            session.commit()
            session.refresh(existing)

            item = MemoryItem(
                id=existing.id,
                resource_id=existing.resource_id,
                memory_type=existing.memory_type,
                summary=existing.summary,
                embedding=repo._normalize_embedding(existing.embedding_json),
                created_at=existing.created_at,
                updated_at=existing.updated_at,
                extra=existing.extra,
                **repo._scope_kwargs_from(existing),
            )
            repo.items[existing.id] = item
            return item

        # Create new item with salience tracking in extra
        now = repo._now()
        item_extra = user_data.pop("extra", {}) if "extra" in user_data else {}
        item_extra.update({
            "content_hash": content_hash,
            "reinforcement_count": 1,
            "last_reinforced_at": now.isoformat(),
        })

        row = repo._memory_item_model(
            resource_id=resource_id,
            memory_type=memory_type,
            summary=summary,
            embedding_json=repo._prepare_embedding(embedding),
            extra=item_extra,
            created_at=now,
            updated_at=now,
            **user_data,
        )

        session.add(row)
        session.commit()
        session.refresh(row)

    item = MemoryItem(
        id=row.id,
        resource_id=row.resource_id,
        memory_type=row.memory_type,
        summary=row.summary,
        embedding=embedding,
        created_at=row.created_at,
        updated_at=row.updated_at,
        extra=row.extra,
        **repo._scope_kwargs_from(row),
    )
    repo.items[row.id] = item
    return item


class _AnthropicLLMClient:
    """memU chat client on the Anthropic Messages API.

    memU's MemoryService expects LLM clients with .chat(), .summarize(), and
    attribute-level .chat_model / .embed_model. Its own OpenAISDKClient sends
    Claude models to an OpenAI-compatible ``/chat/completions``, which Bedrock
    does not serve and where a gateway that translates to Messages cannot
    place cache breakpoints. This adapter sends memU's calls to
    ``/v1/messages`` instead, through ``client``: an ``AsyncAnthropic`` or
    ``AsyncAnthropicBedrock`` from :meth:`NerveConfig.create_async_anthropic_client`.
    """

    def __init__(self, *, chat_model: str, client: Any):
        self._client = client
        self.chat_model = chat_model
        self.embed_model = ""  # embeddings use the OpenAI embedding profile

    async def chat(
        self,
        prompt: str,
        *,
        max_tokens: int | None = None,
        system_prompt: str | None = None,
        temperature: Any = None,
    ) -> tuple[str, Any]:
        """Send ``prompt`` and return its text and the response.

        memU gives a ``temperature``. It is not sent: the Anthropic SDK has
        no sampling parameters, and API version 2026-10-21 rejects them.

        The system prompt is the part that repeats across calls, so it ends
        with a cache breakpoint. A prompt shorter than the model's cache
        minimum is not cached and costs nothing extra.
        """
        kwargs: dict[str, Any] = {
            "model": self.chat_model,
            "messages": [{"role": "user", "content": prompt}],
            "max_tokens": max_tokens or 4096,
        }
        if system_prompt:
            kwargs["system"] = [{
                "type": "text",
                "text": system_prompt,
                "cache_control": {"type": "ephemeral"},
            }]
        # Tag the OTEL spans emitted by AnthropicInstrumentor so memU calls
        # are filterable in Langfuse separately from the agent loop. No-op
        # when Langfuse is disabled.
        with lf_attrs(tags=["component:memu", f"model:{self.chat_model}"]):
            response = await self._client.messages.create(**kwargs)
        return response_text(response), response

    async def summarize(
        self,
        text: str,
        *,
        max_tokens: int | None = None,
        system_prompt: str | None = None,
    ) -> tuple[str, Any]:
        prompt = system_prompt or "Summarize the text in one short paragraph."
        with lf_attrs(tags=["component:memu", "purpose:summarize"]):
            return await self.chat(text, max_tokens=max_tokens, system_prompt=prompt)

    async def embed(self, inputs: list[str]) -> tuple[list[list[float]], None]:
        raise NotImplementedError("the memU chat client does not embed — use the OpenAI embedding profile")

    async def close(self) -> None:
        """Close the underlying httpx transport."""
        try:
            await self._client.close()
        except Exception:
            pass


def _local_embed_threads() -> int:
    """ONNX threads for the local embedder: half the CPUs, at most 8.

    Measured on 14 Apple cores with bge-small (batches of 16, sorted by
    length): 2 threads 118 texts/s, 4 225/s, 6 318/s, 8 398/s; 14 threads
    with batches of 64 was slower than 4. Half the CPUs leaves room for the
    agent sessions sharing the machine.
    """
    import os

    return max(1, min(8, (os.cpu_count() or 2) // 2))


class _LocalEmbeddingClient:
    """memU embedding client backed by fastembed: ONNX inside this process,
    no API key, and no memory text leaves the machine (``memory.embedder:
    local``).

    memU asks its embedding profile's client for ``embed(inputs) ->
    list[list[float]]``; Nerve puts this client in that profile's slot right
    after memU starts, as it does with the Bedrock chat clients. The model is
    loaded on the first embed: the first load downloads it into
    ``~/.nerve/models/fastembed`` (65 MB for bge-small) and later loads read
    it from there.

    Inputs are embedded shortest first in batches of 4: padding then costs
    least, and the ONNX arena, which keeps its high-water mark, stays small.
    Measured with bge-small on 5.8K memories: batches of 4 run at 333
    texts/s and grow the process by 28 MB over the loaded model (~170 MB);
    16 run at 363/s and grow it by 102 MB; 64 by ~400 MB. Vectors are scaled
    to length 1; an empty input gets a zero vector, so it never matches.
    Calls are serialized: the model is fast, and one at a time keeps memory
    flat.
    """

    _BATCH_SIZE = 4

    def __init__(self, *, model_id: str, dim: int, cache_dir: str, threads: int | None = None) -> None:
        self.embed_model = model_id
        self.chat_model = ""
        self.dim = dim
        self._cache_dir = cache_dir
        self._threads = threads or _local_embed_threads()
        self._model: Any = None
        self._lock = threading.Lock()

    def _load(self) -> Any:
        if self._model is None:
            from fastembed import TextEmbedding

            t0 = time.monotonic()
            Path(self._cache_dir).mkdir(parents=True, exist_ok=True)
            self._model = TextEmbedding(
                model_name=self.embed_model, cache_dir=self._cache_dir, threads=self._threads,
            )
            logger.info(
                "Local embedder %s loaded in %.1fs (%d threads)",
                self.embed_model, time.monotonic() - t0, self._threads,
            )
        return self._model

    def embed_array_sync(self, inputs: list[str]) -> np.ndarray:
        """Embed ``inputs`` in order into one ``(len, dim)`` float32 matrix
        (blocking; call off the event loop). No per-number Python objects,
        which is what keeps a bulk pass's memory flat."""
        out = np.zeros((len(inputs), self.dim), dtype=np.float32)
        live = sorted(
            (i for i, text in enumerate(inputs) if text and text.strip()),
            key=lambda i: len(inputs[i]),
        )
        if not live:
            return out
        with self._lock:
            model = self._load()
            vectors = model.embed([inputs[i] for i in live], batch_size=self._BATCH_SIZE)
            for i, vec in zip(live, vectors, strict=True):
                out[i] = vec
        norms = np.linalg.norm(out, axis=1, keepdims=True)
        norms[norms == 0] = 1.0
        out /= norms
        return out

    def embed_sync(self, inputs: list[str]) -> list[list[float]]:
        """Embed ``inputs`` in order, as memU's clients return them."""
        return self.embed_array_sync(inputs).tolist()

    async def embed(self, inputs: list[str]) -> list[list[float]]:
        return await asyncio.to_thread(self.embed_sync, list(inputs))

    async def embed_array(self, inputs: list[str]) -> np.ndarray:
        return await asyncio.to_thread(self.embed_array_sync, list(inputs))

    async def chat(self, *args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError("the local embedding client only embeds")

    async def summarize(self, *args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError("the local embedding client only embeds")

    async def close(self) -> None:
        return None


# ---------------------------------------------------------------------------
# Hybrid recall (vector + keyword) — used whenever an embedder is configured
# ---------------------------------------------------------------------------

# Candidates each search leg contributes before the lists are fused.
_HYBRID_CANDIDATES = 50
# Reciprocal rank fusion constant: a hit's leg score is 1 / (k + rank).
_RRF_K = 60
# The FTS5 table Nerve keeps beside memU's items table (triggers keep it in
# step; see MemUBridge._ensure_fts_index).
_FTS_TABLE = "memu_items_fts"
# Words too common to help a keyword search, plus generic verbs a question
# carries ("what makes …", "how do I use …"): BM25 rates a rare-ish verb
# like "makes" as informative and pulls in rows that merely share it.
_FTS_STOPWORDS = frozenset(
    "a an and are as at be but by can did do does for from had has have how i if in into is it its "
    "me my no not of on or our she so that the their them then there these they this to was we were "
    "what when where which who why will with you your about after all also any been before being "
    "could just more most other over should some such than too very would "
    "make makes made get gets got use uses used want wants need needs like likes know think say said "
    "tell told thing things way much many".split()
)
_FTS_MAX_TERMS = 24

# How memU's extraction names the user ("The user's name is Alice", "The user
# is named Alice Smith"); recall learns the name from these rows.
_USER_NAME_RE = re.compile(
    r"\bThe user(?:'s (?:first |full )?name is| is (?:named|called)| goes by)\s+"
    r"([A-Z][\w-]+(?:\s+[A-Z][\w-]+)?)",
)


def _fts_match_expr(query: str, drop: frozenset[str] | set[str] = frozenset()) -> str:
    """An FTS5 ``MATCH`` expression for free text: each word quoted (so
    ``#4100``, ``a:b`` or a stray quote cannot break the syntax), common
    words and the words in ``drop`` left out, joined with ``OR`` so BM25 ranks
    rows by how many and how rare the matched words are. Empty when nothing
    searchable is left."""
    terms: list[str] = []
    for word in re.findall(r"\w+", query.lower()):
        if len(word) < 2 or word in _FTS_STOPWORDS or word in drop or word in terms:
            continue
        terms.append(word)
        if len(terms) >= _FTS_MAX_TERMS:
            break
    return " OR ".join(f'"{t}"' for t in terms)


def _learn_user_name_terms(summaries: Any) -> frozenset[str]:
    """The words of the user's name, lowercased, from rows that state it
    (``_USER_NAME_RE``); a name must be stated twice to count."""
    counts: dict[str, int] = {}
    for summary in summaries:
        if not summary or "The user" not in summary:
            continue
        for match in _USER_NAME_RE.finditer(summary):
            counts[match.group(1)] = counts.get(match.group(1), 0) + 1
    terms: set[str] = set()
    for name, n in counts.items():
        if n >= 2:
            terms.update(word.lower() for word in name.split())
    return frozenset(terms)


def _as_the_user(query: str, name_terms: frozenset[str] | set[str]) -> str:
    """``query`` with the user's name written as memU writes it ("the
    user"): "what makes Alice angry" → "what makes the user angry". The same
    string when the query does not name the user."""
    if not name_terms:
        return query
    alternation = "|".join(sorted((re.escape(t) for t in name_terms), key=len, reverse=True))
    pattern = re.compile(rf"\b(?:{alternation})(?:\s+(?:{alternation}))*('s)?\b", re.IGNORECASE)
    return pattern.sub(lambda m: "the user" + (m.group(1) or ""), query)


def _parse_iso(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def _fuse_recall_hits(
    legs: list[list[str]],
    items: dict[str, Any],
    *,
    now: datetime | None = None,
) -> list[tuple[str, float]]:
    """Merge ranked candidate lists (item ids, best first) into one ranking.

    Reciprocal rank fusion (each list adds ``1 / (_RRF_K + rank)``), so a
    row found by several legs beats one found by one, and no leg's raw
    scores need to be comparable. Then two mild tie-breakers from memU's own
    salience: a fact stated again (``reinforcement_count``) gains up to
    ~25 %, and a fresh one up to ~33 % over a years-old one (half-life 90
    days, never below 0.75), so stale snapshots sink without old facts
    vanishing. Returns ``(item_id, score)`` best first; ids missing from
    ``items`` are dropped.
    """
    import math

    now = now or datetime.now(timezone.utc)
    scores: dict[str, float] = {}
    for leg in legs:
        for rank, item_id in enumerate(leg):
            scores[item_id] = scores.get(item_id, 0.0) + 1.0 / (_RRF_K + rank + 1)

    fused: list[tuple[str, float]] = []
    for item_id, score in scores.items():
        item = items.get(item_id)
        if item is None:
            continue
        extra = getattr(item, "extra", None) or {}
        try:
            reinforced = max(1, int(extra.get("reinforcement_count", 1) or 1))
        except (TypeError, ValueError):
            reinforced = 1
        score *= 1.0 + min(0.25, 0.1 * math.log(reinforced))
        stamp = (
            _parse_iso(extra.get("last_reinforced_at"))
            or _parse_iso(getattr(item, "updated_at", None))
            or _parse_iso(getattr(item, "created_at", None))
        )
        if stamp is not None:
            age_days = max(0.0, (now - stamp).total_seconds() / 86400.0)
            score *= 0.75 + 0.25 * (0.5 ** (age_days / 90.0))
        fused.append((item_id, score))
    fused.sort(key=lambda pair: pair[1], reverse=True)
    return fused


# ---------------------------------------------------------------------------
# No-LLM writes (memory.extraction: none)
# ---------------------------------------------------------------------------

# Memory types of stored text that is not a fact: transcript chunks and
# workspace-file chunks. Recall finds them (labelled, a few per answer);
# the date and maintenance listings and the web UI's fact lists leave them out.
CHUNK_MEMORY_TYPES: tuple[str, ...] = ("conversation", "document")
FACT_MEMORY_TYPES: frozenset[str] = frozenset({"profile", "event", "knowledge", "behavior"})
# Chunk size: about a screen of transcript, ~400 tokens, well inside the
# local model's 512-token window; neighbouring pieces of one long message
# overlap so a sentence cut at the border is whole in one of them.
_CHUNK_CHARS = 1500
_CHUNK_OVERLAP = 200
# At most this share of a recall answer is chunks, so facts are not crowded out.
_CHUNK_SHARE = 0.3


class _RefusingLLMClient:
    """Fills memU's chat profiles when ``memory.extraction`` is ``none``: any
    call raises, so a code path that still reaches for a model fails loudly
    (and in tests) instead of quietly sending memory text out."""

    def __init__(self, profile: str) -> None:
        self.profile = profile
        self.chat_model = ""
        self.embed_model = ""

    def _refuse(self) -> RuntimeError:
        return RuntimeError(
            f"memory.extraction is 'none': memU may not call a language model (profile {self.profile!r})"
        )

    async def chat(self, *args: Any, **kwargs: Any) -> Any:
        raise self._refuse()

    async def summarize(self, *args: Any, **kwargs: Any) -> Any:
        raise self._refuse()

    async def embed(self, *args: Any, **kwargs: Any) -> Any:
        raise self._refuse()

    async def close(self) -> None:
        return None


def _split_long(text: str, size: int = _CHUNK_CHARS, overlap: int = _CHUNK_OVERLAP) -> list[str]:
    """``text`` in pieces of at most ``size`` characters, cut at whitespace
    where possible, each overlapping the previous by about ``overlap``."""
    text = text.strip()
    if len(text) <= size:
        return [text] if text else []
    pieces: list[str] = []
    start = 0
    while start < len(text):
        end = min(len(text), start + size)
        if end < len(text):
            cut = text.rfind(" ", start + size // 2, end)
            if cut > start:
                end = cut
        pieces.append(text[start:end].strip())
        if end >= len(text):
            break
        start = max(end - overlap, start + 1)
    return [p for p in pieces if p]


def _chunk_conversation(entries: list[dict[str, str]]) -> list[tuple[str, str | None]]:
    """A transcript as ``(chunk text, created_at of its first message)``:
    consecutive messages packed into chunks of about ``_CHUNK_CHARS``, each
    line ``role: content``; a message too long for one chunk is split."""
    chunks: list[tuple[str, str | None]] = []
    lines: list[str] = []
    size = 0
    first_ts: str | None = None
    for entry in entries:
        content = (entry.get("content") or "").strip()
        if not content:
            continue
        for piece in _split_long(f"{entry.get('role', 'unknown')}: {content}"):
            if lines and size + len(piece) + 1 > _CHUNK_CHARS:
                chunks.append(("\n".join(lines), first_ts))
                lines, size, first_ts = [], 0, None
            if not lines:
                first_ts = entry.get("created_at")
            lines.append(piece)
            size += len(piece) + 1
    if lines:
        chunks.append(("\n".join(lines), first_ts))
    return chunks


def _chunk_document(text: str) -> list[str]:
    """A file's text in chunks of about ``_CHUNK_CHARS``, cut at blank lines
    where possible."""
    chunks: list[str] = []
    buf: list[str] = []
    size = 0
    for para in re.split(r"\n\s*\n", text):
        for piece in _split_long(para):
            if buf and size + len(piece) + 2 > _CHUNK_CHARS:
                chunks.append("\n\n".join(buf))
                buf, size = [], 0
            buf.append(piece)
            size += len(piece) + 2
    if buf:
        chunks.append("\n\n".join(buf))
    return chunks


_MONTH_NUMBERS: dict[str, int] = {
    name: number
    for number, names in enumerate(
        (("jan", "january"), ("feb", "february"), ("mar", "march"), ("apr", "april"),
         ("may",), ("jun", "june"), ("jul", "july"), ("aug", "august"),
         ("sep", "sept", "september"), ("oct", "october"), ("nov", "november"),
         ("dec", "december")),
        start=1,
    )
    for name in names
}
_MONTH_ALT = "|".join(sorted(_MONTH_NUMBERS, key=len, reverse=True))
_ISO_DATE_RE = re.compile(r"\b(20\d{2})-(\d{2})-(\d{2})\b")
_MONTH_DAY_RE = re.compile(
    rf"\b({_MONTH_ALT})\.?\s+(\d{{1,2}})(?:st|nd|rd|th)?\b(?:,?\s+(20\d{{2}}))?", re.IGNORECASE,
)
_DAY_MONTH_RE = re.compile(
    rf"\b(\d{{1,2}})(?:st|nd|rd|th)?\s+({_MONTH_ALT})\b\.?(?:,?\s+(20\d{{2}}))?", re.IGNORECASE,
)


def _parse_event_date(text: str, reference: datetime) -> str | None:
    """The date an event happened, from its own words: the first ISO date,
    "November 3, 2026", "Nov 3", "3 November", or "today"/"yesterday"
    (relative to ``reference``). A date without a year takes
    ``reference``'s, or the year before when that would put it in the
    future. ``YYYY-MM-DD``, or None when the text names no date."""
    from datetime import date as _date

    found: list[tuple[int, _date]] = []
    for match in _ISO_DATE_RE.finditer(text):
        try:
            found.append((match.start(), _date(int(match[1]), int(match[2]), int(match[3]))))
        except ValueError:
            pass
    for regex, month_group, day_group in ((_MONTH_DAY_RE, 1, 2), (_DAY_MONTH_RE, 2, 1)):
        for match in regex.finditer(text):
            month = _MONTH_NUMBERS[match[month_group].lower()]
            year = int(match[3]) if match[3] else reference.year
            try:
                day = _date(year, month, int(match[day_group]))
            except ValueError:
                continue
            if not match[3] and day > reference.date() + timedelta(days=1):
                try:
                    day = day.replace(year=year - 1)
                except ValueError:
                    continue
            found.append((match.start(), day))
    for match in re.finditer(r"\b(today|yesterday)\b", text, re.IGNORECASE):
        offset = 0 if match[1].lower() == "today" else 1
        found.append((match.start(), reference.date() - timedelta(days=offset)))
    if not found:
        return None
    return min(found, key=lambda pair: pair[0])[1].isoformat()


_SESSION_FILE_RE = re.compile(r"session-(?P<sid>.+)-(?P<ts>\d{9,})\.json$")


def _session_of_url(url: str | None) -> str:
    """The session id in a conversation file's name, or ""."""
    match = _SESSION_FILE_RE.search(url or "")
    return match["sid"] if match else ""


# ---------------------------------------------------------------------------
# Custom event extraction prompt blocks
# ---------------------------------------------------------------------------
# Override the "rules" and "examples" blocks for the event memory type so the
# extraction LLM always includes temporal context in event content and correctly
# frames future events as "on [conversation date], user planned X for [future date]".

_EVENT_CUSTOM_RULES = """
# Rules
## General requirements (must satisfy all)
- Use "user" to refer to the user consistently.
- Each memory item must be complete and self-contained, written as a declarative descriptive sentence.
- Each memory item must express one single complete piece of information and be understandable without context.
- Similar/redundant items must be merged into one, and assigned to only one category.
- Each memory item must be < 50 words worth of length (keep it concise but include relevant details).
- Focus on specific events that happened at a particular time or period.
- Include relevant details such as time, location, and participants where available.
Important: Extract only events directly stated or confirmed by the user. No guesses, no suggestions, and no content introduced only by the assistant.
Important: Accurately reflect whether the subject is the user or someone around the user.

## Special rules for Event Information
- Behavioral patterns, habits, preferences, or factual knowledge are forbidden in Event Information.
- Focus on concrete happenings, activities, and experiences.
- Do not extract content that was obtained only through the model's follow-up questions unless the user shows strong proactive intent.

## Date and time requirements (CRITICAL)
- EVERY event memory item MUST include a date or time period.
- Conversation messages include timestamps (e.g., [0] 2026-02-27T10:30:00 [user]: ...). Use them to resolve relative dates to absolute ones.
- Convert relative references: "next weekend" -> actual dates, "yesterday" -> actual date, "last month" -> actual month/year.
- For FUTURE events (things that haven't happened yet), frame them as planning/scheduling that happened on the conversation date:
  BAD:  "The user has a dentist appointment on March 15, 2026"
  GOOD: "On February 10, 2026, the user scheduled a dentist appointment for March 15, 2026"
- For PAST events, include the actual date when the event happened:
  GOOD: "The user went hiking at a nature park on February 5, 2026"
- For past events without a clear date, include the best approximation ("in early 2026", "in 2022").
- An event without any date or time reference is INCOMPLETE. Always include temporal context.

## Forbidden content
- Knowledge Q&A without a clear user event.
- Trivial daily activities unless significant (e.g., routine meals, commuting).
- Temporary, ephemeral situations that lack meaningful significance.
- Turns where the user did not respond and only the assistant spoke.
- Illegal / harmful sensitive topics (violence, politics, drugs, etc.).
- Private financial accounts, IDs, addresses, military/defense/government job details, precise street addresses—unless explicitly requested by the user (still avoid if not necessary).
- Any content mentioned only by the assistant and not explicitly confirmed by the user.

## Review & validation rules
- Merge similar items: keep only one and assign a single category.
- Resolve conflicts: keep the latest / most certain item.
- Final check: every item must have a date reference and comply with all rules.
"""

_EVENT_CUSTOM_EXAMPLES = """
# Examples (Input / Output / Explanation)
Example 1: Event Information Extraction
## Input
[0] 2026-02-20T14:00:00 [user]: Hi, are you busy? I just got off work and I'm going to the supermarket to buy some groceries.
[1] 2026-02-20T14:01:00 [assistant]: Not busy. Are you cooking for yourself?
[2] 2026-02-20T14:02:00 [user]: Yes. It's healthier. I work as a product manager in an internet company. I'm 30 this year. After work I like experimenting with cooking, I often figure out dishes by myself.
[3] 2026-02-20T14:03:00 [assistant]: Being a PM is tough. You're so disciplined to cook at 30!
[4] 2026-02-20T14:04:00 [user]: It's fine. Cooking relaxes me. It's better than takeout. Also I'm traveling next weekend. And last Saturday I went to a great concert downtown.
[5] 2026-02-20T14:05:00 [assistant]: Nice! How was the concert?
[6] 2026-02-20T14:06:00 [user]: Amazing. It was a jazz band at the Blue Note. I haven't started packing for the trip yet though.
## Output
<item>
    <memory>
        <content>On February 20, 2026, the user mentioned planning a trip on February 28 - March 1, 2026 and hasn't started packing yet</content>
        <categories>
            <category>Travel</category>
        </categories>
    </memory>
    <memory>
        <content>The user attended a jazz concert at the Blue Note downtown on February 15, 2026</content>
        <categories>
            <category>Conversations</category>
        </categories>
    </memory>
</item>
## Explanation
- The travel plan is a FUTURE event: framed as "On [conversation date], the user mentioned planning..." with the resolved date (next weekend = Feb 28).
- The concert is a PAST event: "last Saturday" resolved to Feb 15 using conversation timestamp (Feb 20).
- "next weekend" and "last Saturday" are resolved to absolute dates using the conversation timestamp.
- User's job, age, and cooking habits are stable traits, not events — excluded.
- Only events explicitly stated by the user are extracted.
"""


# ---------------------------------------------------------------------------
# Custom knowledge extraction prompt blocks
# ---------------------------------------------------------------------------
# Override extraction rules to prevent storing generic programming/CS knowledge
# that any LLM already knows. Only project-specific, environment-specific,
# or non-obvious gotcha knowledge should be persisted.

_KNOWLEDGE_CUSTOM_RULES = """
# Rules
## General requirements (must satisfy all)
- Each memory item must be complete and self-contained, written as a declarative descriptive sentence.
- Each memory item must express one single complete piece of information and be understandable without context.
- Similar/redundant items must be merged into one, and assigned to only one category.
- Each memory item must be < 50 words worth of length (keep it concise but include relevant details).
- Focus on factual knowledge, concepts, definitions, and explanations.
Important: Extract only knowledge directly stated or discussed in the conversation. No guesses or unsupported extensions.

## Special rules for Knowledge Information
- Personal opinions, subjective preferences, or personal experiences are forbidden in Knowledge Information.
- User-specific traits, events, or behaviors are not knowledge items.

## CRITICAL: Relevance filter
The goal is to filter out TEXTBOOK knowledge — things you'd find in documentation, tutorials, or Stack Overflow. We want to KEEP anything tied to the user's specific work, projects, or environment.

MUST NOT extract (textbook/generic knowledge):
- Programming language features, syntax, or standard library behavior (e.g., how decorators work, json.dumps behavior, async/await)
- Common CS concepts (hashing, caching, serialization, data structures, algorithms)
- Well-known framework/library behavior (React hooks, FastAPI routing, SQLAlchemy sessions, Pydantic validation)
- Standard DevOps/infrastructure facts (Docker networking, Linux permissions, nginx config, OOM killer behavior)
- Common error patterns and their standard fixes (numpy truthiness checks, GIL limitations)
- Widely documented API behavior of popular libraries

SHOULD extract (project-specific or user-specific knowledge):
- Architecture decisions or conventions specific to the user's projects
- Non-obvious gotchas discovered in the user's environment or toolchain
- Custom tool behavior, internal API quirks, or undocumented behavior the user discovered
- How two systems interact in the user's specific setup
- Configuration or deployment details unique to the user's infrastructure
- Work-related findings: CI/CD issues, bug reports, test failures, monitoring data tied to the user's projects
- Domain-specific data the user tracks or works with (issue trackers, project status, team findings)
- Summaries of project-specific technical investigations or root cause analyses

The test: "Could you find this in public documentation or a textbook?" If YES → skip. If NO (it's specific to this user's work) → extract.

## Forbidden content
- Textbook programming/CS/DevOps knowledge found in standard documentation
- Opinions or subjective statements without factual basis
- Personal experiences or events (these belong to event type)
- User preferences or behavioral patterns (these belong to profile/behavior type)
- Illegal / harmful sensitive topics

## Review & validation rules
- Merge similar items: keep only one and assign a single category.
- Resolve conflicts: keep the latest / most certain item.
- Final check: every item must pass the relevance filter above.
- If no items pass the filter, return an empty result.
"""

_KNOWLEDGE_CUSTOM_EXAMPLES = """
# Examples (Input / Output / Explanation)
Example 1: Filtering generic vs. project-specific knowledge
## Input
[0] 2026-03-01T10:00:00 [user]: I need to hash passwords in my Flask app. Should I use bcrypt?
[1] 2026-03-01T10:01:00 [assistant]: Yes, bcrypt is the standard choice for password hashing.
[2] 2026-03-01T10:02:00 [user]: Got it. Also, I found that our staging deployment has a weird issue where WebSocket connections drop after exactly 60 seconds. Turns out the load balancer has an idle timeout we need to override.
[3] 2026-03-01T10:03:00 [assistant]: That's a common issue with cloud LBs. You can work around it by sending periodic ping frames.
[4] 2026-03-01T10:04:00 [user]: Yeah, we already do that in ws_manager.py's keep_alive() method. Also, json.dumps doesn't handle numpy arrays, so we have to call .tolist() first.
## Output
<item>
    <memory>
        <content>Staging WebSocket connections drop after 60 seconds due to load balancer idle timeout; requires periodic ping frames to keep connections alive</content>
        <categories>
            <category>Infrastructure</category>
        </categories>
    </memory>
    <memory>
        <content>ws_manager.py's keep_alive() method sends periodic WebSocket pings to prevent load balancer idle timeout disconnections</content>
        <categories>
            <category>Infrastructure</category>
        </categories>
    </memory>
</item>
## Explanation
- "bcrypt is for password hashing" — general CS knowledge, any developer knows this. NOT extracted.
- "json.dumps doesn't handle numpy" — standard Python knowledge, well documented. NOT extracted.
- WebSocket drop on staging — non-obvious, environment-specific gotcha. EXTRACTED.
- ws_manager.py keep_alive workaround — project-specific architecture knowledge. EXTRACTED.

Example 2: Work-specific data SHOULD be extracted
## Input
[0] 2026-03-12T09:00:00 [assistant]: CI found 3 new issues: #101 Widget alignment broken on mobile (Mar 11), #102 Timeout in CSV export endpoint (Mar 11), #103 Missing NOT NULL constraint on orders table (Mar 10). Also 2 integration tests consistently failing on the nightly pipeline.
## Output
<item>
    <memory>
        <content>CI tracked issues as of March 12, 2026: #101 Widget alignment broken on mobile, #102 Timeout in CSV export endpoint, #103 Missing NOT NULL constraint on orders table, plus 2 consistently failing integration tests on nightly pipeline</content>
        <categories>
            <category>Work</category>
        </categories>
    </memory>
</item>
## Explanation
These are specific CI findings from the user's project — issue numbers, error descriptions, and test status. This is NOT generic knowledge; it's project-specific monitoring data. EXTRACTED.

Example 3: Empty result when only generic knowledge discussed
## Input
[0] 2026-03-05T14:00:00 [user]: Can you explain how Python's GIL works?
[1] 2026-03-05T14:01:00 [assistant]: The GIL is a mutex that allows only one thread to execute Python bytecodes at a time...
[2] 2026-03-05T14:03:00 [user]: And asyncio vs threading?
[3] 2026-03-05T14:04:00 [assistant]: asyncio uses cooperative multitasking via coroutines on a single thread...
## Output
<item>
</item>
## Explanation
Python GIL and asyncio vs threading are textbook CS knowledge. Nothing project-specific was discussed. Empty result is correct here.
"""


# ---------------------------------------------------------------------------
# Metrics
# ---------------------------------------------------------------------------

@dataclass
class _InFlightOp:
    op_id: int
    operation: str
    description: str
    started_at: float  # time.monotonic()


@dataclass
class MemUOpStats:
    call_count: int = 0
    error_count: int = 0
    total_duration_s: float = 0.0
    last_duration_s: float = 0.0
    last_error: str = ""
    last_success_at: str | None = None


@dataclass
class MemUMetrics:
    initialized_at: str = ""
    service_available: bool = False

    ops: dict[str, MemUOpStats] = field(default_factory=lambda: {
        "memorize_conversation": MemUOpStats(),
        "memorize_file": MemUOpStats(),
        "recall": MemUOpStats(),
        "reindex_file": MemUOpStats(),
    })

    _op_counter: int = 0
    in_flight: dict[int, _InFlightOp] = field(default_factory=dict)

    def begin_op(self, operation: str, description: str) -> int:
        self._op_counter += 1
        self.in_flight[self._op_counter] = _InFlightOp(
            op_id=self._op_counter,
            operation=operation,
            description=description,
            started_at=time.monotonic(),
        )
        return self._op_counter

    def end_op(self, op_id: int, *, success: bool, error: str = "") -> None:
        inflight = self.in_flight.pop(op_id, None)
        if inflight is None:
            return
        duration = time.monotonic() - inflight.started_at
        stats = self.ops.get(inflight.operation)
        if stats is None:
            return
        stats.call_count += 1
        stats.total_duration_s += duration
        stats.last_duration_s = duration
        if success:
            stats.last_success_at = datetime.now(timezone.utc).isoformat()
        else:
            stats.error_count += 1
            stats.last_error = error[:200]

    def to_dict(self) -> dict:
        now_mono = time.monotonic()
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
                {
                    "operation": op.operation,
                    "description": op.description,
                    "elapsed_s": round(now_mono - op.started_at, 1),
                }
                for op in self.in_flight.values()
            ],
        }


class MemUBridge:
    """Bridge to memU memory service with SQLite persistence."""

    # Dedicated thread pool for blocking operations (SQLite + sync API calls)
    # so they can never starve the default asyncio thread pool and freeze
    # the event loop.
    _blocking_pool = ThreadPoolExecutor(max_workers=4, thread_name_prefix="memu-blocking")

    def __init__(self, config: NerveConfig, audit_db: Any = None):
        self.config = config
        self._service = None
        self._available = False
        self._metrics = MemUMetrics()
        self._audit_db = audit_db
        # Debounce tracking for file re-indexing (path -> asyncio.Task)
        self._reindex_tasks: dict[str, asyncio.Task] = {}
        self._anthropic_client: Any | None = None  # Lazy sync Anthropic
        # Where vectors come from: "local" (fastembed), "openai" or "none".
        self._embedder_kind = config.memory.embedder_kind(config.embedding_api_key)
        # memory.extraction: none — no model call anywhere in memory: facts
        # are stored as written, conversations and files as embedded chunks.
        self._verbatim = config.memory.extraction == "none"
        self._local_embedder: _LocalEmbeddingClient | None = None
        # Progress of the background pass that embeds rows stored without a
        # vector (shown under ``embedder`` in the health snapshot).
        self._embed_backfill: dict[str, Any] = {"state": "idle"}
        self._embed_backfill_task: asyncio.Task | None = None
        # The user's name words recall reads as "the user" (learned lazily).
        self._user_name_terms: frozenset[str] | None = None
        self._user_name_terms_rows = -1
        # Dedicated event loop (own thread) that runs ALL memU service
        # coroutines.  memU's async pipeline steps call synchronous
        # SQLite/numpy work inline; isolating the whole service on its own
        # loop keeps those blocking calls off the main event loop.
        self._memu_loop: asyncio.AbstractEventLoop | None = None
        self._memu_thread: threading.Thread | None = None
        # Main loop handle — captured in initialize() so audit writes
        # (aiosqlite, bound to the main loop) can be routed back to it
        # when triggered from the memU loop.
        self._main_loop: asyncio.AbstractEventLoop | None = None

    # ------------------------------------------------------------------
    # Dedicated memU event loop
    # ------------------------------------------------------------------

    def _start_memu_loop(self) -> None:
        """Spawn the daemon thread running the memU event loop (idempotent)."""
        if self._memu_loop is not None and not self._memu_loop.is_closed():
            return
        ready = threading.Event()

        def _run() -> None:
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
            self._memu_loop = loop
            ready.set()
            try:
                loop.run_forever()
            finally:
                # Drain pending tasks so cancellations complete cleanly.
                pending = asyncio.all_tasks(loop)
                for task in pending:
                    task.cancel()
                if pending:
                    loop.run_until_complete(
                        asyncio.gather(*pending, return_exceptions=True),
                    )
                loop.close()

        self._memu_thread = threading.Thread(
            target=_run, name="memu-loop", daemon=True,
        )
        self._memu_thread.start()
        ready.wait(timeout=10)

    async def _submit(self, coro: Coroutine) -> Any:
        """Run ``coro`` on the memU event loop and await its result.

        Falls back to awaiting inline when the memU loop isn't running
        (unit tests construct bridges without ``initialize()``) or when the
        caller is already executing ON the memU loop (re-entrant impl
        calls).  Cancelling the returned awaitable cancels the task on the
        memU loop (``run_coroutine_threadsafe`` propagates cancellation),
        so ``asyncio.wait_for`` timeouts behave exactly as before.
        """
        loop = self._memu_loop
        if loop is None or loop.is_closed():
            return await coro
        try:
            running = asyncio.get_running_loop()
        except RuntimeError:  # pragma: no cover - defensive
            running = None
        if running is loop:
            return await coro
        future = asyncio.run_coroutine_threadsafe(coro, loop)
        return await asyncio.wrap_future(future)

    async def shutdown(self) -> None:
        """Close LLM clients and stop the memU event loop thread."""
        loop = self._memu_loop
        if loop is not None and not loop.is_closed():
            try:
                await asyncio.wait_for(
                    self._submit(self._close_service_impl()), timeout=10,
                )
            except Exception as e:
                logger.debug("memU client close during shutdown: %s", e)
            loop.call_soon_threadsafe(loop.stop)
        self._memu_loop = None
        thread = self._memu_thread
        self._memu_thread = None
        if thread is not None and thread.is_alive():
            await asyncio.to_thread(thread.join, 5)
        self._available = False
        self._metrics.service_available = False

    async def _close_service_impl(self) -> None:
        """Close LLM transports + DB engine.  Runs on the memU loop."""
        if not self._service:
            return
        for profile, client in list(
            getattr(self._service, "_llm_clients", {}).items()
        ):
            try:
                if isinstance(client, _AnthropicLLMClient):
                    await client.close()
                else:
                    inner = getattr(client, "client", None)
                    http = getattr(inner, "_client", None) or getattr(
                        inner, "http_client", None,
                    )
                    if http is not None and hasattr(http, "aclose"):
                        await http.aclose()
            except Exception as e:
                logger.debug("Closing LLM client %s: %s", profile, e)
        try:
            sessions = getattr(self._service.database, "_sessions", None)
            if sessions is not None:
                sessions.close()
        except Exception as e:
            logger.debug("Closing memU DB engine: %s", e)

    async def _audit(self, action: str, target_type: str, target_id: str | None = None,
                     source: str = "bridge", details: dict | None = None) -> None:
        """Best-effort audit write.

        ``_audit_db`` is aiosqlite bound to the main event loop.  When
        called from the memU loop, schedule the write on the main loop
        instead of awaiting it here (fire-and-forget — audit is advisory).
        """
        if not self._audit_db:
            return
        coro = self._audit_db.log_audit(action, target_type, target_id, source, details)
        main_loop = self._main_loop
        try:
            running = asyncio.get_running_loop()
        except RuntimeError:  # pragma: no cover - defensive
            running = None
        if (
            main_loop is not None
            and running is not main_loop
            and not main_loop.is_closed()
        ):
            future = asyncio.run_coroutine_threadsafe(coro, main_loop)
            future.add_done_callback(_log_audit_failure)
            return
        try:
            await coro
        except Exception as e:
            logger.warning("Audit log failed: %s", e)

    # memU version these patches were written for. If the installed version
    # differs, the internal APIs we monkey-patch may have changed.
    _MEMU_PATCHED_VERSION = "1.4.0"

    @classmethod
    def _check_memu_version(cls) -> bool:
        """Verify installed memU version matches what the patches target.

        Returns True if version matches, False otherwise.  Logs a loud
        warning on mismatch so operators notice before things break.
        """
        try:
            from importlib.metadata import version as pkg_version
            installed = pkg_version("memu-py")
            if installed != cls._MEMU_PATCHED_VERSION:
                logger.warning(
                    "memU version mismatch: installed %s, patches target %s. "
                    "Monkey-patches in _patch_sqlite_bugs() may silently break. "
                    "Verify patched internals still exist before upgrading.",
                    installed, cls._MEMU_PATCHED_VERSION,
                )
                return False
            return True
        except Exception:
            logger.warning("Could not determine memU version — patches may be stale")
            return False

    @staticmethod
    def _patch_sqlite_bugs():
        """Monkey-patch memU's SQLite backend to fix bugs in memu-py 1.4.0.

        WARNING: These patches reach into memU internals and are tightly
        coupled to memu-py==1.4.0.  If you upgrade memU, verify that all
        patched symbols still exist and behave the same way.  See
        _MEMU_PATCHED_VERSION and the pin in pyproject.toml.

        Patches applied:
        1. MRO conflict: _merge_models creates type(name, (BaseModel, SQLiteXxxModel))
           but SQLiteXxxModel already inherits from BaseModel. Fix: skip merge.
        2. list[float] type error: base models have `embedding: list[float] | None`
           which leaks into SQLModel table creation. The SQLite models define
           `embedding_json` + property but the original field persists in model_fields.
           Fix: remove `embedding` from model_fields directly on the model classes.
        3. vector_search_items re-reads all embeddings from SQLite on every query.
           Fix: use in-memory cache when available.
        4. _rank_categories_by_summary re-embeds all summaries via API on every recall.
           Fix: use stored category embeddings.
        5. list_items/list_categories bypass the vector cache.
           Fix: return cache when populated and unfiltered.
        """
        try:
            from pydantic import BaseModel
            from memu.database.sqlite.models import (
                SQLiteResourceModel,
                SQLiteMemoryItemModel,
                SQLiteMemoryCategoryModel,
                _merge_models,
            )
            import memu.database.sqlite.models as sqlite_models

            # Fix 2: Remove 'embedding' field from all model classes in the
            # inheritance chain so SQLModel doesn't create a column for list[float].
            # The SQLite models use embedding_json + property instead.
            # Must remove from both model_fields AND __annotations__ because
            # Pydantic rebuilds model_fields from annotations on class creation.
            from memu.database.models import Resource, MemoryItem, MemoryCategory
            for model_cls in [
                Resource, MemoryItem, MemoryCategory,
                SQLiteResourceModel, SQLiteMemoryItemModel, SQLiteMemoryCategoryModel,
            ]:
                model_cls.model_fields.pop('embedding', None)
                if 'embedding' in getattr(model_cls, '__annotations__', {}):
                    del model_cls.__annotations__['embedding']

            # Fix 1: Patch _merge_models for MRO conflict (patch in both modules)
            def patched_merge(user_model, core_model, *, name_suffix, base_attrs):
                if user_model is BaseModel or not user_model.model_fields:
                    return type(
                        f"{core_model.__name__}{name_suffix}",
                        (core_model,),
                        base_attrs,
                    )
                return _merge_models(user_model, core_model, name_suffix=name_suffix, base_attrs=base_attrs)

            sqlite_models._merge_models = patched_merge

            # Fix 6: memu-py uses table names prefixed with "sqlite_" (e.g.
            # "sqlite_resources") which SQLite reserves for internal use.
            # Patch get_sqlite_sqlalchemy_models to rename them to "memu_*".
            # Also skip the global SQLModel.metadata.create_all() call in
            # _create_tables which can include stale registrations.
            import memu.database.sqlite.schema as schema_mod
            _original_get_models = schema_mod.get_sqlite_sqlalchemy_models

            def _patched_get_models(*, scope_model=None):
                # Clear the model cache to force rebuild with new names
                schema_mod._MODEL_CACHE.clear()

                from memu.database.sqlite.models import (
                    SQLiteResourceModel as _Res,
                    SQLiteMemoryCategoryModel as _Cat,
                    SQLiteMemoryItemModel as _Item,
                    SQLiteCategoryItemModel as _Rel,
                    build_sqlite_table_model,
                )
                from sqlalchemy import MetaData

                metadata_obj = MetaData()
                scope = scope_model or BaseModel

                resource_model = build_sqlite_table_model(scope, _Res, tablename="memu_resources", metadata=metadata_obj)
                category_model = build_sqlite_table_model(scope, _Cat, tablename="memu_memory_categories", metadata=metadata_obj)
                item_model = build_sqlite_table_model(scope, _Item, tablename="memu_memory_items", metadata=metadata_obj)
                rel_model = build_sqlite_table_model(scope, _Rel, tablename="memu_category_items", metadata=metadata_obj)

                from sqlmodel import SQLModel as _SM

                class SQLiteBase(_SM):
                    __abstract__ = True
                    metadata = metadata_obj

                from memu.database.sqlite.schema import SQLiteSQLAModels
                models = SQLiteSQLAModels(
                    Base=SQLiteBase,
                    Resource=resource_model,
                    MemoryCategory=category_model,
                    MemoryItem=item_model,
                    CategoryItem=rel_model,
                )
                schema_mod._MODEL_CACHE[scope] = models
                return models

            schema_mod.get_sqlite_sqlalchemy_models = _patched_get_models

            # Also patch the reference in sqlite.py which imported it at module level
            import memu.database.sqlite.sqlite as sqlite_store_mod
            sqlite_store_mod.get_sqlite_sqlalchemy_models = _patched_get_models

            from memu.database.sqlite.sqlite import SQLiteStore

            def _safe_create_tables(self):
                self._sqla_models.Base.metadata.create_all(self._sessions.engine)
                logger.debug("SQLite tables created/verified (scoped metadata only)")

            SQLiteStore._create_tables = _safe_create_tables

            # Fix 3: vector_search_items calls list_items() on every query,
            # re-reading and JSON-parsing all embeddings from SQLite (~2s for 3K items).
            # Worse, cosine_topk re-stacks every embedding into a brand-new
            # (n, dim) float32 matrix per call (~130 MB with 20K items).
            # Use the persistent incremental _VectorIndex instead: one
            # mat-vec per query, rows appended as items are created.
            from memu.database.sqlite.repositories.memory_item_repo import SQLiteMemoryItemRepo
            from memu.database.inmemory.vector import cosine_topk, cosine_topk_salience

            _original_vector_search = SQLiteMemoryItemRepo.vector_search_items

            def _fast_vector_search(self, query_vec, top_k, where=None, *, ranking="similarity", recency_decay_days=30.0):
                # Fast path: persistent matrix index (no filters, default ranking).
                if self.items and not where and ranking == "similarity":
                    return _vec_index_for(self).search(query_vec, top_k)

                # Use in-memory cache when it's populated and no filters applied
                if self.items and not where:
                    pool = self.items
                else:
                    pool = self.list_items(where)

                if ranking == "salience":
                    corpus = [
                        (
                            i.id, i.embedding,
                            (i.extra or {}).get("reinforcement_count", 1),
                            self._parse_datetime((i.extra or {}).get("last_reinforced_at")),
                        )
                        for i in pool.values()
                    ]
                    return cosine_topk_salience(query_vec, corpus, k=top_k, recency_decay_days=recency_decay_days)
                return cosine_topk(query_vec, [(i.id, i.embedding) for i in pool.values()], k=top_k)

            SQLiteMemoryItemRepo.vector_search_items = _fast_vector_search

            # Keep the vector index in sync on update/delete/clear.  Creates
            # are handled by the create_item wrapper installed in
            # _initialize_impl (which also converts embeddings to numpy).
            _original_update_item = SQLiteMemoryItemRepo.update_item
            _original_delete_item = SQLiteMemoryItemRepo.delete_item
            _original_clear_items = SQLiteMemoryItemRepo.clear_items

            def _indexed_update_item(self, *args, **kwargs):
                # Forward args verbatim. memu-py 1.4.0 makes update_item's
                # parameters (including item_id) keyword-only, so forwarding
                # item_id positionally raised "takes 1 positional argument but
                # 2 were given" and silently failed every memory_update.
                result = _original_update_item(self, *args, **kwargs)
                item_id = kwargs.get("item_id", args[0] if args else None)
                idx = _vec_index_note(self)
                if idx is not None and item_id is not None:
                    cached = self.items.get(item_id)
                    if cached is not None and cached.embedding is not None:
                        idx.upsert(item_id, str(cached.memory_type), cached.embedding)
                    idx.seen_items_len = len(self.items)
                return result

            def _indexed_delete_item(self, item_id, *args, **kwargs):
                result = _original_delete_item(self, item_id, *args, **kwargs)
                idx = _vec_index_note(self)
                if idx is not None:
                    idx.remove(item_id)
                    idx.seen_items_len = len(self.items)
                return result

            def _indexed_clear_items(self, *args, **kwargs):
                result = _original_clear_items(self, *args, **kwargs)
                idx = _vec_index_note(self)
                if idx is not None:
                    idx.dirty = True
                return result

            SQLiteMemoryItemRepo.update_item = _indexed_update_item
            SQLiteMemoryItemRepo.delete_item = _indexed_delete_item
            SQLiteMemoryItemRepo.clear_items = _indexed_clear_items

            # Same fix for category repo
            from memu.database.sqlite.repositories.memory_category_repo import SQLiteMemoryCategoryRepo

            _original_cat_vector_search = getattr(SQLiteMemoryCategoryRepo, 'vector_search_categories', None)
            if _original_cat_vector_search:
                def _fast_cat_vector_search(self, query_vec, top_k, where=None):
                    if self.categories and not where:
                        pool = self.categories
                    else:
                        pool = self.list_categories(where)
                    return cosine_topk(query_vec, [(c.id, c.embedding) for c in pool.values()], k=top_k)

                SQLiteMemoryCategoryRepo.vector_search_categories = _fast_cat_vector_search

            # Fix 4: _rank_categories_by_summary re-embeds all category summaries
            # via OpenAI API on every retrieve (~3.8s for 15 summaries). Use the
            # stored category embeddings instead — cosine on 24 vectors is instant.
            from memu.app.retrieve import RetrieveMixin

            async def _fast_rank_categories(
                self, query_vec, top_k, ctx, store,
                embed_client=None, categories=None,
            ):
                cat_pool = categories if categories is not None else store.memory_category_repo.categories
                corpus = [(cid, cat.embedding) for cid, cat in cat_pool.items() if cat.embedding is not None]
                hits = cosine_topk(query_vec, corpus, k=top_k)
                summary_lookup = {cid: cat.summary for cid, cat in cat_pool.items() if cat.summary}
                return hits, summary_lookup

            RetrieveMixin._rank_categories_by_summary = _fast_rank_categories

            # Fix 5: The retrieve pipeline calls list_items() via the pipeline
            # state initialization, bypassing our vector_search cache. Patch
            # list_items to return the cache when it's populated and unfiltered.
            _original_list_items = SQLiteMemoryItemRepo.list_items

            def _cached_list_items(self, where=None):
                if self.items and not where:
                    return self.items
                return _original_list_items(self, where)

            SQLiteMemoryItemRepo.list_items = _cached_list_items

            _original_list_cats = SQLiteMemoryCategoryRepo.list_categories

            def _cached_list_cats(self, where=None):
                if self.categories and not where:
                    return self.categories
                return _original_list_cats(self, where)

            SQLiteMemoryCategoryRepo.list_categories = _cached_list_cats

            # Fix 6: Store embeddings as numpy float32 arrays instead of
            # Python list[float].  Each 1536-dim embedding drops from ~48 KB
            # (list overhead + 1536 Python float objects) to ~6 KB (contiguous
            # float32 buffer).  For 4K+ items this saves ~170 MB of RSS on the
            # Pi.  cosine_topk already converts to numpy internally, so having
            # numpy input is a no-op (faster, not slower).
            from memu.database.sqlite.repositories.base import SQLiteRepoBase

            _original_normalize = SQLiteRepoBase._normalize_embedding

            def _numpy_normalize_embedding(self, embedding):
                if embedding is None:
                    return None
                if isinstance(embedding, np.ndarray):
                    return embedding.astype(np.float32, copy=False)
                if isinstance(embedding, str):
                    try:
                        return np.array(json.loads(embedding), dtype=np.float32)
                    except (json.JSONDecodeError, TypeError):
                        return None
                try:
                    return np.array(list(embedding), dtype=np.float32)
                except (ValueError, TypeError, OverflowError):
                    return None

            SQLiteRepoBase._normalize_embedding = _numpy_normalize_embedding

            # Patch _prepare_embedding to serialize numpy arrays to JSON.
            def _numpy_prepare_embedding(self, embedding):
                if embedding is None:
                    return None
                if isinstance(embedding, np.ndarray):
                    return json.dumps(embedding.tolist())
                return json.dumps(embedding)

            SQLiteRepoBase._prepare_embedding = _numpy_prepare_embedding

            # Patch SQLite model embedding property getters/setters to handle
            # numpy.  The getters return numpy directly; the setters accept both
            # numpy and list[float] for serialization to JSON.
            for _model_cls in (SQLiteResourceModel, SQLiteMemoryItemModel, SQLiteMemoryCategoryModel):
                def _make_embedding_property(cls):
                    def _get_embedding(self):
                        if self.embedding_json is None:
                            return None
                        try:
                            return np.array(json.loads(self.embedding_json), dtype=np.float32)
                        except (json.JSONDecodeError, TypeError):
                            return None

                    def _set_embedding(self, value):
                        if value is None:
                            self.embedding_json = None
                        elif isinstance(value, np.ndarray):
                            self.embedding_json = json.dumps(value.tolist())
                        else:
                            self.embedding_json = json.dumps(value)

                    cls.embedding = property(_get_embedding, _set_embedding)
                _make_embedding_property(_model_cls)

            logger.info("Patched embeddings to use numpy float32 (saves ~170 MB on 4K items)")

            # Fix 7: Semantic deduplication in create_item_reinforce.
            # The default dedup is content-hash only (exact text after normalization).
            # This adds cosine similarity check against the in-memory item cache so
            # items saying the same thing differently get reinforced instead of duplicated.
            from memu.database.inmemory.repositories.memory_item_repo import InMemoryMemoryItemRepository

            _original_sqlite_reinforce = SQLiteMemoryItemRepo.create_item_reinforce
            _original_inmemory_reinforce = InMemoryMemoryItemRepository.create_item_reinforce

            def _semantic_sqlite_reinforce(
                self, *, resource_id, memory_type, summary, embedding, user_data,
            ):
                threshold = _SEMANTIC_DEDUP_THRESHOLD
                if threshold > 0 and embedding is not None and self.items:
                    # Type-filtered top-1 via the persistent matrix index —
                    # no per-item corpus rebuild.
                    hits = _vec_index_for(self).search(
                        embedding, k=1, memory_type=str(memory_type),
                    )
                    if hits:
                        if hits[0][1] >= threshold and not _values_differ(
                            summary, getattr(self.items.get(hits[0][0]), "summary", ""),
                        ):
                            match_id, score = hits[0]
                            matched = self.items[match_id]
                            logger.info(
                                "Semantic dedup: reinforcing %s item %s (%.3f) instead of creating '%s'",
                                memory_type, match_id, score, summary[:80],
                            )
                            # Update DB row.  The count starts from the row's
                            # own extra, not the cache's: memU's loader leaves
                            # extra out of cached items, so a cache-based
                            # write after a restart would drop the row's
                            # content_hash and restart its count.
                            from sqlmodel import select as _sel
                            now = self._now()
                            extra = dict(matched.extra or {})
                            with self._sessions.session() as session:
                                row = session.exec(
                                    _sel(self._memory_item_model).where(
                                        self._memory_item_model.id == match_id
                                    )
                                ).first()
                                if row:
                                    extra = {**extra, **dict(row.extra or {})}
                                extra["reinforcement_count"] = int(extra.get("reinforcement_count", 1) or 1) + 1
                                extra["last_reinforced_at"] = now.isoformat()
                                if row:
                                    row.extra = extra
                                    row.updated_at = now
                                    session.add(row)
                                    session.commit()
                            # Update in-memory cache
                            matched.extra = extra
                            matched.updated_at = now
                            return matched

                # Content-hash dedup via the indexed port — the upstream
                # implementation renders the JSON path as a bound parameter,
                # which SQLite cannot serve from the expression index, so
                # every call full-scans the items table (2026-08-07: on a
                # 26 GB / 728K-item corpus with a cold page cache that is a
                # ~90-minute serial read which wedged the whole memorize
                # lane; see _content_hash_reinforce).
                _user_data_snapshot = dict(user_data)
                try:
                    return _content_hash_reinforce(
                        self,
                        resource_id=resource_id,
                        memory_type=memory_type,
                        summary=summary,
                        embedding=embedding,
                        user_data=user_data,
                    )
                except Exception:
                    # The port reaches into memu-py internals — if the pinned
                    # upstream ever shifts under it, degrade to the original
                    # (scanning) implementation instead of failing memorize.
                    logger.exception(
                        "content-hash reinforce fast path failed — falling "
                        "back to memu-py's create_item_reinforce",
                    )
                    return _original_sqlite_reinforce(
                        self,
                        resource_id=resource_id,
                        memory_type=memory_type,
                        summary=summary,
                        embedding=embedding,
                        user_data=_user_data_snapshot,
                    )

            SQLiteMemoryItemRepo.create_item_reinforce = _semantic_sqlite_reinforce

            def _semantic_inmemory_reinforce(
                self, *, resource_id, memory_type, summary, embedding, user_data, reinforce=False,
            ):
                threshold = _SEMANTIC_DEDUP_THRESHOLD
                if threshold > 0 and embedding is not None and self.items:
                    corpus = [
                        (iid, item.embedding)
                        for iid, item in self.items.items()
                        if item.memory_type == memory_type and item.embedding is not None
                    ]
                    if corpus:
                        hits = cosine_topk(embedding, corpus, k=1)
                        if hits and hits[0][1] >= threshold and not _values_differ(
                            summary, getattr(self.items.get(hits[0][0]), "summary", ""),
                        ):
                            match_id, score = hits[0]
                            matched = self.items[match_id]
                            logger.info(
                                "Semantic dedup: reinforcing %s item %s (%.3f) instead of creating '%s'",
                                memory_type, match_id, score, summary[:80],
                            )
                            import pendulum as _pend
                            extra = dict(matched.extra or {})
                            extra["reinforcement_count"] = extra.get("reinforcement_count", 1) + 1
                            extra["last_reinforced_at"] = _pend.now("UTC").isoformat()
                            matched.extra = extra
                            matched.updated_at = _pend.now("UTC")
                            return matched

                return _original_inmemory_reinforce(
                    self,
                    resource_id=resource_id,
                    memory_type=memory_type,
                    summary=summary,
                    embedding=embedding,
                    user_data=user_data,
                    reinforce=reinforce,
                )

            InMemoryMemoryItemRepository.create_item_reinforce = _semantic_inmemory_reinforce

            logger.info(
                "Patched create_item_reinforce with semantic dedup (threshold=%.2f)",
                _SEMANTIC_DEDUP_THRESHOLD,
            )

        except Exception as e:
            logger.error(
                "memU monkey-patching failed (expected memu-py==%s): %s. "
                "Memory recall may be slow or broken.",
                MemUBridge._MEMU_PATCHED_VERSION, e,
            )

    @staticmethod
    def _sanitize_memu_datetimes(sqlite_dsn: str) -> None:
        """Fix non-string values in datetime columns of the memU database.

        The LLM date resolver can produce bare integers (e.g. ``2025`` for
        "tax year 2025") or other non-text values for the ``happened_at``
        column.  ``datetime.fromisoformat()`` requires a string, so any
        non-text value crashes ``list_items()`` and prevents the item cache
        from loading — effectively breaking all recall.

        Run this once at startup, before memu-py opens the database.
        """
        import sqlite3 as _sqlite3

        db_path = sqlite_dsn.replace("sqlite:///", "")
        try:
            conn = _sqlite3.connect(db_path)
            # Fix integer/real values → 'YYYY-01-01 00:00:00'
            fixed_int = conn.execute(
                "UPDATE memu_memory_items "
                "SET happened_at = CAST(happened_at AS TEXT) || '-01-01 00:00:00' "
                "WHERE typeof(happened_at) IN ('integer', 'real')"
            ).rowcount
            # Null out any remaining non-text values (blobs, etc.)
            fixed_other = conn.execute(
                "UPDATE memu_memory_items "
                "SET happened_at = NULL "
                "WHERE happened_at IS NOT NULL AND typeof(happened_at) != 'text'"
            ).rowcount
            if fixed_int or fixed_other:
                conn.commit()
                logger.warning(
                    "Sanitized %d memU datetime values (%d int→date, %d other→NULL)",
                    fixed_int + fixed_other, fixed_int, fixed_other,
                )
            conn.close()
        except Exception as exc:
            logger.warning("memU datetime sanitization skipped: %s", exc)

    @staticmethod
    def _setup_sqlite_pragmas(sqlite_dsn: str) -> None:
        """One-time SQLite tuning for the memU database.

        ``journal_mode=WAL`` is a persistent database property: writers no
        longer block readers and commits stop paying the rollback-journal
        create/delete cycle.  Run before memu-py opens the database (the
        conversion needs no other connections).
        """
        import sqlite3 as _sqlite3

        db_path = sqlite_dsn.replace("sqlite:///", "")
        try:
            conn = _sqlite3.connect(db_path, timeout=10)
            mode = conn.execute("PRAGMA journal_mode=WAL").fetchone()[0]
            conn.close()
            if str(mode).lower() != "wal":
                logger.warning(
                    "memU DB journal_mode is %r (wanted WAL) — concurrent "
                    "readers will block on writers", mode,
                )
            else:
                logger.info("memU DB journal_mode=WAL")
        except Exception as exc:
            logger.warning("memU WAL setup skipped: %s", exc)

        # Best-effort WAL truncate at startup: long-lived readers (recall
        # scans, backups) can starve passive checkpoints until the WAL grows
        # to GBs, which makes every commit slow. Startup is the one moment
        # this process has no other memU connections, so a TRUNCATE
        # checkpoint can usually reclaim the backlog.
        try:
            conn = _sqlite3.connect(db_path, timeout=30)
            conn.execute("PRAGMA busy_timeout=30000")
            res = conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
            conn.close()
            logger.info(
                "memU WAL startup checkpoint: blocked=%s wal_pages=%s checkpointed=%s",
                *(res if res else ("?", "?", "?")),
            )
        except Exception as exc:
            logger.warning("memU WAL startup checkpoint skipped: %s", exc)

    @staticmethod
    def _ensure_sqlite_indexes(sqlite_dsn: str, table: str = "memu_memory_items") -> None:
        """Create the hot-path indexes memu-py's schema is missing.

        - ``ix_<table>_content_hash`` — expression index over
          ``json_extract(extra, '$.content_hash')``. Serves the per-item
          dedup lookup in :func:`_content_hash_reinforce` (which runs for
          every item the memorize pipeline persists). Without it that lookup
          is a full scan of the items table; the table carries inline
          embedding JSON, so on a large corpus a single scan reads the whole
          multi-GB file — and wedges the serialized memorize lane whenever
          the page cache is cold. NOTE: SQLite only uses an expression index
          when the query renders the expression literally, which is exactly
          why ``_content_hash_reinforce`` exists.
        - ``ix_<table>_created_at`` — serves the event-date sweep
          (``created_at >= :cutoff ORDER BY created_at DESC LIMIT :n`` in
          ``_resolve_event_dates_sync``), which otherwise also scans.

        Runs after MemoryService init so the tables exist. Idempotent; the
        first run on a large corpus pays a one-time O(table) build, which is
        logged with its duration.
        """
        import sqlite3 as _sqlite3

        db_path = sqlite_dsn.replace("sqlite:///", "")
        ddl = (
            (
                f"ix_{table}_content_hash",
                f"CREATE INDEX IF NOT EXISTS ix_{table}_content_hash "
                f"ON {table} (json_extract(extra, '$.content_hash'))",
            ),
            (
                f"ix_{table}_created_at",
                f"CREATE INDEX IF NOT EXISTS ix_{table}_created_at "
                f"ON {table} (created_at)",
            ),
        )
        try:
            conn = _sqlite3.connect(db_path, timeout=60)
            conn.execute("PRAGMA busy_timeout=60000")
            for name, stmt in ddl:
                exists = conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='index' AND name=?",
                    (name,),
                ).fetchone()
                if exists:
                    continue
                t0 = time.monotonic()
                conn.execute(stmt)
                conn.commit()
                logger.info(
                    "memU index %s built in %.1fs", name, time.monotonic() - t0,
                )
            conn.close()
        except Exception as exc:
            logger.warning("memU index setup skipped: %s", exc)

    @staticmethod
    def _ensure_fts_index(sqlite_dsn: str, table: str = "memu_memory_items") -> None:
        """Create the FTS5 table of item summaries and the triggers that keep
        it in step with ``table``; fill it the first time.

        A plain (not external-content) FTS5 table keyed by item id, as
        ``tasks_fts`` in nerve.db: it does not depend on the items table's
        rowid, and an update rewrites the id's row. Idempotent. Without FTS5
        in the SQLite build it logs and returns: hybrid recall then runs on
        vectors alone.
        """
        import sqlite3 as _sqlite3

        db_path = sqlite_dsn.replace("sqlite:///", "")
        fts = _FTS_TABLE
        try:
            conn = _sqlite3.connect(db_path, timeout=60)
            conn.execute("PRAGMA busy_timeout=60000")
            exists = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (fts,),
            ).fetchone()
            t0 = time.monotonic()
            conn.executescript(f"""
                CREATE VIRTUAL TABLE IF NOT EXISTS {fts}
                    USING fts5(item_id UNINDEXED, summary, tokenize='unicode61 remove_diacritics 2');
                CREATE TRIGGER IF NOT EXISTS {fts}_ai AFTER INSERT ON {table} BEGIN
                    INSERT INTO {fts}(item_id, summary) VALUES (new.id, new.summary);
                END;
                CREATE TRIGGER IF NOT EXISTS {fts}_ad AFTER DELETE ON {table} BEGIN
                    DELETE FROM {fts} WHERE item_id = old.id;
                END;
                CREATE TRIGGER IF NOT EXISTS {fts}_au AFTER UPDATE OF id, summary ON {table} BEGIN
                    DELETE FROM {fts} WHERE item_id = old.id;
                    INSERT INTO {fts}(item_id, summary) VALUES (new.id, new.summary);
                END;
            """)
            if not exists:
                conn.execute(f"DELETE FROM {fts}")
                conn.execute(f"INSERT INTO {fts}(item_id, summary) SELECT id, summary FROM {table}")
                conn.commit()
                logger.info(
                    "memU keyword index %s built in %.1fs", fts, time.monotonic() - t0,
                )
            conn.close()
        except Exception as exc:
            logger.warning("memU keyword index setup skipped: %s", exc)

    def _user_name_terms_for(self, items: dict[str, Any]) -> frozenset[str]:
        """The user's name words, learned from the stored rows once (again
        while none are known and the row count has changed)."""
        cached = getattr(self, "_user_name_terms", None)
        if cached is not None and (cached or self._user_name_terms_rows == len(items)):
            return cached
        terms = _learn_user_name_terms(getattr(item, "summary", "") for item in list(items.values()))
        self._user_name_terms = terms
        self._user_name_terms_rows = len(items)
        if terms:
            logger.info("Recall treats %s as 'the user'", sorted(terms))
        return terms

    def _fts_search(self, query: str, limit: int, drop: frozenset[str] = frozenset()) -> list[str]:
        """Item ids whose summary matches ``query``'s words (less ``drop``),
        best BM25 first (blocking; run off the memU loop). Empty when nothing
        matches or the keyword index is missing."""
        import sqlite3 as _sqlite3

        expr = _fts_match_expr(query, drop)
        if not expr:
            return []
        db_path = self.config.memory.sqlite_dsn.replace("sqlite:///", "")
        conn = _sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=10)
        try:
            rows = conn.execute(
                f"SELECT item_id FROM {_FTS_TABLE} WHERE {_FTS_TABLE} MATCH ? "
                f"ORDER BY bm25({_FTS_TABLE}) LIMIT ?",
                (expr, limit),
            ).fetchall()
        except _sqlite3.OperationalError as exc:
            if "no such table" in str(exc):
                return []
            raise
        finally:
            conn.close()
        return [row[0] for row in rows]

    def _inject_local_embedder(self) -> None:
        """Put the fastembed client in memU's ``embedding`` profile slot
        (memU's placeholder OpenAI client is never built)."""
        from nerve.config import LOCAL_EMBED_MODELS

        alias = self.config.memory.local_model
        model_id, dim = LOCAL_EMBED_MODELS.get(alias, LOCAL_EMBED_MODELS["bge-small"])
        if self._local_embedder is None:
            self._local_embedder = _LocalEmbeddingClient(
                model_id=model_id,
                dim=dim,
                cache_dir=str(paths.nerve_path("models", "fastembed")),
            )
        self._service._llm_clients["embedding"] = self._local_embedder
        logger.info("Local embedder for memU: %s (%s, %d-d)", alias, model_id, dim)

    # ------------------------------------------------------------------
    # No-LLM writes (memory.extraction: none)
    # ------------------------------------------------------------------

    @property
    def verbatim_facts(self) -> bool:
        """Whether memory runs without a model (``memory.extraction: none``):
        ``memorize`` stores a fact as written (:meth:`memorize_fact`)."""
        return self._verbatim

    def _inject_refusing_clients(self) -> None:
        """Put a refusing client in every memU chat profile slot."""
        for name in list(self._service.llm_profiles.profiles):
            if name == "embedding":
                continue
            self._service._llm_clients[name] = _RefusingLLMClient(name)
        logger.info("memory.extraction is 'none': memU's chat profiles refuse every call")

    def _skips_session(self, session_id: str) -> bool:
        """Whether ``memory.skip_sessions`` keeps this session out of memory."""
        import fnmatch

        return any(fnmatch.fnmatchcase(session_id, pattern) for pattern in self.config.memory.skip_sessions)

    async def _embed_texts(self, texts: list[str]) -> np.ndarray:
        """``texts`` as one ``(len, dim)`` float32 matrix (memU loop)."""
        if self._embedder_kind == "local" and self._local_embedder is not None:
            return await self._local_embedder.embed_array(texts)
        return np.asarray(await self._service._get_llm_client("embedding").embed(texts), dtype=np.float32)

    def _nearest_category_id(self, vec: np.ndarray) -> str | None:
        """The category whose vector is closest to ``vec``; None without one."""
        best: str | None = None
        best_sim = -2.0
        vnorm = float(np.linalg.norm(vec)) or 1.0
        for cat_id, cat in self._service.database.memory_category_repo.categories.items():
            cvec = getattr(cat, "embedding", None)
            if cvec is None:
                continue
            arr = np.asarray(cvec, dtype=np.float32)
            if arr.shape != vec.shape:
                continue
            sim = float(arr @ vec) / ((float(np.linalg.norm(arr)) or 1.0) * vnorm)
            if sim > best_sim:
                best, best_sim = cat_id, sim
        return best

    def _local_now(self) -> datetime:
        try:
            return datetime.now(ZoneInfo(self.config.timezone))
        except Exception:
            return datetime.now(timezone.utc)

    def _local_stamp(self, value: str | None) -> str:
        """A message timestamp as local ``YYYY-MM-DD HH:MM:SS`` in the
        configured timezone (now when missing or unreadable)."""
        parsed = _parse_iso(value) if value else None
        try:
            tz: Any = ZoneInfo(self.config.timezone)
        except Exception:
            tz = timezone.utc
        moment = (parsed or datetime.now(timezone.utc)).astimezone(tz)
        return moment.strftime("%Y-%m-%d %H:%M:%S")

    def _set_happened_at_sync(self, pairs: list[tuple[str, str]]) -> None:
        """Write ``happened_at`` for (item id, value) pairs (blocking)."""
        import sqlite3 as _sqlite3

        if not pairs:
            return
        db_path = self.config.memory.sqlite_dsn.replace("sqlite:///", "")
        conn = _sqlite3.connect(db_path, timeout=60)
        try:
            conn.execute("PRAGMA busy_timeout=60000")
            conn.executemany(
                "UPDATE memu_memory_items SET happened_at = ? WHERE id = ?",
                [(value, item_id) for item_id, value in pairs],
            )
            conn.commit()
        finally:
            conn.close()

    def _hydrate_item_cache(self) -> int:
        """Fill in what memU's loader leaves out of its cached items: each
        row's ``extra`` (reinforcement count, content hash) and
        ``happened_at``. Without them a restart blinds recall's salience and
        chunk labels, and the semantic dedup would rewrite a row's extra
        from an empty dict. One read of the items table (memU loop)."""
        import sqlite3 as _sqlite3

        items = self._service.database.memory_item_repo.items
        db_path = self.config.memory.sqlite_dsn.replace("sqlite:///", "")
        try:
            conn = _sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=30)
            try:
                rows = conn.execute("SELECT id, extra, happened_at FROM memu_memory_items").fetchall()
            finally:
                conn.close()
        except _sqlite3.Error as exc:
            logger.warning("Could not hydrate memU's item cache: %s", exc)
            return 0
        filled = 0
        for item_id, extra_json, happened in rows:
            item = items.get(item_id)
            if item is None:
                continue
            if extra_json and not getattr(item, "extra", None):
                try:
                    item.__dict__["extra"] = json.loads(extra_json) if isinstance(extra_json, str) else dict(extra_json)
                except (TypeError, ValueError):
                    pass
            if happened and getattr(item, "happened_at", None) is None:
                parsed = _parse_iso(happened)
                if parsed is not None:
                    item.__dict__["happened_at"] = parsed.replace(tzinfo=None)
            filled += 1
        return filled

    def _chunk_sources(self, resource_ids: list[str]) -> dict[str, str]:
        """Resource id → URL, from the database (blocking): memU keeps no
        resource cache after a restart."""
        import sqlite3 as _sqlite3

        if not resource_ids:
            return {}
        db_path = self.config.memory.sqlite_dsn.replace("sqlite:///", "")
        try:
            conn = _sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=10)
            try:
                marks = ",".join("?" * len(resource_ids))
                return dict(conn.execute(
                    f"SELECT id, url FROM memu_resources WHERE id IN ({marks})", resource_ids,
                ).fetchall())
            finally:
                conn.close()
        except _sqlite3.Error:
            return {}

    def _cache_vector(self, repo: Any, item: Any, vec: np.ndarray) -> None:
        """Keep a written row's vector in the cache and the vector index."""
        cached = repo.items.get(item.id)
        if cached is None:
            return
        cached.__dict__["embedding"] = vec
        idx = _vec_index_note(repo)
        if idx is not None:
            idx.upsert(item.id, str(cached.memory_type), vec)
            idx.seen_items_len = len(repo.items)

    async def memorize_fact(
        self,
        content: str,
        memory_type: str = "knowledge",
        *,
        date: str | None = None,
        source_path: str | None = None,
        source: str = "agent_tool",
    ) -> bool:
        """Store one fact as written — no model (``memory.extraction: none``).

        The text is embedded locally; a near-identical fact of the same type
        (see the semantic dedup) is reinforced instead of stored twice; a new
        fact is linked to the category whose vector is closest. ``date``
        (``YYYY-MM-DD``) is when an event happened; without it the date is
        read from the text, and an event that names none happened today.
        """
        if not self._available or not self._service:
            return False
        op_id = self._metrics.begin_op("memorize_file", f"fact ({memory_type})")
        try:
            item_id, reinforced = await self._submit(
                self._memorize_fact_impl(content, memory_type, date, source_path),
            )
        except Exception as exc:
            self._metrics.end_op(op_id, success=False, error=str(exc))
            raise
        self._metrics.end_op(op_id, success=True)
        await self._audit(
            "item_updated" if reinforced else "item_created", "item", item_id, source,
            {"memory_type": memory_type, "reinforced": reinforced, "verbatim": True},
        )
        return True

    async def _memorize_fact_impl(
        self, content: str, memory_type: str, date: str | None, source_path: str | None,
    ) -> tuple[str, bool]:
        content = content.strip()
        if not content:
            raise ValueError("nothing to memorize")
        if memory_type not in FACT_MEMORY_TYPES:
            raise ValueError(f"memory_type must be one of {sorted(FACT_MEMORY_TYPES)}, got {memory_type!r}")
        db = self._service.database
        vec = (await self._embed_texts([content]))[0]
        resource = db.resource_repo.create_resource(
            url=source_path or f"memorize:{int(time.time() * 1000)}",
            modality="document",
            local_path=source_path or "",
            caption=content[:160],
            embedding=None,
            user_data={},
        )
        item = db.memory_item_repo.create_item(
            resource_id=resource.id,
            memory_type=memory_type,
            summary=content,
            embedding=vec,
            user_data={},
            reinforce=True,
        )
        if item.resource_id != resource.id:
            # An existing item was reinforced: it keeps its own resource,
            # and the one made for this call would stay behind unlinked.
            db.resource_repo.clear_resources(where={"id": resource.id})
        reinforced = item.summary != content or int((item.extra or {}).get("reinforcement_count", 1) or 1) > 1
        if reinforced:
            logger.info("Memorize: reinforced %s instead of storing a near-identical fact", item.id)
            return item.id, True
        self._cache_vector(db.memory_item_repo, item, vec)
        category_id = self._nearest_category_id(vec)
        if category_id is not None:
            db.category_item_repo.link_item_category(item.id, category_id, user_data={})
        happened = None
        if date:
            happened = datetime.strptime(date, "%Y-%m-%d").date().isoformat()
        elif memory_type == "event":
            now = self._local_now()
            happened = _parse_event_date(content, now) or now.date().isoformat()
        if happened:
            await asyncio.to_thread(self._set_happened_at_sync, [(item.id, happened)])
            cached = db.memory_item_repo.items.get(item.id)
            if cached is not None:
                cached.__dict__["happened_at"] = datetime.strptime(happened, "%Y-%m-%d")
        return item.id, False

    async def _index_conversation_chunks_impl(
        self, session_id: str, entries: list[dict[str, str]], conv_path: str,
    ) -> int:
        """Store a transcript as embedded ``conversation`` chunks (memU loop);
        returns how many. The resource row carries the first user message as
        its caption, which the date listing shows for the session."""
        chunks = _chunk_conversation(entries)
        if not chunks:
            return 0
        db = self._service.database
        first_user = next((e["content"] for e in entries if e.get("role") == "user" and e.get("content")), "")
        resource = db.resource_repo.create_resource(
            url=conv_path,
            modality="conversation",
            local_path=conv_path,
            caption=" ".join(first_user.split())[:160] or None,
            embedding=None,
            user_data={},
        )
        vectors = await self._embed_texts([text for text, _ in chunks])
        stamps: list[tuple[str, str]] = []
        for (text, first_ts), vec in zip(chunks, vectors, strict=True):
            item = db.memory_item_repo.create_item(
                resource_id=resource.id,
                memory_type="conversation",
                summary=text,
                embedding=vec,
                user_data={},
            )
            self._cache_vector(db.memory_item_repo, item, vec)
            stamp = self._local_stamp(first_ts)
            stamps.append((item.id, stamp))
            cached = db.memory_item_repo.items.get(item.id)
            if cached is not None:
                cached.__dict__["happened_at"] = datetime.strptime(stamp, "%Y-%m-%d %H:%M:%S")
        await asyncio.to_thread(self._set_happened_at_sync, stamps)
        return len(chunks)

    async def _index_document_chunks_impl(self, file_path: str, modality: str) -> int:
        """Store a file as embedded ``document`` chunks (memU loop)."""
        text = await asyncio.to_thread(Path(file_path).read_text, encoding="utf-8", errors="replace")
        chunks = _chunk_document(text)
        if not chunks:
            return 0
        db = self._service.database
        resource = db.resource_repo.create_resource(
            url=file_path,
            modality=modality,
            local_path=file_path,
            caption=Path(file_path).name,
            embedding=None,
            user_data={},
        )
        vectors = await self._embed_texts(chunks)
        for text, vec in zip(chunks, vectors, strict=True):
            item = db.memory_item_repo.create_item(
                resource_id=resource.id,
                memory_type="document",
                summary=text,
                embedding=vec,
                user_data={},
            )
            self._cache_vector(db.memory_item_repo, item, vec)
        return len(chunks)

    async def _update_item_verbatim_impl(
        self, memory_id: str, content: str | None, memory_type: str | None, categories: list[str] | None,
    ) -> bool:
        """Update an item without memU's category-summary step (memU loop)."""
        db = self._service.database
        repo = db.memory_item_repo
        if memory_id not in repo.items:
            return False
        vec = (await self._embed_texts([content]))[0] if content is not None else None
        repo.update_item(item_id=memory_id, memory_type=memory_type, summary=content, embedding=vec)
        cached = repo.items.get(memory_id)
        if vec is not None and cached is not None:
            self._cache_vector(repo, cached, vec)
        elif cached is not None and memory_type is not None:
            idx = _vec_index_note(repo)
            if idx is not None and getattr(cached, "embedding", None) is not None:
                idx.upsert(memory_id, memory_type, cached.embedding)
        if categories is not None:
            ctx = self._service._get_context()
            wanted = set(self._service._map_category_names_to_ids(categories, ctx))
            current = {rel.category_id for rel in db.category_item_repo.get_item_categories(memory_id)}
            for category_id in current - wanted:
                db.category_item_repo.unlink_item_category(memory_id, category_id)
            for category_id in wanted - current:
                db.category_item_repo.link_item_category(memory_id, category_id, user_data={})
        return True

    async def _delete_item_verbatim_impl(self, memory_id: str) -> None:
        """Delete an item and its category links, without memU's
        category-summary step (memU loop)."""
        db = self._service.database
        for rel in list(db.category_item_repo.get_item_categories(memory_id)):
            db.category_item_repo.unlink_item_category(memory_id, rel.category_id)
        db.memory_item_repo.delete_item(memory_id)
        idx = _vec_index_note(db.memory_item_repo)
        if idx is not None:
            idx.remove(memory_id)
            idx.seen_items_len = len(db.memory_item_repo.items)

    async def _backfill_embeddings(self) -> None:
        """Give every item and category stored without a vector one (memU
        loop, in the background).

        Writes ``embedding_json`` directly, leaving ``updated_at`` alone: an
        embedding is not an edit, and ``memory_records_by_date(updated=true)``
        (the daily maintenance job) must not see thousands of rows as changed.
        The cached rows and the vector index are updated in place, so recall
        finds a row as soon as its batch lands.
        """
        state = self._embed_backfill
        try:
            item_repo = self._service.database.memory_item_repo
            cat_repo = self._service.database.memory_category_repo
            local = self._local_embedder if self._embedder_kind == "local" else None
            # Vectors from another model live in another space: re-embed
            # every row when the recorded model changed, and any row whose
            # width is not the local model's.
            model_id = self.config.memory.local_model_id if local is not None else self.config.memory.embed_model
            recorded = await asyncio.to_thread(self._embedding_model_marker)
            redo_all = bool(recorded) and recorded != model_id
            want_dim = local.dim if local is not None else None

            def needs_vector(vec: Any) -> bool:
                if redo_all or vec is None:
                    return True
                return want_dim is not None and len(vec) != want_dim

            items = [
                (item_id, item.summary or "")
                for item_id, item in item_repo.items.items()
                if needs_vector(getattr(item, "embedding", None))
            ]
            cats = [
                (cat_id, f"{cat.name}: {cat.description or ''}\n{cat.summary or ''}".strip())
                for cat_id, cat in cat_repo.categories.items()
                if needs_vector(getattr(cat, "embedding", None))
            ]
            if not items and not cats:
                await asyncio.to_thread(self._embedding_model_marker, model_id)
                state.update({"state": "done", "missing": 0})
                return
            total = len(items) + len(cats)
            state.update({"state": "running", "total": total, "done": 0})
            logger.info(
                "Embedding %d memories and %d categories with %s%s",
                len(items), len(cats), model_id or "the configured embedder",
                f" (vectors were from {recorded})" if redo_all else "",
            )
            client = self._service._get_llm_client("embedding")

            async def embed(texts: list[str]) -> Any:
                # The local embedder hands back one float32 matrix: no Python
                # float per number, so thousands of rows cost megabytes.
                if local is not None:
                    return await local.embed_array(texts)
                return await client.embed(texts)

            t0 = time.monotonic()
            idx = _vec_index_for(item_repo)
            batch = 256
            for start in range(0, len(items), batch):
                chunk = items[start:start + batch]
                vectors = await embed([text for _, text in chunk])
                pairs = list(zip([item_id for item_id, _ in chunk], vectors, strict=True))
                await asyncio.to_thread(self._store_embeddings_sync, item_repo, pairs)
                for item_id, vec in pairs:
                    cached = item_repo.items.get(item_id)
                    if cached is None:
                        continue
                    arr = np.asarray(vec, dtype=np.float32)
                    cached.__dict__["embedding"] = arr
                    idx.upsert(item_id, str(cached.memory_type), arr)
                idx.seen_items_len = len(item_repo.items)
                state["done"] = start + len(chunk)
            if cats:
                vectors = await embed([text for _, text in cats])
                pairs = list(zip([cat_id for cat_id, _ in cats], vectors, strict=True))
                await asyncio.to_thread(self._store_embeddings_sync, cat_repo, pairs)
                for cat_id, vec in pairs:
                    cached = cat_repo.categories.get(cat_id)
                    if cached is not None:
                        cached.__dict__["embedding"] = np.asarray(vec, dtype=np.float32)
            await asyncio.to_thread(self._embedding_model_marker, model_id)
            seconds = round(time.monotonic() - t0, 1)
            state.update({"state": "done", "done": total, "seconds": seconds})
            logger.info("Embedded %d rows in %.1fs", total, seconds)
            # Hand the pass's transient buffers back to the OS.
            await asyncio.to_thread(self._release_memory)
        except Exception as exc:
            state.update({"state": "failed", "error": str(exc)[:300]})
            logger.error("Embedding backfill failed: %s", exc, exc_info=True)

    def _embedding_model_marker(self, model_id: str | None = None) -> str:
        """Read (or, given ``model_id``, record) which model produced the
        stored vectors, in a one-row table Nerve keeps in memU's database
        (blocking). Empty when nothing is recorded yet."""
        import sqlite3 as _sqlite3

        db_path = self.config.memory.sqlite_dsn.replace("sqlite:///", "")
        conn = _sqlite3.connect(db_path, timeout=60)
        try:
            conn.execute("PRAGMA busy_timeout=60000")
            conn.execute(
                "CREATE TABLE IF NOT EXISTS nerve_memu_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)"
            )
            if model_id is not None:
                conn.execute(
                    "INSERT INTO nerve_memu_meta (key, value) VALUES ('embedding_model', ?) "
                    "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    (model_id,),
                )
                conn.commit()
                return model_id
            row = conn.execute("SELECT value FROM nerve_memu_meta WHERE key = 'embedding_model'").fetchone()
            return row[0] if row else ""
        finally:
            conn.close()

    def _store_embeddings_sync(self, repo: Any, pairs: list[tuple[str, list[float]]]) -> None:
        """Write ``embedding_json`` for ``pairs`` of (row id, vector) into
        ``repo``'s table, without touching ``updated_at`` (blocking)."""
        import sqlite3 as _sqlite3

        model = getattr(repo, "_memory_item_model", None) or getattr(repo, "_memory_category_model", None)
        table = getattr(model, "__tablename__", None)
        if not table:
            raise RuntimeError(f"cannot tell the table of {type(repo).__name__}")
        db_path = self.config.memory.sqlite_dsn.replace("sqlite:///", "")
        conn = _sqlite3.connect(db_path, timeout=60)
        try:
            conn.execute("PRAGMA busy_timeout=60000")
            conn.executemany(
                f"UPDATE {table} SET embedding_json = ? WHERE id = ?",
                (
                    (json.dumps(np.round(np.asarray(vec, dtype=np.float32), 6).tolist()), row_id)
                    for row_id, vec in pairs
                ),
            )
            conn.commit()
        finally:
            conn.close()

    def _attach_engine_pragmas(self) -> None:
        """Per-connection pragmas for memU's SQLAlchemy engine.

        ``synchronous`` and ``busy_timeout`` are per-connection settings
        (unlike journal_mode), so they must be applied on every new pooled
        connection via the ``connect`` event.  ``synchronous=NORMAL`` is
        the recommended pairing with WAL (fsync on checkpoint, not on every
        commit); ``busy_timeout`` stops concurrent writers from failing
        fast with "database is locked"; ``journal_size_limit`` lets
        checkpoints truncate a ballooned WAL back to a sane size instead
        of leaving a multi-GB file behind forever.
        """
        try:
            from sqlalchemy import event

            engine = self._service.database._sessions.engine

            @event.listens_for(engine, "connect")
            def _set_pragmas(dbapi_conn, _record):  # pragma: no cover - thin
                cursor = dbapi_conn.cursor()
                cursor.execute("PRAGMA busy_timeout=30000")
                cursor.execute("PRAGMA synchronous=NORMAL")
                cursor.execute("PRAGMA journal_size_limit=67108864")  # 64 MiB
                cursor.close()

            # Recycle connections opened before the listener existed
            # (table-creation during MemoryService init).
            engine.dispose()
            logger.info(
                "memU engine pragmas attached (busy_timeout=30s, "
                "synchronous=NORMAL, journal_size_limit=64MiB)"
            )
        except Exception as exc:
            logger.warning("Could not attach memU engine pragmas: %s", exc)

    async def initialize(self) -> bool:
        """Initialize the memU service.

        Spawns the dedicated memU event-loop thread, then runs the actual
        initialization there: memU's pipelines execute synchronous SQLite
        and numpy work inline, so the service must live where that cannot
        stall the main event loop.
        """
        self._main_loop = asyncio.get_running_loop()
        self._start_memu_loop()
        return await self._submit(self._initialize_impl())

    async def _initialize_impl(self) -> bool:
        """Initialize the memU service with SQLite persistence (memU loop)."""
        try:
            from memu.app.service import MemoryService

            self._check_memu_version()

            # Set semantic dedup threshold from config before patches run.
            global _SEMANTIC_DEDUP_THRESHOLD
            _SEMANTIC_DEDUP_THRESHOLD = self.config.memory.dedup_threshold(self._embedder_kind)

            self._patch_sqlite_bugs()

            sqlite_dsn = self.config.memory.sqlite_dsn

            # ── Fix non-string datetime values in memU database ──
            # The LLM date resolver can emit bare integers (e.g. 2025 for
            # "tax year 2025") into the happened_at column, which is typed
            # DateTime.  SQLAlchemy's datetime.fromisoformat() crashes on
            # non-string values, breaking list_items() and the entire item
            # cache.  Sanitize on startup and add a defensive type adapter.
            self._sanitize_memu_datetimes(sqlite_dsn)

            # ── SQLite tuning ──
            # Convert to WAL once (persistent) so writers stop blocking
            # readers; per-connection pragmas are attached to the engine
            # right after the service is constructed.
            self._setup_sqlite_pragmas(sqlite_dsn)

            # ── Chat API ──
            # memU's own OpenAISDKClient sends the chat profiles to an
            # OpenAI-compatible /chat/completions. With Bedrock (which has
            # none) or memory.chat_api "messages", Nerve replaces them after
            # MemoryService init with _AnthropicLLMClient instances on the
            # Messages API (see _inject_chat_clients).
            messages_api = self._chat_uses_messages_api()

            # memU validates a base_url for each profile. Bedrock has none
            # and gets a placeholder, never used: its clients are replaced.
            chat_base_url = self.config.anthropic_api_base_url or "https://placeholder.invalid/v1"
            # The configured key, else ANTHROPIC_API_KEY from the environment
            # (an env-provisioned instance), else a placeholder that passes
            # memU's validation on an instance that has no provider yet.
            chat_api_key = self.config.resolve_anthropic_api_key() or "placeholder"

            llm_profiles: dict[str, Any] = {
                "default": {
                    "base_url": chat_base_url,
                    "api_key": chat_api_key,
                    "chat_model": self.config.memory.recall_model,
                    "client_backend": "sdk",
                },
            }

            embedder = self._embedder_kind
            if embedder == "openai":
                llm_profiles["embedding"] = {
                    "base_url": self.config.embedding_base_url,
                    "api_key": self.config.embedding_api_key,
                    "embed_model": self.config.memory.embed_model,
                    "client_backend": "sdk",
                }
            elif embedder == "local":
                # memU wants an embedding profile to exist; its placeholder
                # OpenAI client is never built, because the local fastembed
                # client takes the profile's slot right after memU starts
                # (_inject_local_embedder), before anything embeds.
                llm_profiles["embedding"] = {
                    "base_url": "https://placeholder.invalid/v1",
                    "api_key": "local",
                    "embed_model": self.config.memory.local_model_id,
                    "client_backend": "sdk",
                }

            resources_dir = paths.nerve_path("memu-resources")
            paths.ensure_nerve_home()  # create the state dir owner-only
            resources_dir.mkdir(parents=True, exist_ok=True)

            # Fast model for category summaries and date resolution (Haiku).
            fast_profile = "default"
            if self.config.memory.fast_model:
                llm_profiles["fast"] = {
                    "base_url": chat_base_url,
                    "api_key": chat_api_key,
                    "chat_model": self.config.memory.fast_model,
                    "client_backend": "sdk",
                }
                fast_profile = "fast"

            # Memorize model for extraction & preprocessing (Sonnet).
            memorize_profile = "default"
            if self.config.memory.memorize_model:
                llm_profiles["memorize"] = {
                    "base_url": chat_base_url,
                    "api_key": chat_api_key,
                    "chat_model": self.config.memory.memorize_model,
                    "client_backend": "sdk",
                }
                memorize_profile = "memorize"

            self._service = MemoryService(
                llm_profiles=llm_profiles,
                blob_config={
                    "resources_dir": str(resources_dir),
                },
                database_config={
                    "metadata_store": {
                        "provider": "sqlite",
                        "dsn": sqlite_dsn,
                    },
                },
                memorize_config={
                    "enable_item_reinforcement": True,
                    "memory_types": ["profile", "event", "knowledge", "behavior"],
                    # Use fast (Haiku) for preprocessing — it's a mechanical task
                    # (conversation segmentation + summarization) where Haiku is
                    # faster and more reliable.  Sonnet can misinterpret technical
                    # conversations as instructions, generating long off-topic
                    # responses that exceed the per-call timeout.
                    "preprocess_llm_profile": fast_profile,
                    # Unless OpenAI also takes the embeddings, every model
                    # call of memory work goes through Anthropic — use Haiku
                    # for extraction too to avoid saturating the rate-limit
                    # budget. (Local embeddings call no API at all.)
                    "memory_extract_llm_profile": (
                        fast_profile if embedder != "openai"
                        else memorize_profile
                    ),
                    "category_update_llm_profile": fast_profile,
                    # Pass Nerve's configured categories to memU so the LLM
                    # prompt only shows categories that actually exist in the
                    # name→ID mapping.  Without this, memU's 10 hard-coded
                    # defaults leak into the prompt while the mapping only
                    # contains Nerve's categories — causing lookup mismatches.
                    **(
                        {"memory_categories": [
                            {"name": c.name, "description": c.description}
                            for c in self.config.memory.categories
                        ]}
                        if self.config.memory.categories
                        else {}  # no Nerve categories → use memU defaults
                    ),
                    "memory_type_prompts": {
                        "event": {
                            "rules": {"ordinal": 30, "prompt": _EVENT_CUSTOM_RULES},
                            "examples": {"ordinal": 60, "prompt": _EVENT_CUSTOM_EXAMPLES},
                        },
                        # Knowledge prompt override disabled — needs tuning to avoid
                        # rejecting project-specific assistant-reported knowledge.
                        # See _KNOWLEDGE_CUSTOM_RULES / _KNOWLEDGE_CUSTOM_EXAMPLES.
                    },
                },
                # With an embedder, recall() runs Nerve's hybrid search and
                # memU's retrieve workflow is not used; "rag" keeps memU's
                # own vector paths consistent with that.
                retrieve_config={
                    "method": "llm" if embedder == "none" else "rag",
                    "route_intention": False,
                    "sufficiency_check": False,
                    "resource": {"enabled": False},
                    # Use Haiku for LLM-based ranking — cheaper and avoids
                    # sharing Sonnet's rate-limit budget with the main agent.
                    **({"llm_ranking_llm_profile": fast_profile}
                       if embedder == "none" else {}),
                },
            )
            self._available = True
            self._metrics.service_available = True
            self._metrics.initialized_at = datetime.now(timezone.utc).isoformat()
            logger.info("memU service initialized with SQLite at %s", sqlite_dsn)

            # Per-connection pragmas (busy_timeout, synchronous=NORMAL).
            self._attach_engine_pragmas()

            # Hot-path indexes memu-py's schema is missing (idempotent; the
            # first run on a large corpus pays a one-time build). Must run
            # after MemoryService init so the tables exist.
            item_table = getattr(
                getattr(
                    getattr(self._service.database, "memory_item_repo", None),
                    "_memory_item_model",
                    None,
                ),
                "__tablename__",
                None,
            ) or "memu_memory_items"
            self._ensure_sqlite_indexes(sqlite_dsn, item_table)
            # Keyword leg of hybrid recall: an FTS5 table kept in step with
            # the items table by triggers.  Cheap to keep even without an
            # embedder, so it is always there when one is switched on.
            self._ensure_fts_index(sqlite_dsn, item_table)

            # ── Local embedder injection ──
            # Before anything embeds (category sync below creates missing
            # categories with a vector).
            if embedder == "local":
                self._inject_local_embedder()

            # ── Messages API client injection ──
            # Replace the OpenAISDKClient chat clients with Messages API
            # clients when that API is in use, and give the remaining OpenAI
            # clients the principal header.  Must happen before any LLM call
            # (warmup, category sync, etc.).
            if messages_api:
                self._inject_chat_clients()
            self._name_system_principal(messages_api=messages_api)
            # No-LLM memory: every chat profile refuses, so nothing in memU
            # can reach a model (warm-up skips clients it cannot ping).
            if self._verbatim:
                self._inject_refusing_clients()

            await self._ensure_categories()

            # Mark categories as ready so memU's _initialize_categories
            # doesn't re-embed all default categories on every memorize().
            self._service._context.categories_ready = True

            # Populate category name→ID mapping from DB.
            # _initialize_categories (which normally does this) is skipped
            # because we set categories_ready=True above.  On restart,
            # _ensure_categories also skips categories that already exist,
            # so the mapping would stay empty without this block.
            ctx = self._service._get_context()
            ctx.category_ids = []
            ctx.category_name_to_id = {}
            for cat_id, cat in self._service.database.memory_category_repo.categories.items():
                ctx.category_ids.append(cat.id)
                ctx.category_name_to_id[cat.name.lower()] = cat.id
            if ctx.category_name_to_id:
                logger.info(
                    "Populated category mapping: %d categories",
                    len(ctx.category_name_to_id),
                )

            # When no embedding provider is configured, replace the
            # memorize pipeline's "categorize_items" step with one that
            # stores items and resources with embedding=None.  This
            # avoids KeyError on the missing "embedding" LLM profile.
            if embedder == "none":
                from memu.workflow.step import WorkflowStep as _WfStep

                _svc = self._service

                async def _categorize_no_embed(
                    state: dict, step_context: Any,
                ) -> dict:
                    svc_ctx = state["ctx"]
                    store = state["store"]
                    modality = state["modality"]
                    local_path = state["local_path"]
                    resources: list = []
                    items: list = []
                    relations: list = []
                    category_updates: dict[str, list[tuple[str, str]]] = {}
                    user_scope = state.get("user", {})

                    for plan in state.get("resource_plans", []):
                        caption_text = (plan.get("caption") or "").strip() or None
                        res = store.resource_repo.create_resource(
                            url=plan["resource_url"],
                            modality=modality,
                            local_path=local_path,
                            caption=caption_text,
                            embedding=None,
                            user_data=dict(user_scope or {}),
                        )
                        resources.append(res)

                        entries = plan.get("entries") or []
                        if not entries:
                            continue

                        reinforce = _svc.memorize_config.enable_item_reinforcement
                        for memory_type, summary_text, cat_names in entries:
                            item = store.memory_item_repo.create_item(
                                resource_id=res.id,
                                memory_type=memory_type,
                                summary=summary_text,
                                embedding=None,
                                user_data=dict(user_scope or {}),
                                reinforce=reinforce,
                            )
                            items.append(item)
                            if reinforce and item.extra.get(
                                "reinforcement_count", 1,
                            ) > 1:
                                continue
                            mapped = _svc._map_category_names_to_ids(
                                cat_names, svc_ctx,
                            )
                            for cid in mapped:
                                relations.append(
                                    store.category_item_repo.link_item_category(
                                        item.id, cid,
                                        user_data=dict(user_scope or {}),
                                    )
                                )
                                category_updates.setdefault(cid, []).append(
                                    (item.id, summary_text),
                                )

                    state.update({
                        "resources": resources,
                        "items": items,
                        "relations": relations,
                        "category_updates": category_updates,
                    })
                    return state

                self._service.replace_step(
                    target_step_id="categorize_items",
                    new_step=_WfStep(
                        step_id="categorize_items",
                        role="categorize",
                        handler=_categorize_no_embed,
                        requires={
                            "resource_plans", "ctx", "store",
                            "local_path", "modality", "user",
                        },
                        produces={
                            "resources", "items",
                            "relations", "category_updates",
                        },
                        capabilities={"db"},
                    ),
                    pipeline="memorize",
                )
                logger.info(
                    "No embedding provider — replaced memorize categorize_items "
                    "step (embeddings disabled, using LLM-based recall)"
                )

            # Warm up the LLM clients.  The first HTTP request on a fresh
            # connection can hang (HTTP/2 negotiation issue with Cloudflare,
            # or cold Bedrock endpoint).  A cheap throwaway call here forces
            # the connection open so real memorize calls don't stall.
            #
            # Not without a credential: an instance that has not finished setup
            # would otherwise make three 401s against the API on every boot.
            warm_profiles = (
                ("memorize", "fast", "default")
                if self.config.credential_available() else ()
            )
            if not warm_profiles:
                logger.info(
                    "memU: no model provider configured yet — skipping LLM "
                    "warm-up; memory works once setup is finished at /setup",
                )
            for profile in warm_profiles:
                try:
                    client = self._service._get_llm_base_client(profile)
                    if isinstance(client, _AnthropicLLMClient):
                        await asyncio.wait_for(
                            client.chat("ping", max_tokens=1),
                            timeout=15,
                        )
                        logger.debug("Warmed up Messages API LLM client: %s", profile)
                    elif hasattr(client, "client"):  # OpenAISDKClient
                        await asyncio.wait_for(
                            client.client.chat.completions.create(
                                model=client.chat_model,
                                messages=[{"role": "user", "content": "ping"}],
                                max_tokens=1,
                            ),
                            timeout=15,
                        )
                        logger.debug("Warmed up LLM client: %s", profile)
                except Exception as e:
                    logger.debug("LLM client warmup for %s: %s", profile, e)

            # --- LLM call logging via interceptor registry ---
            # Uses memU's built-in LLMClientWrapper interceptor hooks which
            # correctly wrap ALL LLM calls (including those routed through
            # _get_step_llm_client).  Interceptors handle logging; the
            # monkey-patching in _instrument_llm_timeouts() handles per-call
            # timeouts (it works because LLMClientWrapper.chat() delegates
            # to self._client.chat() which resolves the instance attribute).

            def _on_llm_before(ctx, request_view):
                logger.info(
                    "memU LLM call [%s/%s]: %s, prompt=%d chars",
                    ctx.profile, ctx.step_id or "?",
                    request_view.kind, request_view.input_chars or 0,
                )

            def _on_llm_after(ctx, request_view, response_view, usage):
                logger.info(
                    "memU LLM done [%s/%s]: %.0fms, response=%d chars",
                    ctx.profile, ctx.step_id or "?",
                    usage.latency_ms or 0, response_view.output_chars or 0,
                )

            def _on_llm_error(ctx, request_view, error, usage):
                logger.error(
                    "memU LLM error [%s/%s]: %s after %.0fms (prompt=%d chars)",
                    ctx.profile, ctx.step_id or "?",
                    error, usage.latency_ms or 0, request_view.input_chars or 0,
                )

            self._service.intercept_before_llm_call(_on_llm_before, name="nerve_llm_log")
            self._service.intercept_after_llm_call(_on_llm_after, name="nerve_llm_log_after")
            self._service.intercept_on_error_llm_call(_on_llm_error, name="nerve_llm_log_error")

            # --- Per-call timeout on base LLM clients ---
            # LLMClientWrapper._invoke() has no built-in call timeout, so a
            # stale HTTP/2 connection can hang forever.  We wrap each base
            # client's .chat() with asyncio.wait_for() so individual calls
            # fail fast instead of blocking the entire pipeline timeout.
            self._instrument_llm_timeouts()

            # Log each workflow step with elapsed time for debugging hangs.
            # Stored on self so memorize_file can report which step is stuck on timeout.
            self._step_timers: dict[str, float] = {}

            def _log_before_step(step_ctx, state):
                step_id = getattr(step_ctx, "step_id", "?")
                self._step_timers[step_id] = time.monotonic()
                resource = getattr(state, "resource_url", None) or getattr(state, "url", None) or ""
                if resource:
                    resource = Path(resource).name
                logger.info("memU step starting: %s%s", step_id, f" [{resource}]" if resource else "")

            def _log_after_step(step_ctx, state):
                step_id = getattr(step_ctx, "step_id", "?")
                t0 = self._step_timers.pop(step_id, None)
                elapsed = f" ({time.monotonic() - t0:.1f}s)" if t0 is not None else ""
                logger.info("memU step finished: %s%s", step_id, elapsed)

            self._service.intercept_before_workflow_step(_log_before_step, name="nerve_step_log")
            self._service.intercept_after_workflow_step(_log_after_step, name="nerve_step_log_after")

            # Preload item/category embeddings into memory so the first
            # recall doesn't pay the 2s JSON-parse cost.
            try:
                self._service.database.memory_item_repo.list_items()
                self._service.database.memory_category_repo.list_categories()

                # Convert cached embeddings from list[float] to numpy float32.
                # Pydantic coerces numpy → list during model construction, so we
                # bypass it with __dict__ assignment after the models are built.
                # This drops ~170 MB of RSS (48 KB → 6 KB per 1536-dim embedding).
                converted = 0
                for item in self._service.database.memory_item_repo.items.values():
                    if item.embedding is not None and not isinstance(item.embedding, np.ndarray):
                        item.__dict__["embedding"] = np.array(item.embedding, dtype=np.float32)
                        converted += 1
                for cat in self._service.database.memory_category_repo.categories.values():
                    if cat.embedding is not None and not isinstance(cat.embedding, np.ndarray):
                        cat.__dict__["embedding"] = np.array(cat.embedding, dtype=np.float32)
                        converted += 1

                # Release the list[float] objects immediately
                self._release_memory()

                # Pre-build the persistent vector index so the first
                # search doesn't pay the full matrix stack.
                _vec_index_for(self._service.database.memory_item_repo)

                # memU's loader leaves each row's extra (reinforcement,
                # content hash) and happened_at out of the cache.
                self._hydrate_item_cache()

                logger.info(
                    "Preloaded %d items and %d categories into vector cache "
                    "(%d embeddings converted to numpy float32)",
                    len(self._service.database.memory_item_repo.items),
                    len(self._service.database.memory_category_repo.categories),
                    converted,
                )
            except Exception as e:
                logger.warning("Failed to preload vector cache: %s", e)

            # Monkey-patch create_item to keep new embeddings as numpy and
            # append them to the persistent vector index.
            from memu.database.sqlite.repositories.memory_item_repo import SQLiteMemoryItemRepo

            if not getattr(SQLiteMemoryItemRepo.create_item, "_nerve_numpy_wrapped", False):
                _original_create_item = SQLiteMemoryItemRepo.create_item

                def _numpy_create_item(self, *args, **kwargs):
                    result = _original_create_item(self, *args, **kwargs)
                    # Convert the newly cached item's embedding to numpy
                    if result and hasattr(result, "id"):
                        cached = self.items.get(result.id)
                        if cached and cached.embedding is not None and not isinstance(cached.embedding, np.ndarray):
                            cached.__dict__["embedding"] = np.array(cached.embedding, dtype=np.float32)
                        idx = _vec_index_note(self)
                        if idx is not None:
                            if cached is not None and cached.embedding is not None:
                                idx.upsert(
                                    result.id, str(cached.memory_type),
                                    cached.embedding,
                                )
                            idx.seen_items_len = len(self.items)
                    return result

                _numpy_create_item._nerve_numpy_wrapped = True  # type: ignore[attr-defined]
                SQLiteMemoryItemRepo.create_item = _numpy_create_item

            # Rows stored without a vector (everything written while no
            # embedder was configured) get one in the background; recall
            # works meanwhile, its keyword leg covering the rest.
            if self._hybrid_recall:
                self._embed_backfill_task = asyncio.get_running_loop().create_task(
                    self._backfill_embeddings(),
                )

            return True

        except ImportError:
            logger.warning("memU not installed — memory recall will be unavailable")
            return False
        except Exception as e:
            logger.error("Failed to initialize memU: %s", e, exc_info=True)
            return False

    async def _ensure_categories(self, categories: list[Any] | None = None) -> None:
        """Create seed categories that don't already exist in the DB.

        ``categories`` defaults to the configured set this bridge was built
        with; :meth:`apply_categories` passes the freshly reloaded one.
        """
        wanted = list(categories) if categories is not None else list(self.config.memory.categories)
        if not self._service or not wanted:
            return

        existing: set[str] = set()
        try:
            cats = self._service.database.memory_category_repo.list_categories()
            for _, cat in cats.items():
                existing.add(getattr(cat, "name", ""))
        except Exception:
            pass

        for cat_cfg in wanted:
            if cat_cfg.name in existing:
                continue
            try:
                # Already on the memU loop (called from _initialize_impl) —
                # invoke the impl directly instead of re-submitting.
                await self._create_category_impl(cat_cfg.name, cat_cfg.description)
            except Exception as e:
                logger.warning("Failed to seed category %s: %s", cat_cfg.name, e)

    # Maximum time (seconds) for a single memorize operation before cancellation.
    # Try to load malloc_trim for returning freed arenas to the OS.
    # On glibc (Linux), Python's arena allocator holds freed pages;
    # malloc_trim(0) forces them back, preventing RSS ratcheting.
    _libc = None
    try:
        _libc = ctypes.CDLL("libc.so.6")
    except OSError:
        pass

    @staticmethod
    def _malloc_trim() -> None:
        """Hand freed glibc arenas back to the OS. Cheap; never raises."""
        if MemUBridge._libc is not None:
            try:
                MemUBridge._libc.malloc_trim(0)
            except Exception:
                pass

    @staticmethod
    def _release_memory() -> None:
        """Force a full Python GC and return freed pages to the OS.

        The full collection walks the whole heap and stops every Python thread
        for the duration, so callers must be rare or tolerate a pause. Use
        :meth:`_trim_memory` on hot paths.
        """
        gc.collect()
        MemUBridge._malloc_trim()

    @staticmethod
    def _trim_memory() -> None:
        """Collect the young generations and return freed pages to the OS.

        Reclaims the cycles a just-finished memorize leaves behind without
        walking the long-lived heap, so it is cheap enough to run per file.
        """
        gc.collect(1)
        MemUBridge._malloc_trim()

    _MEMORIZE_TIMEOUT = 300
    # Number of retry attempts after a timeout.
    _MEMORIZE_MAX_RETRIES = 2
    # Base delay (seconds) before retrying after a timeout.
    # Each retry doubles: 15s, 30s.
    _MEMORIZE_RETRY_DELAY = 15
    # Per-call timeout for individual LLM requests (chat, embed, etc.).
    _LLM_CALL_TIMEOUT = 120

    # _resolve_event_dates_sync scoping. Only items created within this
    # window that were never stamped with ``extra.mentioned_at`` are swept.
    # Historically the sweep matched EVERY ``happened_at IS NULL`` row —
    # and non-events keep happened_at NULL *by design*, so each conversation
    # memorize rewrote the entire non-event corpus in one write transaction
    # (388K rows / minutes holding the SQLite write lock on a large fleet
    # instance, starving every concurrent memorize into "database is
    # locked"). The window covers items persisted by this or a recently
    # cancelled pipeline; the cap bounds the worst case.
    _DATE_SWEEP_WINDOW_HOURS = 24
    _DATE_SWEEP_MAX_ROWS = 2000
    _DATE_SWEEP_COMMIT_EVERY = 500

    def _chat_uses_messages_api(self) -> bool:
        """Whether memU's chat profiles use the Messages API.

        Always with Bedrock, which serves no ``/chat/completions``. Otherwise
        when ``memory.chat_api`` is ``messages``; the default keeps memU's own
        OpenAI client on ``/chat/completions``.
        """
        return self.config.provider.is_bedrock or self.config.memory.chat_api == "messages"

    def _make_chat_client(self, chat_model: str) -> _AnthropicLLMClient:
        """Create a Messages API chat client from Nerve's provider config.

        Bedrock, the proxy, ``anthropic_base_url`` or api.anthropic.com, as
        for Nerve's other Anthropic clients. In external mode its requests
        name the system actor as principal.

        SDK retries are off, as on memU's OpenAI clients: the chat wrapper of
        :meth:`_instrument_llm_timeouts` retries 429 and 5xx. Bedrock keeps
        the SDK's retries, which also cover a dropped connection.
        """
        import anthropic

        return _AnthropicLLMClient(
            chat_model=chat_model,
            client=self.config.create_async_anthropic_client(
                timeout=anthropic.Timeout(self._LLM_CALL_TIMEOUT, connect=10.0),
                max_retries=None if self.config.provider.is_bedrock else 0,
            ),
        )

    def _inject_chat_clients(self) -> None:
        """Replace memU's OpenAISDKClient chat clients with Messages API ones.

        memU makes an OpenAISDKClient for each profile, which would send the
        chat profiles to ``/chat/completions``. The embedding profile keeps
        its OpenAI client. Called after MemoryService init and after a reset,
        when :meth:`_chat_uses_messages_api`.
        """
        for name, cfg in self._service.llm_profiles.profiles.items():
            if name == "embedding":
                continue
            self._service._llm_clients[name] = self._make_chat_client(cfg.chat_model)
            logger.info("Injected Messages API LLM client for profile '%s' (model=%s)", name, cfg.chat_model)

    def _name_system_principal(self, *, messages_api: bool = False) -> None:
        """Make memU's OpenAI clients name the system actor.

        memU makes these clients and gives them no headers. In external mode
        their requests name the system actor as principal, as the Messages
        API clients do. The embedding profile names it too when it goes to
        ``memory.embed_base_url``; sent to the OpenAI API it gets no header.
        With ``messages_api`` the chat profiles are Messages API clients, and
        only the embedding profile is an OpenAI client.
        """
        headers = system_inference_headers()
        if not headers:
            return
        for name in self._service.llm_profiles.profiles:
            if name == "embedding":
                if not self.config.memory.embed_base_url:
                    continue
            elif messages_api:
                continue
            client = self._service._get_llm_base_client(name)
            inner = getattr(client, "client", None)  # OpenAISDKClient.client = AsyncOpenAI
            if inner is not None:
                client.client = inner.with_options(default_headers=headers)

    def _instrument_llm_timeouts(self) -> None:
        """Configure per-call timeouts on LLM clients (two layers).

        Layer 1: httpx-level timeout on the AsyncOpenAI transport.  This
        catches unresponsive API calls at the socket level and raises
        openai.APITimeoutError with a descriptive message.

        Layer 2: asyncio.wait_for() wrapper on the base client's .chat()
        method.  Safety net in case the httpx timeout doesn't fire
        (e.g. the coroutine is stuck in Python code, not I/O).
        It works because LLMClientWrapper.chat() delegates to
        self._client.chat() which resolves the instance attribute we set.
        """
        import httpx as _httpx

        for profile in ("memorize", "fast", "default"):
            try:
                client = self._service._get_llm_base_client(profile)

                # --- Layer 1: httpx timeout + disable SDK retries ---
                # (Messages API clients get theirs when made; skip Layer 1 for them)
                if not isinstance(client, _AnthropicLLMClient):
                    inner = getattr(client, "client", None)  # OpenAISDKClient.client = AsyncOpenAI
                    if inner is not None:
                        inner.timeout = _httpx.Timeout(
                            self._LLM_CALL_TIMEOUT,
                            connect=10.0,
                        )
                        # The OpenAI SDK defaults to max_retries=2 and 600s timeout.
                        # With our 120s asyncio.wait_for wrapper, SDK retries just
                        # waste time inside a doomed coroutine.  Disable them so the
                        # httpx timeout fires cleanly and propagates immediately.
                        inner.max_retries = 0

                # --- Layer 2: asyncio.wait_for wrapper ---
                if not callable(getattr(client, "chat", None)):
                    continue
                # Skip if already wrapped (e.g. after a retry reset)
                if getattr(client.chat, "_nerve_timeout_wrapped", False):
                    continue
                original_chat = client.chat
                # The temperature value that leaves the field out of the
                # request. memU's OpenAI client sends None as JSON null, so it
                # needs the SDK's ``omit`` sentinel. The Bedrock client sends
                # no temperature at all.
                from openai import omit as no_temperature

                async def _timeout_chat(
                    prompt, *, max_tokens=None, system_prompt=None, temperature=0.2,
                    _orig=original_chat, _prof=profile,
                    _model=str(getattr(client, "chat_model", "") or ""),
                    _omit=no_temperature,
                ):
                    # Anthropic API requires max_tokens >= 1; memU sometimes
                    # omits it.  Default to 4096 to prevent 400 errors.
                    if max_tokens is None:
                        max_tokens = 4096

                    async def _chat_once():
                        # Claude 5 and later reject temperature (see
                        # _sends_temperature). A model whose id the check
                        # cannot read may reject it too: on that 400, record
                        # the id and send the same request without it.
                        temp = temperature if _sends_temperature(_model) else _omit
                        try:
                            return await _orig(
                                prompt,
                                max_tokens=max_tokens,
                                system_prompt=system_prompt,
                                temperature=temp,
                            )
                        except Exception as exc:
                            if temp is _omit or not _is_temperature_rejected(exc):
                                raise
                        _TEMPERATURE_REJECTED.add(_model)
                        logger.warning(
                            "memU LLM [%s]: model %s rejects temperature; "
                            "sending without it from now on", _prof, _model,
                        )
                        return await _orig(
                            prompt,
                            max_tokens=max_tokens,
                            system_prompt=system_prompt,
                            temperature=_omit,
                        )

                    # memU otherwise fails fast with SDK retries disabled
                    # (see max_retries=0 above), so a transient proxy/auth blip
                    # (503/429/auth_unavailable) that the agent SDK rides out via
                    # its own retries takes memory down instead. Retry with
                    # backoff on transient errors only; keep the per-attempt
                    # wait_for so genuine hangs still fail fast. The schedule
                    # is long enough to ride out sustained rate-limit storms
                    # (e.g. a shared Bedrock guardrail TPS quota under fleet
                    # load), and jittered so concurrent pipelines don't
                    # re-collide in lockstep.
                    _RETRY_BACKOFFS = (1.0, 3.0, 8.0, 20.0)
                    for _attempt in range(len(_RETRY_BACKOFFS) + 1):
                        t0 = time.monotonic()
                        try:
                            return await asyncio.wait_for(
                                _chat_once(),
                                timeout=self._LLM_CALL_TIMEOUT,
                            )
                        except asyncio.TimeoutError:
                            elapsed = time.monotonic() - t0
                            in_flight = len(self._metrics.in_flight)
                            # Dump httpx connection pool state for diagnosis
                            pool_info = "unknown"
                            try:
                                base = self._service._llm_clients.get(_prof)
                                # OpenAISDKClient.client, _AnthropicLLMClient._client
                                sdk = getattr(base, "client", None) or getattr(base, "_client", None)
                                transport = getattr(sdk, "_client", None)
                                pool = getattr(transport, "_pool", None) or getattr(transport, "_transport", None)
                                if pool:
                                    pool_info = repr(pool)
                            except Exception:
                                pass
                            logger.error(
                                "memU LLM HUNG [%s]: no response after %.0fs "
                                "(prompt=%d chars, in_flight=%d, pool=%s)",
                                _prof, elapsed, len(prompt),
                                in_flight, pool_info,
                            )
                            raise
                        except Exception as _e:
                            # Transient proxy/auth blip → retry with backoff.
                            # Anything else (or the final transient failure) is
                            # re-raised so the recall/memorize layer can surface
                            # it loudly as MemoryBackendUnavailable.
                            if _is_transient_llm_error(_e) and _attempt < len(_RETRY_BACKOFFS):
                                _delay = _RETRY_BACKOFFS[_attempt]
                                # Honor an explicit Retry-After when present
                                # (capped — a huge server value must not park
                                # the pipeline).
                                try:
                                    _hdrs = getattr(
                                        getattr(_e, "response", None), "headers", None,
                                    )
                                    _ra = float(_hdrs.get("retry-after")) if _hdrs and _hdrs.get("retry-after") else 0.0
                                    if _ra > 0:
                                        _delay = max(_delay, min(_ra, 60.0))
                                except (TypeError, ValueError, AttributeError):
                                    pass
                                _delay *= 0.75 + random.random() * 0.5  # ±25% jitter
                                logger.warning(
                                    "memU LLM transient error [%s] attempt %d/%d: %s — retrying in %.1fs",
                                    _prof, _attempt + 1, len(_RETRY_BACKOFFS) + 1, _e, _delay,
                                )
                                await asyncio.sleep(_delay)
                                continue
                            raise

                _timeout_chat._nerve_timeout_wrapped = True  # type: ignore[attr-defined]
                client.chat = _timeout_chat  # type: ignore[method-assign]
                logger.info("Configured %ds timeout on LLM client: %s", self._LLM_CALL_TIMEOUT, profile)
            except Exception as e:
                logger.warning("Could not configure LLM client %s: %s", profile, e)

    @staticmethod
    def _is_llm_timeout(exc: Exception) -> bool:
        """Check if exception is an LLM-level timeout (not a logic error).

        Transport-level timeouts raise the SDK's APITimeoutError (anthropic
        for the chat clients, openai for embeddings) or httpx.TimeoutException,
        which should trigger retry, not immediate failure.
        """
        import anthropic
        import httpx as _httpx
        import openai

        return isinstance(
            exc,
            (_httpx.TimeoutException, anthropic.APITimeoutError, openai.APITimeoutError),
        )

    async def _probe_api_health(self, profile: str = "fast") -> str:
        """Quick health check against the API after a timeout.

        Sends a tiny request on the 'fast' profile (Haiku) to distinguish
        between API-wide outage vs. model-specific throttling.  Returns a
        short diagnostic string for the log.
        """
        try:
            client = self._service._get_llm_base_client(profile)
            t0 = time.monotonic()
            if isinstance(client, _AnthropicLLMClient):
                await asyncio.wait_for(
                    client.chat("ping", max_tokens=1),
                    timeout=15,
                )
            elif hasattr(client, "client"):
                await asyncio.wait_for(
                    client.client.chat.completions.create(
                        model=client.chat_model,
                        messages=[{"role": "user", "content": "ping"}],
                        max_tokens=1,
                    ),
                    timeout=15,
                )
            else:
                return "unknown (no SDK client)"
            elapsed = time.monotonic() - t0
            return f"ok ({profile}/{client.chat_model} responded in {elapsed:.1f}s)"
        except Exception as e:
            return f"FAIL ({profile}: {type(e).__name__}: {e})"

    async def _reset_llm_clients(self) -> None:
        """Evict cached LLM clients and force fresh HTTP connections.

        Proxy: the clients (and their httpx transports) live on the memU
        event loop, so the reset must run there.
        """
        await self._submit(self._reset_llm_clients_impl())

    async def _reset_llm_clients_impl(self) -> None:
        """Reset LLM clients (memU loop).

        After a timeout the API may be rate-limiting, overloaded, or the
        connection may be stale.  We close the transport, evict the cached
        client so _get_llm_base_client() creates a new one, then re-apply
        per-call timeouts.
        """
        messages_api = self._chat_uses_messages_api()

        # Probe API health before resetting — helps diagnose whether the
        # issue is model-specific throttling vs. API-wide outage.
        health = await self._probe_api_health("fast")
        logger.info("API health probe before reset: %s", health)

        for profile in ("memorize", "fast", "default"):
            try:
                client = self._service._llm_clients.get(profile)
                if client is None:
                    continue
                # Close the underlying transport
                if isinstance(client, _AnthropicLLMClient):
                    await client.close()
                else:
                    inner = getattr(client, "client", None)  # OpenAISDKClient
                    http = getattr(inner, "_client", None) or getattr(inner, "http_client", None)
                    if http:
                        if hasattr(http, "aclose"):
                            try:
                                await http.aclose()
                            except Exception:
                                pass  # Best-effort async close
                        elif hasattr(http, "close"):
                            http.close()
                # Evict so next access creates a fresh client
                del self._service._llm_clients[profile]
                logger.info("Evicted stale LLM client for profile '%s'", profile)
            except Exception as e:
                logger.warning("Could not reset LLM client for '%s': %s", profile, e)

        # Re-inject Messages API clients when that API is in use (memU's
        # _get_llm_base_client would recreate OpenAISDK ones). memU
        # recreates the OpenAI clients without the principal header.
        if messages_api:
            self._inject_chat_clients()
        self._name_system_principal(messages_api=messages_api)

        # Re-apply per-call timeouts on the fresh clients
        self._instrument_llm_timeouts()

        # Warm up the new clients — the first HTTP/2 request on a fresh
        # AsyncOpenAI→httpx connection can stall.  A cheap throwaway call
        # forces the connection open before the real memorize call.
        for profile in ("memorize", "fast"):
            try:
                client = self._service._get_llm_base_client(profile)
                if isinstance(client, _AnthropicLLMClient):
                    # Messages API warmup — use the adapter's chat method directly
                    await asyncio.wait_for(
                        client.chat("ping", max_tokens=1),
                        timeout=15,
                    )
                    logger.info("Warmed up Messages API LLM client after reset: %s", profile)
                elif hasattr(client, "client"):
                    await asyncio.wait_for(
                        client.client.chat.completions.create(
                            model=client.chat_model,
                            messages=[{"role": "user", "content": "ping"}],
                            max_tokens=1,
                        ),
                        timeout=15,
                    )
                    logger.info("Warmed up LLM client after reset: %s", profile)
            except Exception as e:
                logger.warning("LLM warmup after reset for %s: %s", profile, e)

    async def memorize_file(self, file_path: str, modality: str = "document", source: str = "bridge") -> bool:
        """Memorize a local file by its absolute path."""
        if not self._available or not self._service:
            return False
        if self._verbatim:
            # No extraction: the file's text as embedded chunks.
            op_id = self._metrics.begin_op("memorize_file", file_path)
            try:
                count = await asyncio.wait_for(
                    self._submit(self._index_document_chunks_impl(file_path, modality)),
                    timeout=self._MEMORIZE_TIMEOUT,
                )
            except Exception as exc:
                self._metrics.end_op(op_id, success=False, error=str(exc))
                logger.error("Indexing %s failed: %s", file_path, exc)
                return False
            self._metrics.end_op(op_id, success=True)
            await self._audit("file_indexed", "resource", file_path, source, {"chunks": count})
            return True

        file_size = -1
        try:
            file_size = Path(file_path).stat().st_size
        except OSError:
            pass

        attempt = 0
        last_error = ""
        locked_exc: Exception | None = None

        while attempt <= self._MEMORIZE_MAX_RETRIES:
            op_id = self._metrics.begin_op("memorize_file", file_path)
            label = f"(attempt {attempt + 1}/{self._MEMORIZE_MAX_RETRIES + 1})" if attempt > 0 else ""

            try:
                logger.info(
                    "memU memorize_file starting %sfor %s (%d bytes, modality=%s)",
                    label + " " if label else "", file_path, file_size, modality,
                )
                t0 = time.monotonic()

                # The memorize pipeline interleaves async LLM calls with
                # synchronous SQLite writes and numpy work — run it on the
                # dedicated memU loop.  Cancellation (wait_for timeout)
                # propagates through _submit to the memU-loop task.
                response = await asyncio.wait_for(
                    self._submit(self._service.memorize(
                        resource_url=file_path,
                        modality=modality,
                    )),
                    timeout=self._MEMORIZE_TIMEOUT,
                )

                elapsed = time.monotonic() - t0
                logger.info("Indexed file: %s (%.1fs)", file_path, elapsed)
                self._metrics.end_op(op_id, success=True)
                await self._audit("file_indexed", "resource", file_path, source)

                # Fire-and-forget: filter out generic knowledge items (opt-in)
                if self.config.memory.knowledge_filter and response:
                    knowledge_items = [
                        item for item in response.get("items", [])
                        if item.get("memory_type") == "knowledge"
                    ]
                    if knowledge_items:
                        asyncio.create_task(
                            self._filter_knowledge_items(knowledge_items),
                            name=f"filter-knowledge-{Path(file_path).name}",
                        )

                # A full collection holds the GIL, so it stalls the event loop
                # even from a worker thread; only the young generations go here.
                await asyncio.to_thread(self._trim_memory)
                return True

            except asyncio.TimeoutError:
                elapsed = time.monotonic() - t0
                # Report which memU pipeline step was still running when we timed out
                now_mono = time.monotonic()
                stuck_steps = [
                    f"{step_id} (running {now_mono - t:.0f}s)"
                    for step_id, t in getattr(self, "_step_timers", {}).items()
                ]
                stuck_info = "; stuck on: " + ", ".join(stuck_steps) if stuck_steps else ""
                # Use actual elapsed time — the TimeoutError may come from the
                # inner per-call timeout (120s) rather than the outer pipeline
                # timeout (300s).
                last_error = f"timeout after {elapsed:.0f}s{stuck_info}"
                # Clear stale step timers from the cancelled pipeline
                if hasattr(self, "_step_timers"):
                    self._step_timers.clear()

                logger.error(
                    "memU memorize_file timed out after %.0fs %sfor %s (%d bytes)%s",
                    elapsed, label + " " if label else "",
                    file_path, file_size, stuck_info,
                )
                self._metrics.end_op(op_id, success=False, error=last_error)

                if attempt < self._MEMORIZE_MAX_RETRIES:
                    # Exponential backoff: base_delay * 2^attempt
                    delay = self._MEMORIZE_RETRY_DELAY * (2 ** attempt)
                    logger.info(
                        "Resetting LLM clients and retrying in %ds...", delay,
                    )
                    await self._reset_llm_clients()
                    await asyncio.sleep(delay)

            except Exception as e:
                # Check if this is an LLM timeout that propagated as a
                # non-asyncio exception (e.g. openai.APITimeoutError from
                # the httpx-level timeout).
                if self._is_llm_timeout(e):
                    elapsed = time.monotonic() - t0
                    now_mono = time.monotonic()
                    stuck_steps = [
                        f"{step_id} (running {now_mono - t:.0f}s)"
                        for step_id, t in getattr(self, "_step_timers", {}).items()
                    ]
                    stuck_info = "; stuck on: " + ", ".join(stuck_steps) if stuck_steps else ""
                    last_error = f"LLM timeout after {elapsed:.0f}s: {e}{stuck_info}"
                    if hasattr(self, "_step_timers"):
                        self._step_timers.clear()
                    logger.error(
                        "memU memorize_file LLM timeout after %.0fs %sfor %s (%d bytes): %s%s",
                        elapsed, label + " " if label else "",
                        file_path, file_size, e, stuck_info,
                    )
                    self._metrics.end_op(op_id, success=False, error=last_error)

                    if attempt < self._MEMORIZE_MAX_RETRIES:
                        delay = self._MEMORIZE_RETRY_DELAY * (2 ** attempt)
                        logger.info("Resetting LLM clients and retrying in %ds...", delay)
                        await self._reset_llm_clients()
                        await asyncio.sleep(delay)
                elif _is_sqlite_locked_error(e):
                    # SQLite write-lock contention: another writer held the
                    # database past busy_timeout. The write did not happen,
                    # so retrying the pipeline is safe (semantic dedup
                    # absorbs re-extracted items). No LLM client reset —
                    # this is a DB-side condition.
                    elapsed = time.monotonic() - t0
                    last_error = f"database locked after {elapsed:.0f}s: {e}"
                    locked_exc = e
                    logger.error(
                        "memU memorize_file hit SQLite lock contention %sfor %s: %s",
                        label + " " if label else "", file_path, e,
                    )
                    self._metrics.end_op(op_id, success=False, error=last_error)
                    if attempt < self._MEMORIZE_MAX_RETRIES:
                        delay = self._MEMORIZE_RETRY_DELAY * (2 ** attempt)
                        logger.info("Retrying after lock contention in %ds...", delay)
                        await asyncio.sleep(delay)
                else:
                    last_error = str(e)
                    logger.error("memU memorize_file failed %sfor %s: %s", label + " " if label else "", file_path, e)
                    self._metrics.end_op(op_id, success=False, error=last_error)
                    # Distinguish a transient backend outage from a genuine
                    # failure so the tool layer can tell the agent memory is
                    # DOWN (not that the write silently "didn't happen").
                    if _is_transient_llm_error(e):
                        raise MemoryBackendUnavailable(f"memory backend unavailable: {e}") from e
                    return False

            attempt += 1

        logger.error("memU memorize_file gave up after %d attempts for %s", attempt, file_path)
        await asyncio.to_thread(self._release_memory)
        if locked_exc is not None:
            # Exhausted retries on lock contention: surface loudly so the
            # tool layer reports "backend busy", not a silent failure.
            raise MemoryBackendUnavailable(
                f"memory backend busy (SQLite write-lock contention): {locked_exc}"
            ) from locked_exc
        return False

    async def memorize_conversation(self, session_id: str, messages: list[dict]) -> bool:
        """Write conversation as JSON then memorize it into memU.

        memU expects conversation files to be a JSON array of
        ``{"role": ..., "content": ..., "created_at": ...}`` dicts so its
        ``format_conversation_for_preprocess`` can segment and index them properly.
        """
        if not messages or not self._available:
            return False
        if self._skips_session(session_id):
            # Handled, not failed: the caller's watermark moves past it.
            logger.info("Not indexing session %s (memory.skip_sessions)", session_id)
            return True

        entries: list[dict[str, str]] = []
        earliest_ts: str | None = None
        for msg in messages:
            role = msg.get("role", "unknown")
            content = msg.get("content", "")
            if not content:
                continue
            entry: dict[str, str] = {"role": role, "content": content}
            created_at = msg.get("created_at")
            if created_at:
                ts_str = str(created_at)
                entry["created_at"] = ts_str
                if earliest_ts is None or ts_str < earliest_ts:
                    earliest_ts = ts_str
            entries.append(entry)
        if not entries:
            return False

        op_id = self._metrics.begin_op("memorize_conversation", f"session {session_id}")

        now = int(time.time())
        conv_dir = paths.nerve_path("memu-conversations")
        conv_path = conv_dir / f"session-{session_id}-{now}.json"

        def _write_conversation() -> int:
            """JSON-encode and write the conversation (off the event loop —
            10K messages serialize to multiple MB)."""
            paths.ensure_nerve_home()
            conv_dir.mkdir(parents=True, exist_ok=True)
            payload = json.dumps(entries, ensure_ascii=False)
            conv_path.write_text(payload, encoding="utf-8")
            return len(payload.encode("utf-8"))

        payload_bytes = await asyncio.to_thread(_write_conversation)

        try:
            logger.info(
                "Memorizing conversation: session=%s, messages=%d, file=%s (%d bytes)",
                session_id, len(entries), conv_path.name, payload_bytes,
            )
            if self._verbatim:
                # No extraction: the transcript itself, as embedded chunks.
                count = await asyncio.wait_for(
                    self._submit(self._index_conversation_chunks_impl(session_id, entries, str(conv_path))),
                    timeout=self._MEMORIZE_TIMEOUT,
                )
                await self._audit("conversation_indexed", "resource", session_id, "bridge", {
                    "message_count": len(entries), "chunks": count,
                })
                self._metrics.end_op(op_id, success=True)
                return True
            ok = await self.memorize_file(str(conv_path), modality="conversation")

            # memU doesn't set happened_at from conversation timestamps.
            # Resolve dates: events get LLM-resolved dates, non-events stay NULL.
            # Always attempt this — even on timeout, memU may have partially
            # persisted items before the pipeline was cancelled.
            if earliest_ts:
                try:
                    await self._resolve_event_dates(earliest_ts)
                except Exception as e:
                    logger.warning("Event date resolution failed: %s", e)

            if ok:
                await self._audit("conversation_indexed", "resource", session_id, "bridge", {
                    "message_count": len(entries),
                })
            else:
                # Propagate the underlying memorize_file error for diagnostics
                file_stats = self._metrics.ops.get("memorize_file")
                underlying = file_stats.last_error if file_stats and file_stats.last_error else "unknown"
                error_msg = f"memorize_file failed: {underlying}"
                logger.warning("memorize_conversation failed for session %s: %s", session_id, error_msg)
                self._metrics.end_op(op_id, success=False, error=error_msg)
                return False

            self._metrics.end_op(op_id, success=True)
            return True
        except Exception as e:
            self._metrics.end_op(op_id, success=False, error=str(e))
            raise

    async def _resolve_event_dates(self, conversation_ts: str) -> None:
        """Resolve happened_at for newly indexed items using LLM for events.

        - Event items: LLM resolves actual date from content (future events
          get conversation_date since the "event" is the planning/scheduling).
        - Non-event items: happened_at stays NULL (timeless facts).
        - All items: extra.mentioned_at = conversation date.

        Runs synchronous work (sqlite3 + Anthropic API) in a dedicated thread
        pool so it cannot starve the default asyncio executor.

        Never with ``memory.extraction: none``: no model is called there, and
        the no-LLM writes set their own dates.
        """
        if self._verbatim:
            return
        loop = asyncio.get_running_loop()
        await loop.run_in_executor(
            self._blocking_pool, self._resolve_event_dates_sync, conversation_ts,
        )

    def _resolve_event_dates_sync(self, conversation_ts: str) -> None:
        """Synchronous implementation of event date resolution.

        Scoped to recent, never-stamped items (see the ``_DATE_SWEEP_*``
        constants): non-events keep ``happened_at`` NULL forever, so an
        unscoped ``happened_at IS NULL`` sweep grows with the corpus and
        rewrites every non-event row on every conversation memorize —
        holding the SQLite write lock for minutes on a large database.
        The ``mentioned_at`` substring guard also makes the sweep
        idempotent: an item is stamped once, when first seen, instead of
        being rewritten (and its ``mentioned_at`` overwritten) forever.
        """
        import sqlite3

        db_path = self.config.memory.sqlite_dsn.replace("sqlite:///", "")
        try:
            db = sqlite3.connect(db_path, timeout=30)
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA busy_timeout=30000")
            db.execute("PRAGMA synchronous=NORMAL")

            cutoff = (
                datetime.now(timezone.utc)
                - timedelta(hours=self._DATE_SWEEP_WINDOW_HOURS)
            ).strftime("%Y-%m-%d %H:%M:%S")
            rows = db.execute(
                "SELECT id, memory_type, summary, extra "
                "FROM memu_memory_items "
                "WHERE happened_at IS NULL "
                "  AND (created_at IS NULL OR created_at >= ?) "
                "  AND (extra IS NULL OR instr(extra, '\"mentioned_at\"') = 0) "
                "ORDER BY created_at DESC LIMIT ?",
                (cutoff, self._DATE_SWEEP_MAX_ROWS),
            ).fetchall()

            if not rows:
                db.close()
                return
            if len(rows) >= self._DATE_SWEEP_MAX_ROWS:
                logger.warning(
                    "Event date sweep hit its %d-row cap — stamping the newest slice only",
                    self._DATE_SWEEP_MAX_ROWS,
                )

            # Convert UTC timestamp to user's local date
            try:
                tz = ZoneInfo(self.config.timezone)
                utc_dt = datetime.fromisoformat(conversation_ts)
                conv_date = utc_dt.astimezone(tz).strftime("%Y-%m-%d")
            except Exception:
                conv_date = conversation_ts[:10]

            # Split into event and non-event items
            event_items = [(r["id"], r["summary"]) for r in rows if r["memory_type"] == "event"]
            non_event_ids = [r["id"] for r in rows if r["memory_type"] != "event"]

            # Resolve event dates via LLM
            resolved_dates: dict[str, str | None] = {}
            if event_items:
                try:
                    resolved_dates = self._resolve_dates_via_llm(event_items, conv_date)
                except Exception as e:
                    logger.warning("LLM date resolution failed, falling back to conversation date: %s", e)

            # Update event items + stamp mentioned_at, committing in small
            # batches so the write transaction never holds the write lock
            # long enough to starve concurrent memorize pipelines.
            pending = 0

            def _commit_batch(force: bool = False) -> None:
                nonlocal pending
                if pending and (force or pending >= self._DATE_SWEEP_COMMIT_EVERY):
                    db.commit()
                    pending = 0

            for item_id, summary in event_items:
                happened_at = resolved_dates.get(item_id) or conv_date
                db.execute(
                    "UPDATE memu_memory_items SET happened_at = ? WHERE id = ?",
                    (happened_at, item_id),
                )
                pending += 1
                _commit_batch()

            # Set mentioned_at on ALL swept items (events + non-events)
            for row in rows:
                item_id = row["id"]
                extra = json.loads(row["extra"]) if row["extra"] else {}
                extra["mentioned_at"] = conv_date
                db.execute(
                    "UPDATE memu_memory_items SET extra = ? WHERE id = ?",
                    (json.dumps(extra, ensure_ascii=False), item_id),
                )
                pending += 1
                _commit_batch()

            _commit_batch(force=True)
            db.close()
            logger.debug(
                "Resolved dates for %d items (%d events via LLM, %d non-events left NULL)",
                len(rows), len(event_items), len(non_event_ids),
            )
        except Exception as e:
            logger.warning("Event date resolution failed: %s", e)

    def _get_anthropic_client(self) -> Any:
        """Get or create the shared sync Anthropic client.

        Uses the config factory method which returns AnthropicBedrock
        when provider is "bedrock", or standard Anthropic otherwise.
        """
        if self._anthropic_client is not None:
            return self._anthropic_client
        self._anthropic_client = self.config.create_anthropic_client(timeout=60.0)
        return self._anthropic_client

    def _resolve_dates_via_llm(
        self, items: list[tuple[str, str]], conversation_date: str,
    ) -> dict[str, str | None]:
        """Call Anthropic API to resolve actual happened_at dates for event items.

        Uses the fast_model (Haiku) for this structured extraction task.
        Returns a dict mapping item_id -> resolved ISO date string or None.
        """
        model = self.config.memory.fast_model or self.config.memory.recall_model
        client = self._get_anthropic_client()

        items_text = "\n".join(
            f"{i}. {summary}" for i, (_, summary) in enumerate(items)
        )

        prompt = (
            f"Given these event memory items extracted from a conversation on {conversation_date}, "
            f"determine when each event actually happened or was first mentioned.\n\n"
            f"Rules:\n"
            f"- Past events with specific dates (e.g., 'went hiking on February 5') → return that date\n"
            f"- Future events or plans (e.g., 'scheduled appointment for March 15') → return {conversation_date} "
            f"(the planning/scheduling happened on the conversation date)\n"
            f"- Events on the conversation date → return {conversation_date}\n"
            f"- Undeterminable date → return null\n\n"
            f"Items:\n{items_text}\n\n"
            f"Return ONLY a valid JSON array with one object per item, in the same order:\n"
            f'[{{"happened_at": "YYYY-MM-DD"}}, {{"happened_at": null}}, ...]'
        )

        response = client.messages.create(
            model=model,
            max_tokens=2048,
            messages=[{"role": "user", "content": prompt}],
        )

        result: dict[str, str | None] = {}
        try:
            import re
            text = response_text(response)
            json_match = re.search(r"\[.*\]", text, re.DOTALL)
            if json_match:
                parsed = json.loads(json_match.group())
                for idx, entry in enumerate(parsed):
                    if 0 <= idx < len(items):
                        item_id = items[idx][0]
                        raw = entry.get("happened_at")
                        result[item_id] = self._validate_date_value(raw)
        except Exception as e:
            logger.warning("Failed to parse LLM date resolution response: %s", e)

        return result

    @staticmethod
    def _validate_date_value(raw: Any) -> str | None:
        """Validate and normalize a date value from LLM output.

        The LLM may return bare integers (e.g. 2025), partial dates, or
        other non-standard values.  Only well-formed ISO date strings are
        accepted; everything else is coerced or rejected.
        """
        if raw is None:
            return None
        if isinstance(raw, (int, float)):
            # Bare year like 2025 → "2025-01-01"
            year = int(raw)
            if 1900 <= year <= 2100:
                return f"{year}-01-01"
            return None
        if not isinstance(raw, str):
            return None
        raw = raw.strip()
        if not raw:
            return None
        # Validate it's a parseable date
        try:
            datetime.fromisoformat(raw)
            return raw
        except (ValueError, TypeError):
            return None

    # ------------------------------------------------------------------
    # Post-extraction knowledge relevance filter
    # ------------------------------------------------------------------

    async def _filter_knowledge_items(self, items: list[dict[str, Any]]) -> None:
        """Post-extraction filter: delete generic knowledge items using Haiku.

        Runs as fire-and-forget after memorize() completes.  Items that any
        experienced software engineer would know without project context are
        deleted from the database.
        """
        if not items or not self._available or not self._service:
            return

        try:
            model = self.config.memory.fast_model or self.config.memory.recall_model

            items_text = "\n".join(
                f"{i}. {item.get('summary', '')}"
                for i, item in enumerate(items)
            )

            prompt = (
                "You are a memory quality filter. Review these knowledge items extracted "
                "from a conversation and stored in a personal memory system.\n\n"
                "Identify items that are GENERIC knowledge — facts any experienced software "
                "engineer would know without access to this user's specific projects or environment.\n\n"
                "GENERIC (delete):\n"
                "- Standard programming language features, syntax, standard library behavior\n"
                "- Common CS concepts (hashing, caching, data structures, algorithms)\n"
                "- Well-known framework/library behavior\n"
                "- Standard DevOps facts (Docker, Linux, nginx basics)\n"
                "- Widely documented API behavior of popular libraries\n\n"
                "KEEP:\n"
                "- Project-specific architecture decisions or conventions\n"
                "- Non-obvious gotchas specific to this user's environment\n"
                "- Custom tool behavior, internal API quirks\n"
                "- Integration-specific knowledge unique to the user's setup\n\n"
                f"Items:\n{items_text}\n\n"
                "Return ONLY a JSON array of 0-based indices of GENERIC items to delete.\n"
                "Example: [0, 2, 5]\n"
                "If all items are worth keeping, return: []\n"
                "Return ONLY the JSON array, nothing else."
            )

            loop = asyncio.get_running_loop()
            indices = await loop.run_in_executor(
                self._blocking_pool,
                self._call_knowledge_filter_sync,
                model,
                prompt,
            )

            deleted = 0
            for idx in indices:
                if 0 <= idx < len(items):
                    item_id = items[idx].get("id", "")
                    if item_id:
                        try:
                            await self.delete_item(item_id, source="knowledge_filter")
                            deleted += 1
                            logger.debug(
                                "Knowledge filter: deleted generic item %s: %s",
                                item_id, items[idx].get("summary", "")[:80],
                            )
                        except Exception as e:
                            logger.warning("Knowledge filter: failed to delete %s: %s", item_id, e)

            if deleted:
                logger.info(
                    "Knowledge filter: deleted %d/%d generic items", deleted, len(items),
                )

        except Exception as e:
            logger.warning("Knowledge filter failed (non-fatal): %s", e)

    def _call_knowledge_filter_sync(self, model: str, prompt: str) -> list[int]:
        """Synchronous Haiku call for knowledge filtering (runs in thread pool)."""
        import re as _re

        client = self._get_anthropic_client()
        response = client.messages.create(
            model=model,
            # Thinking counts toward max_tokens, and the 5.5 models think by
            # default.
            max_tokens=2048,
            messages=[{"role": "user", "content": prompt}],
        )

        try:
            text = response_text(response)
            json_match = _re.search(r"\[.*?\]", text, _re.DOTALL)
            if json_match:
                parsed = json.loads(json_match.group())
                if isinstance(parsed, list):
                    return [int(x) for x in parsed if isinstance(x, (int, float))]
        except Exception as e:
            logger.warning("Failed to parse knowledge filter response: %s", e)

        return []

    async def recall(
        self, query: str, limit: int = 10, category_limit: int = 5,
    ) -> list[dict[str, str]]:
        """Recall relevant memories via semantic search.

        Returns a list of dicts with keys: id, type, summary (plus ``name``
        for category hits). Items come first (atomic, full content), followed
        by category hits rendered as short breadcrumbs (``id="cat:<id>"``).

        memU is hierarchical: an item is one atomic fact, a category is a
        rolled-up topic *document* (often 5–20KB) that indexes many items.
        Returning category documents verbatim blows past tool-output size
        limits and duplicates the items, so category hits are reduced to a
        one-line breadcrumb. Drill into a category's items with
        ``expand_category`` / the ``memory_expand_category`` tool.

        Args:
            limit: max item hits to return (full content).
            category_limit: max category breadcrumbs to return.
        """
        if not self._available or not self._service:
            return []
        if not self._hybrid_recall and not self.config.credential_available():
            # Quietly, once per process: a recall with no provider can only
            # fail, and failing on every turn is noise. Hybrid recall asks
            # only the embedder, so it runs without one.
            if not getattr(self, "_said_no_credential", False):
                self._said_no_credential = True
                logger.info(
                    "memU recall skipped: no model provider configured; finish "
                    "setup at /setup",
                )
            return []
        op_id = self._metrics.begin_op("recall", query[:80])
        try:
            if self._hybrid_recall:
                # Vector + keyword search over the stored rows; no model
                # reads the memory (memU's retrieve workflow is not used).
                items_out, cats_out = await self._submit(
                    self._hybrid_recall_impl(query, limit, category_limit),
                )
                self._metrics.end_op(op_id, success=True)
                return items_out + cats_out

            # Retrieve runs vector search (numpy) and possibly SQLite reads
            # inline — keep it on the memU loop.
            result = await self._submit(self._service.retrieve(
                queries=[{"role": "user", "content": query}],
            ))

            items_out: list[dict[str, str]] = []
            cats_out: list[dict[str, str]] = []

            # Items — individual memory entries, returned with full content.
            for item in result.get("items", []):
                if isinstance(item, dict):
                    text = item.get("summary", item.get("content", ""))
                    item_id = item.get("id", "")
                    mtype = item.get("memory_type", "")
                elif hasattr(item, "summary"):
                    text = item.summary
                    item_id = getattr(item, "id", "")
                    mtype = getattr(item, "memory_type", "")
                else:
                    text = str(item)
                    item_id = ""
                    mtype = ""
                if text:
                    items_out.append({"id": item_id, "type": mtype, "summary": text})

            # Categories — reduced to a one-line breadcrumb (never the full doc).
            for cat in result.get("categories", []):
                if isinstance(cat, dict):
                    summary = cat.get("summary", "")
                    description = cat.get("description", "")
                    name = cat.get("name", "")
                    cat_id = cat.get("id", "")
                elif hasattr(cat, "summary"):
                    summary = cat.summary
                    description = getattr(cat, "description", "")
                    name = getattr(cat, "name", "")
                    cat_id = getattr(cat, "id", "")
                else:
                    continue
                crumb = _category_breadcrumb(name, description, summary)
                if crumb or name:
                    cats_out.append({
                        "id": f"cat:{cat_id}",
                        "type": "category",
                        "name": name,
                        "summary": crumb,
                    })

            self._metrics.end_op(op_id, success=True)
            return items_out[:limit] + cats_out[:category_limit]

        except Exception as e:
            logger.error("memU recall failed: %s", e)
            self._metrics.end_op(op_id, success=False, error=str(e))
            # A failed recall must not masquerade as "no results": surface it
            # so the caller can flag amnesia instead of trusting an empty
            # list.  An outage may pass; anything else (a prompt over the
            # model's limit, a broken index) will not, and is named so.
            if _is_transient_llm_error(e):
                raise MemoryBackendUnavailable(f"memory backend unavailable: {e}") from e
            raise MemoryRecallFailed(f"memory recall failed: {e}") from e

    def _recall_entry(self, item_id: str, item: Any, sources: dict[str, str] | None = None) -> dict[str, str]:
        """One recall result. A chunk is prefixed with where it is from:
        ``(2026-11-03 14:19, session 3f9a1c07)`` for a transcript, the file
        name for a workspace file. ``sources`` maps resource ids to URLs
        (read from the database: memU keeps no resource cache)."""
        mtype = str(item.memory_type or "")
        summary = item.summary
        if mtype in CHUNK_MEMORY_TYPES:
            url = (sources or {}).get(str(getattr(item, "resource_id", "") or ""), "")
            if mtype == "conversation":
                when = getattr(item, "happened_at", None)
                stamp = when.strftime("%Y-%m-%d %H:%M") if isinstance(when, datetime) else str(when or "")[:16]
                where = ", ".join(part for part in (stamp, f"session {_session_of_url(url)}" if url else "") if part)
            else:
                where = Path(url).name if url else ""
            if where:
                summary = f"({where}) {summary}"
        return {"id": item_id, "type": mtype, "summary": summary}

    async def _hybrid_recall_impl(
        self, query: str, limit: int, category_limit: int,
    ) -> tuple[list[dict[str, str]], list[dict[str, str]]]:
        """Hybrid recall (memU loop): the question's vector against every
        item's, its words against the keyword index, fused by rank (see
        :func:`_fuse_recall_hits`); categories ranked by their vectors and
        reduced to breadcrumbs as in the LLM path."""
        item_repo = self._service.database.memory_item_repo
        name_terms = self._user_name_terms_for(item_repo.items)
        # memU writes "the user", while a question names them ("what makes
        # Alice angry"): searched as written, the name pulls up rows that
        # merely state it.  A question that names the user is searched both
        # ways, and its keyword leg leaves the name out; a question about the
        # name itself ("who is Alice") is still found by the as-written leg.
        as_user = _as_the_user(query, name_terms)
        queries = [query] if as_user == query else [query, as_user]
        client = self._service._get_llm_client("embedding")
        qvecs = np.asarray(await client.embed(queries), dtype=np.float32)
        qvec = qvecs[0]
        index = _vec_index_for(item_repo)
        legs = [
            [item_id for item_id, _sim in index.search(vec, _HYBRID_CANDIDATES)]
            for vec in qvecs
        ]
        legs.append(await asyncio.to_thread(
            self._fts_search, query, _HYBRID_CANDIDATES, name_terms,
        ))
        fused = _fuse_recall_hits(legs, item_repo.items)

        # Facts first: chunks (transcripts, files) take at most _CHUNK_SHARE
        # of the answer, and fill it only when the facts run out.
        chosen: list[str] = []
        chunk_cap = max(1, int(limit * _CHUNK_SHARE)) if limit > 0 else 0
        chunks_taken = 0
        held_back: list[str] = []
        for item_id, _score in fused:
            if len(chosen) >= limit:
                break
            item = item_repo.items[item_id]
            if not item.summary:
                continue
            if str(item.memory_type or "") in CHUNK_MEMORY_TYPES:
                if chunks_taken >= chunk_cap:
                    held_back.append(item_id)
                    continue
                chunks_taken += 1
            chosen.append(item_id)
        for item_id in held_back:
            if len(chosen) >= limit:
                break
            chosen.append(item_id)
        chunk_resources = sorted({
            str(getattr(item_repo.items[i], "resource_id", "") or "")
            for i in chosen
            if str(item_repo.items[i].memory_type or "") in CHUNK_MEMORY_TYPES
        } - {""})
        sources = await asyncio.to_thread(self._chunk_sources, chunk_resources) if chunk_resources else {}
        items_out = [self._recall_entry(i, item_repo.items[i], sources) for i in chosen]

        cats_out: list[dict[str, str]] = []
        qnorm = float(np.linalg.norm(qvec)) or 1.0
        ranked: list[tuple[float, Any]] = []
        for cat in self._service.database.memory_category_repo.categories.values():
            vec = getattr(cat, "embedding", None)
            if vec is None:
                continue
            arr = np.asarray(vec, dtype=np.float32)
            if arr.shape != qvec.shape:
                continue
            ranked.append((float(arr @ qvec) / ((float(np.linalg.norm(arr)) or 1.0) * qnorm), cat))
        ranked.sort(key=lambda pair: pair[0], reverse=True)
        for _sim, cat in ranked[:category_limit]:
            crumb = _category_breadcrumb(cat.name or "", cat.description or "", cat.summary or "")
            if crumb or cat.name:
                cats_out.append({
                    "id": f"cat:{cat.id}", "type": "category", "name": cat.name or "", "summary": crumb,
                })
        return items_out, cats_out

    async def expand_category(
        self, category_id: str, query: str = "", limit: int = 20,
    ) -> dict[str, Any]:
        """Drill into a category and return its constituent memory items.

        Categories surface in ``recall`` as one-line breadcrumbs; this expands
        one into its atomic items via the ``memu_category_items`` membership
        table. Results are ordered most-recent-first and bounded by ``limit``;
        an optional ``query`` keyword-filters item summaries.

        Returns a dict: ``{name, total, items: [{id, type, summary}]}``.
        ``name`` is ``None`` when the category id is unknown.
        """
        if not self._available or not self._service:
            return {"name": None, "total": 0, "items": []}

        cat_id = category_id[4:] if category_id.startswith("cat:") else category_id
        cat_id = cat_id.strip()
        if not cat_id:
            return {"name": None, "total": 0, "items": []}

        def _run() -> dict[str, Any]:
            import sqlite3

            dsn = self.config.memory.sqlite_dsn.replace("sqlite:///", "")
            db = sqlite3.connect(dsn)
            db.row_factory = sqlite3.Row
            try:
                crow = db.execute(
                    "SELECT name FROM memu_memory_categories WHERE id = ?",
                    (cat_id,),
                ).fetchone()
                if not crow:
                    return {"name": None, "total": 0, "items": []}
                total = db.execute(
                    "SELECT count(*) FROM memu_category_items WHERE category_id = ?",
                    (cat_id,),
                ).fetchone()[0]
                sql = (
                    "SELECT i.id, i.memory_type, i.summary "
                    "FROM memu_category_items ci "
                    "JOIN memu_memory_items i ON i.id = ci.item_id "
                    "WHERE ci.category_id = ?"
                )
                params: list[Any] = [cat_id]
                if query:
                    sql += " AND lower(i.summary) LIKE ?"
                    params.append(f"%{query.lower()}%")
                sql += " ORDER BY i.updated_at DESC, i.created_at DESC LIMIT ?"
                params.append(limit)
                rows = db.execute(sql, params).fetchall()
                items = [
                    {"id": r["id"], "type": r["memory_type"], "summary": r["summary"]}
                    for r in rows
                ]
                return {"name": crow["name"], "total": total, "items": items}
            finally:
                db.close()

        try:
            return await asyncio.to_thread(_run)
        except Exception as e:
            logger.error("expand_category failed for %s: %s", cat_id, e)
            return {"name": None, "total": 0, "items": []}

    async def list_items(self) -> list[dict[str, Any]]:
        """List all memory items."""
        if not self._available or not self._service:
            return []
        try:
            result = await self._submit(self._service.list_memory_items(where=None))
            items = []
            for item in result.get("items", []):
                items.append({
                    "id": item.id,
                    "memory_type": item.memory_type,
                    "summary": item.summary,
                    "resource_id": getattr(item, "resource_id", None),
                    "created_at": str(item.created_at) if item.created_at else None,
                    "updated_at": str(item.updated_at) if item.updated_at else None,
                })
            return items
        except Exception as e:
            logger.error("list_items failed: %s", e)
            return []

    async def list_categories(self) -> list[dict[str, Any]]:
        """List all memory categories."""
        if not self._available or not self._service:
            return []
        try:
            result = await self._submit(self._service.list_memory_categories(where=None))
            cats = []
            for cat in result.get("categories", []):
                cats.append({
                    "id": cat.id,
                    "name": cat.name,
                    "description": cat.description,
                    "summary": getattr(cat, "summary", None),
                })
            return cats
        except Exception as e:
            logger.error("list_categories failed: %s", e)
            return []

    async def update_item(
        self,
        memory_id: str,
        content: str | None = None,
        memory_type: str | None = None,
        categories: list[str] | None = None,
        source: str = "bridge",
    ) -> bool:
        """Update an existing memory item's content, type, or categories."""
        if not self._available or not self._service:
            return False
        try:
            kwargs: dict[str, Any] = {"memory_id": memory_id}
            if content is not None:
                kwargs["memory_content"] = content
            if memory_type is not None:
                kwargs["memory_type"] = memory_type
            if categories is not None:
                kwargs["memory_categories"] = categories
            if self._verbatim:
                # memU's update rewrites category summaries with a model.
                if not await self._submit(
                    self._update_item_verbatim_impl(memory_id, content, memory_type, categories),
                ):
                    return False
            else:
                await self._submit(self._service.update_memory_item(**kwargs))
            logger.info("Updated memory item: %s", memory_id)
            await self._audit("item_updated", "item", memory_id, source, {
                "content_changed": content is not None,
                "type_changed": memory_type is not None,
                "categories_changed": categories is not None,
            })
            return True
        except Exception as e:
            logger.error("update_item failed for %s: %s", memory_id, e)
            return False

    async def delete_item(self, memory_id: str, source: str = "bridge") -> bool:
        """Delete a memory item by ID."""
        if not self._available or not self._service:
            return False
        try:
            if self._verbatim:
                # memU's delete rewrites category summaries with a model.
                await self._submit(self._delete_item_verbatim_impl(memory_id))
            else:
                await self._submit(self._service.delete_memory_item(memory_id=memory_id))
            logger.info("Deleted memory item: %s", memory_id)
            await self._audit("item_deleted", "item", memory_id, source)
            return True
        except Exception as e:
            logger.error("delete_item failed for %s: %s", memory_id, e)
            return False

    async def apply_categories(self, categories: list[Any]) -> bool:
        """Make the running service use ``categories`` now — what a restart
        would do with ``memory.categories``, without the restart.

        The setup page's Mode step is the caller: on a fresh install memU was
        built with no categories (memU's own defaults), and the step writes
        the mode's set into ``settings.yaml``. ``memory.*`` is restart-only in
        the reload table, so without this the Review step would demand a
        restart for the one thing every browser setup does. Returns whether
        the set was applied; ``False`` when memU is not running (the restart
        debt then stays, truthfully). Idempotent; no LLM call without an
        embedding provider.
        """
        if not self._available or not self._service:
            return False
        return await self._submit(self._apply_categories_impl(list(categories)))

    async def _apply_categories_impl(self, categories: list[Any]) -> bool:
        """``apply_categories`` on the memU loop; mirrors the tail of
        :meth:`_initialize_impl` (seed the DB, rebuild the prompt list and the
        name→id mapping, mark the categories ready)."""
        from memu.app.service import CategoryConfig

        svc = self._service
        if svc is None:
            return False
        await self._ensure_categories(categories)
        configs = [CategoryConfig(name=c.name, description=c.description) for c in categories]
        try:
            svc.memorize_config.memory_categories = list(configs)
        except Exception:  # noqa: BLE001 — a frozen model; the lists below are what memorize reads
            pass
        svc.category_configs = list(configs)
        svc.category_config_map = {cfg.name: cfg for cfg in configs}
        svc._category_prompt_str = svc._format_categories_for_prompt(svc.category_configs)
        svc._context.categories_ready = True
        ctx = svc._get_context()
        ctx.category_ids = []
        ctx.category_name_to_id = {}
        for _cat_id, cat in svc.database.memory_category_repo.categories.items():
            ctx.category_ids.append(cat.id)
            ctx.category_name_to_id[cat.name.lower()] = cat.id
        logger.info("memU: applied %d configured categories to the running service", len(configs))
        return True

    async def create_category(self, name: str, description: str, source: str = "bridge") -> bool:
        """Create a new memory category at runtime."""
        if not self._available or not self._service:
            return False
        return await self._submit(self._create_category_impl(name, description, source))

    async def _create_category_impl(self, name: str, description: str, source: str = "bridge") -> bool:
        """Create a category — repo write + context mutation (memU loop)."""
        if not self._service:
            return False
        try:
            # Generate embedding for the category (requires OpenAI key)
            embedding = None
            if self._has_embeddings:
                try:
                    embed_text = f"{name}: {description}" if description else name
                    vecs = await self._service._get_llm_client("embedding").embed([embed_text])
                    embedding = vecs[0]
                except Exception as e:
                    logger.warning("Could not embed category %s: %s", name, e)

            # Create in the DB repo
            cat = self._service.database.memory_category_repo.get_or_create_category(
                name=name, description=description, embedding=embedding, user_data={},
            )

            # Update in-memory config so new memorizations can assign to this category
            from memu.app.service import CategoryConfig
            cfg = CategoryConfig(name=name, description=description)
            self._service.category_configs.append(cfg)
            self._service.category_config_map[name] = cfg
            self._service._category_prompt_str = self._service._format_categories_for_prompt(
                self._service.category_configs
            )

            # Update context category mappings
            ctx = self._service._get_context()
            if hasattr(ctx, 'category_ids') and ctx.category_ids is not None:
                ctx.category_ids.append(cat.id)
            if hasattr(ctx, 'category_name_to_id') and ctx.category_name_to_id is not None:
                ctx.category_name_to_id[name.lower()] = cat.id

            logger.info("Created category: %s", name)
            await self._audit("category_created", "category", name, source, {"description": description})
            return True
        except Exception as e:
            logger.error("Failed to create category %s: %s", name, e)
            return False

    async def update_category(
        self,
        category_id: str,
        summary: str | None = None,
        description: str | None = None,
        source: str = "bridge",
    ) -> bool:
        """Update a category's summary and/or description, then re-embed."""
        if not self._available or not self._service:
            return False
        return await self._submit(
            self._update_category_impl(category_id, summary, description, source),
        )

    async def _update_category_impl(
        self,
        category_id: str,
        summary: str | None = None,
        description: str | None = None,
        source: str = "bridge",
    ) -> bool:
        """Update a category — embed + repo write (memU loop)."""
        try:
            repo = self._service.database.memory_category_repo
            cat = repo.categories.get(category_id)
            if not cat:
                return False

            new_name = cat.name
            new_desc = description if description is not None else cat.description
            new_summary = summary if summary is not None else cat.summary

            # Re-embed from the updated text (when an embedder is configured)
            embedding = None
            if self._has_embeddings:
                try:
                    embed_text = f"{new_name}: {new_desc}"
                    if new_summary:
                        embed_text += f"\n{new_summary}"
                    vecs = await self._service._get_llm_client("embedding").embed([embed_text])
                    embedding = vecs[0]
                except Exception as e:
                    logger.warning("Could not re-embed category %s: %s", category_id, e)

            repo.update_category(
                category_id=category_id,
                description=new_desc if description is not None else None,
                summary=new_summary if summary is not None else None,
                embedding=embedding,
            )
            logger.info("Updated category: %s", category_id)
            await self._audit("category_updated", "category", category_id, source, {
                "summary_changed": summary is not None,
                "description_changed": description is not None,
            })
            return True
        except Exception as e:
            logger.error("update_category failed for %s: %s", category_id, e)
            return False

    async def index_workspace_files(self, workspace: Path) -> int:
        """Index all .md memory files into memU. Skips already-indexed files.

        Returns the count of newly indexed files.
        """
        if not self._available or not self._service:
            return 0

        # Get already-indexed resource URLs.  The first list_resources()
        # call reads + JSON-parses every resource row — memU loop.
        existing_urls: set[str] = set()
        try:
            existing_urls = await self._submit(self._list_resource_urls_impl())
        except Exception as e:
            logger.warning("Could not load existing resources: %s", e)

        md_files = await asyncio.to_thread(self._collect_md_files, workspace)
        indexed_count = 0

        for file_path, file_type in md_files:
            path_str = str(file_path)
            if path_str in existing_urls:
                continue
            modality = "conversation" if file_type == "daily" else "document"
            success = await self.memorize_file(path_str, modality=modality)
            if success:
                indexed_count += 1

        logger.info("Indexed %d new files into memU (%d already indexed)", indexed_count, len(existing_urls))
        return indexed_count

    async def _list_resource_urls_impl(self) -> set[str]:
        """Collect indexed resource URLs (sync repo read — memU loop)."""
        urls: set[str] = set()
        resources = self._service.database.resource_repo.list_resources()
        for _res_id, res in resources.items():
            url = getattr(res, "url", "")
            if url:
                urls.add(url)
        return urls

    async def reindex_file(self, file_path: str) -> bool:
        """Re-index a single file after edit, with 5s debounce."""
        # Cancel any pending reindex for this file
        existing_task = self._reindex_tasks.pop(file_path, None)
        if existing_task and not existing_task.done():
            existing_task.cancel()

        async def _delayed_reindex():
            await asyncio.sleep(5)
            await self._do_reindex(file_path)
            self._reindex_tasks.pop(file_path, None)

        task = asyncio.create_task(_delayed_reindex())
        self._reindex_tasks[file_path] = task
        return True

    async def _do_reindex(self, file_path: str) -> bool:
        """Actually re-index a file: remove old entries then re-memorize."""
        if not self._available or not self._service:
            return False

        op_id = self._metrics.begin_op("reindex_file", file_path)
        try:
            await self._submit(self._clear_file_entries_impl(file_path))
            logger.debug("Cleared old entries for %s", file_path)
        except Exception as e:
            logger.warning("Failed to clear old entries for %s: %s", file_path, e)

        # Re-memorize
        p = Path(file_path)
        if not p.exists() or p.stat().st_size == 0:
            self._metrics.end_op(op_id, success=False, error="file missing or empty")
            return False
        modality = "conversation" if p.stem.count("-") == 2 else "document"
        result = await self.memorize_file(file_path, modality=modality)
        self._metrics.end_op(op_id, success=result)
        return result

    async def _clear_file_entries_impl(self, file_path: str) -> None:
        """Remove old resource + item entries for a URL (memU loop)."""
        resources = self._service.database.resource_repo.list_resources()
        for res_id, res in resources.items():
            if getattr(res, "url", "") == file_path:
                # Find items linked to this resource and delete them
                items = self._service.database.memory_item_repo.list_items()
                for item_id, item in items.items():
                    if getattr(item, "resource_id", None) == res_id:
                        if self._verbatim:
                            await self._delete_item_verbatim_impl(item_id)
                        else:
                            await self._service.delete_memory_item(memory_id=item_id)

    def _collect_md_files(self, workspace: Path) -> list[tuple[Path, str]]:
        """Collect all .md files that should be indexed."""
        files: list[tuple[Path, str]] = []

        # Core identity/memory files
        for name in ["SOUL.md", "IDENTITY.md", "USER.md", "MEMORY.md"]:
            p = workspace / name
            if p.exists() and p.stat().st_size > 0:
                files.append((p, "identity"))

        # Memory directory files
        memory_dir = workspace / "memory"
        if memory_dir.exists():
            for p in sorted(memory_dir.rglob("*.md")):
                if p.stat().st_size > 0:
                    # Daily logs have pattern YYYY-MM-DD (2 hyphens in stem)
                    file_type = "daily" if p.stem.count("-") == 2 else "reference"
                    files.append((p, file_type))

        return files

    async def get_db_stats(self) -> dict:
        """Query memU SQLite for aggregate statistics.

        Runs synchronous sqlite3 queries in a thread to avoid blocking
        the event loop.
        """
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(
            self._blocking_pool, self._get_db_stats_sync,
        )

    def _get_db_stats_sync(self) -> dict:
        """Synchronous implementation of DB stats query."""
        import sqlite3 as _sqlite3

        db_path = self.config.memory.sqlite_dsn.replace("sqlite:///", "")
        stats: dict[str, Any] = {
            "total_items": 0,
            "total_categories": 0,
            "total_resources": 0,
            "type_distribution": {},
            "events_missing_happened_at": 0,
            "items_with_embeddings": 0,
            "db_size_mb": 0,
        }

        try:
            p = Path(db_path)
            if p.exists():
                stats["db_size_mb"] = round(p.stat().st_size / (1024 * 1024), 2)
        except Exception:
            pass

        try:
            db = _sqlite3.connect(db_path, timeout=10)
            db.row_factory = _sqlite3.Row
            stats["total_items"] = db.execute("SELECT COUNT(*) FROM memu_memory_items").fetchone()[0]
            stats["total_categories"] = db.execute("SELECT COUNT(*) FROM memu_memory_categories").fetchone()[0]
            stats["total_resources"] = db.execute("SELECT COUNT(*) FROM memu_resources").fetchone()[0]
            for row in db.execute("SELECT memory_type, COUNT(*) as cnt FROM memu_memory_items GROUP BY memory_type"):
                stats["type_distribution"][row["memory_type"]] = row["cnt"]
            stats["events_missing_happened_at"] = db.execute(
                "SELECT COUNT(*) FROM memu_memory_items WHERE happened_at IS NULL AND memory_type = 'event'"
            ).fetchone()[0]
            stats["items_with_embeddings"] = db.execute(
                "SELECT COUNT(*) FROM memu_memory_items WHERE embedding_json IS NOT NULL"
            ).fetchone()[0]
            db.close()
        except Exception as e:
            logger.warning("Failed to query memU DB stats: %s", e)

        return stats

    async def get_health(self) -> dict:
        """Complete health snapshot for the diagnostics endpoint."""
        result = self._metrics.to_dict()
        result["database"] = await self.get_db_stats()
        result["embedder"] = {
            "kind": self._embedder_kind,
            "model": (
                self.config.memory.local_model_id if self._embedder_kind == "local"
                else self.config.memory.embed_model if self._embedder_kind == "openai"
                else ""
            ),
            "backfill": dict(self._embed_backfill),
        }
        return result

    @property
    def metrics(self) -> MemUMetrics:
        return self._metrics

    @property
    def available(self) -> bool:
        return self._available

    @property
    def _has_embeddings(self) -> bool:
        """Whether an embedder is in effect: fastembed (``local``) or an
        OpenAI-compatible endpoint (``openai``, with an embeddings key)."""
        return self._embedder_kind != "none"

    @property
    def _hybrid_recall(self) -> bool:
        """Whether recall runs Nerve's hybrid search and the startup backfill
        embeds stored rows: when ``memory.embedder`` names an embedder, and
        in ``extraction: none`` mode with whichever embedder is in effect
        (its chunks need the labelled, capped hybrid path). Otherwise an
        install that leaves ``embedder`` unset keeps memU's own recall, as
        before, even with an embeddings key set."""
        if not self._has_embeddings:
            return False
        return self.config.memory.embedder in ("local", "openai") or self._verbatim

"""Langfuse observability integration.

Activation is purely config-driven: when both ``langfuse.public_key`` and
``langfuse.secret_key`` are set in config, this module wires up tracing of
the agent loop and of direct Anthropic SDK calls. With keys absent, every
public function is a no-op and Nerve runs identically.

Implementation notes
--------------------
- Built on the Langfuse Python SDK (>= 5.0.1), which itself wraps
  OpenTelemetry.
- The keys go only to the ``Langfuse`` client constructor. Nerve does not
  write them to ``os.environ``, so child processes (the Claude CLI, the
  agent's shell tools, Codex) do not inherit them.
- The Claude Agent SDK is instrumented via
  ``langsmith.integrations.claude_agent_sdk.configure_claude_agent_sdk``,
  which routes its OTEL spans into Langfuse via the ``LANGSMITH_OTEL_*``
  flags.
- Direct Anthropic SDK calls (session titles, memU on Bedrock, memU date
  resolution) are instrumented via
  ``opentelemetry.instrumentation.anthropic.AnthropicInstrumentor``.
- Trace-level attributes (``session_id``, ``user_id``, ``tags``,
  ``metadata``) are propagated to every span inside a wrapped block via
  :func:`langfuse.propagate_attributes`, through the in-process
  OpenTelemetry context.
- ``langfuse.redact_patterns`` are applied to text in span attributes,
  including bytes and nested values, before the SDK extracts media. The
  patterns match each string as text and, if it is JSON text, each string
  in the decoded value too. Span names and span events are not redacted.
  The SDK writes Langfuse metadata attributes as JSON text. They are
  decoded, redacted and encoded again, so they stay JSON text.
- ``langfuse.sessions: opt_in`` sends only the spans of sessions whose
  switch is on (session metadata ``langfuse_trace``). A turn that starts
  with the switch off builds no spans at all: its client reads the SDK's
  message stream with ``ClaudeSDKClient.receive_messages`` as it was before
  LangSmith patched the class (:func:`read_untraced`). Building them and
  dropping them later would cost the process hundreds of MB on a long turn,
  because LangSmith keeps every model call's span, with the conversation it
  read, until the turn ends. So switching on takes effect from the next
  turn. Switching off takes effect at once: the client's span filter
  decides when each span ends, before redaction, media upload and export.
  A span is matched to its session by the ``session.id`` attribute.
  LangSmith starts the child spans of a turn (model calls, tools,
  sub-agents) on its background thread, with a context that holds only the
  parent, so only the turn's root span gets the attribute from the
  propagated context. A span processor copies it from the parent span to
  each child when the child starts. When the context holds only the
  parent's span context (LangSmith does this for a run that ended), the id
  comes from what the processor recorded when the parent ended. A span
  with no session id is dropped.

Failure mode
------------
Initialization is best-effort. A key pair that the host rejects, or a
missing package, logs a warning and leaves Nerve running with
observability disabled. If the startup key check cannot reach the host,
tracing stays on and the exporter sends spans once the host answers.
Nothing here raises.
"""

from __future__ import annotations

import json
import logging
import os
import re
import threading
from collections import OrderedDict
from collections.abc import Iterable, Mapping
from contextlib import ExitStack, contextmanager
from datetime import datetime, timezone
from typing import Any, Iterator

logger = logging.getLogger(__name__)

REDACTED = "[REDACTED]"

# Values of ``langfuse.sessions``: trace every session, or only the sessions
# whose switch is on.
SESSIONS_ALL = "all"
SESSIONS_OPT_IN = "opt_in"

# Session metadata key of a session's tracing switch: ``true`` is on, anything
# else (the key absent included) is off. Read only in ``opt_in`` mode.
TRACE_METADATA_KEY = "langfuse_trace"

# The span attribute that holds the Nerve session id. ``propagate_attributes``
# writes it (the SDK's ``LangfuseOtelSpanAttributes.TRACE_SESSION_ID``).
_SESSION_ID_ATTRIBUTE = "session.id"

# The most ended spans for which the session id span processor keeps the
# session id. LangSmith starts the late children of a run soon after the run
# ends, and each lookup makes the parent the newest record. A span whose
# parent is no longer kept gets no session id, so the filter drops it.
_SPAN_SESSIONS_MAX = 4096

# Return value of ``_decode_json`` for text that is not JSON.
_NOT_JSON = object()

# The Langfuse SDK writes the value of these attributes, and of each
# ``<prefix>.<key>`` attribute, as JSON text. A string value is also
# JSON-encoded.
_METADATA_ATTRIBUTE_PREFIXES = (
    "langfuse.trace.metadata",
    "langfuse.observation.metadata",
)

# HTTP statuses with which a Langfuse host rejects a key pair.
_REJECTED_KEY_STATUSES = frozenset({401, 403})

# ---------------------------------------------------------------------------
# Module state
# ---------------------------------------------------------------------------
# Set once by ``init_langfuse``. When ``_enabled`` is False every public
# entry point short-circuits.

_enabled: bool = False
_host: str = ""
_project_id: str | None = None
_redact_patterns: list[re.Pattern[str]] = []
_last_flush_at: str | None = None
_auth_ok: bool = False
_usage_rewriter: bool = False
_client: Any = None

# ``langfuse.sessions``, resolved. ``all`` until ``init_langfuse`` reads it.
_session_mode: str = SESSIONS_ALL
# Ids of the sessions whose switch is on. Replaced, never changed in place:
# the span filter reads it on the threads that end spans, without a lock.
_traced_sessions: frozenset[str] = frozenset()
_traced_sessions_lock = threading.Lock()
# What the span filter decided since start, for the spans the SDK's default
# filter lets through.
_spans_sent: int = 0
_spans_dropped: int = 0
_span_counts_lock = threading.Lock()
# ``ClaudeSDKClient.receive_messages`` from before LangSmith patched the class
# (``opt_in`` only): a turn of an untraced session reads the stream with it.
_unpatched_receive_messages: Any = None


def is_enabled() -> bool:
    """Return True when Langfuse tracing is active."""
    return _enabled


def get_status() -> dict[str, Any]:
    """Status block for ``/api/diagnostics`` and the UI deep-link.

    ``project_id`` is None until the startup key check reaches the host.
    The UI needs it to link to a session, because Langfuse UI routes start
    with ``/project/<id>``.

    ``mode`` is ``langfuse.sessions``. ``traced_sessions`` counts the
    sessions whose switch is on. ``spans_sent`` and ``spans_dropped`` count,
    since start, the spans the session filter passed on for export and the
    ones it dropped.
    """
    return {
        "enabled": _enabled,
        "host": _host or None,
        "project_id": _project_id,
        "auth_ok": _auth_ok,
        "last_flush_at": _last_flush_at,
        "usage_rewriter": _usage_rewriter,
        "mode": _session_mode,
        "traced_sessions": len(_traced_sessions),
        "spans_sent": _spans_sent,
        "spans_dropped": _spans_dropped,
    }


def resolve_session_mode(value: Any) -> str:
    """``langfuse.sessions`` as one of the two modes.

    ``all`` traces every session; ``opt_in`` only the sessions whose switch is
    on. Any other value, an empty one included, is ``opt_in``, so that a typo
    cannot turn tracing on for every session.
    """
    text = str(value).strip().lower() if value is not None else ""
    if text in (SESSIONS_ALL, SESSIONS_OPT_IN):
        return text
    logger.warning(
        "Langfuse: unknown langfuse.sessions value %r — only sessions whose "
        "tracing switch is on are traced (opt_in)", value,
    )
    return SESSIONS_OPT_IN


def session_mode() -> str:
    """``langfuse.sessions`` as resolved at startup: ``all`` or ``opt_in``."""
    return _session_mode


def set_traced_sessions(session_ids: Iterable[str]) -> None:
    """Replace the set of sessions whose switch is on (startup load)."""
    global _traced_sessions
    with _traced_sessions_lock:
        _traced_sessions = frozenset(str(sid) for sid in session_ids if sid)


def set_session_traced(session_id: str, traced: bool) -> None:
    """Turn one session's switch on or off for the span filter.

    Takes effect for every span that ends after the call, also in a turn
    that is running.
    """
    global _traced_sessions
    with _traced_sessions_lock:
        if traced:
            _traced_sessions = _traced_sessions | {session_id}
        else:
            _traced_sessions = _traced_sessions - {session_id}


def session_traced(session_id: str | None) -> bool:
    """Whether the spans of this session are sent now."""
    if not _enabled or not session_id:
        return False
    return _session_mode == SESSIONS_ALL or session_id in _traced_sessions


def read_untraced(sdk_client: Any, session_id: str | None) -> bool:
    """Make a turn of an untraced session build no spans.

    With ``langfuse.sessions: opt_in``, when *session_id*'s switch is off as
    its turn starts, *sdk_client* (a ``ClaudeSDKClient``) reads this turn's
    stream with ``receive_messages`` as it was before LangSmith patched the
    class: LangSmith opens no trace, so no span of the turn exists. Its tool
    hooks find no open trace and return at once. A switch turned on during
    such a turn applies from the next one.

    Returns True when it did; then call :func:`end_untraced` with the client
    once the turn's reading ends. False (nothing changed): Langfuse is off,
    the mode is ``all``, the session is traced, or the unpatched reader was
    not kept.
    """
    if (
        not _enabled
        or _session_mode != SESSIONS_OPT_IN
        or _unpatched_receive_messages is None
        or session_traced(session_id)
    ):
        return False
    try:
        # An instance attribute wins over the class's patched method, and
        # ``receive_response`` reads ``self.receive_messages``.
        sdk_client.receive_messages = _unpatched_receive_messages.__get__(sdk_client)
    except Exception as e:  # noqa: BLE001 — then the turn is traced and filtered
        logger.debug("Langfuse: untraced reader not set (%s)", e)
        return False
    return True


def end_untraced(sdk_client: Any) -> None:
    """Undo :func:`read_untraced` on *sdk_client*."""
    try:
        del sdk_client.receive_messages
    except AttributeError:
        pass


def _keep_unpatched_reader() -> None:
    """Keep ``ClaudeSDKClient.receive_messages`` before LangSmith patches it."""
    global _unpatched_receive_messages
    try:
        import claude_agent_sdk
    except ImportError:
        return
    cls = getattr(claude_agent_sdk, "ClaudeSDKClient", None)
    if cls is None:
        return
    if getattr(cls, "_langsmith_instrumented", False):
        logger.warning(
            "Langfuse: ClaudeSDKClient was patched before Nerve could keep its "
            "reader — sessions with tracing off build spans that are then dropped",
        )
        return
    _unpatched_receive_messages = cls.receive_messages


async def load_traced_sessions(db: Any) -> None:
    """Load the sessions whose switch is on from the database.

    A failure is logged and leaves the set empty: no session is traced until
    its switch is turned on again.
    """
    try:
        session_ids = await db.session_ids_with_metadata_flag(TRACE_METADATA_KEY)
    except Exception as e:
        logger.warning(
            "Langfuse: could not read the sessions with tracing on (%s) — "
            "none is traced until its switch is turned on again",
            type(e).__name__,
        )
        session_ids = []
    set_traced_sessions(session_ids)
    if _session_mode == SESSIONS_OPT_IN:
        logger.info("Langfuse: tracing is on for %d session(s)", len(_traced_sessions))


def _count_span(sent: bool) -> None:
    global _spans_sent, _spans_dropped
    with _span_counts_lock:
        if sent:
            _spans_sent += 1
        else:
            _spans_dropped += 1


def _session_allows(span: Any) -> bool:
    """The session part of the span filter, for a span the SDK would send.

    The SDK also asks its filter when a span starts, to mark the trace's
    root. That answer ignores the session: then the turn's root stays the
    root of a trace whose switch was turned on during the turn. The answer
    that counts is the one when the span ends (it has an ``end_time``).
    """
    if getattr(span, "end_time", None) is None:
        return True
    if _session_mode == SESSIONS_ALL:
        allowed = True
    else:
        session_id = (getattr(span, "attributes", None) or {}).get(_SESSION_ID_ATTRIBUTE)
        allowed = isinstance(session_id, str) and session_id in _traced_sessions
    _count_span(allowed)
    return allowed


def init_langfuse(config: Any) -> bool:
    """Initialize Langfuse + OTEL instrumentation if keys are configured.

    Returns True when active, False when disabled (no keys, missing
    packages, or a rejected key pair). Never raises: observability must
    not be able to take down the gateway.
    """
    global _enabled, _host, _project_id, _redact_patterns, _auth_ok
    global _usage_rewriter, _client, _session_mode

    lf = getattr(config, "langfuse", None)
    if lf is None:
        return False

    _session_mode = resolve_session_mode(getattr(lf, "sessions", SESSIONS_ALL))

    public_key = (getattr(lf, "public_key", "") or "").strip()
    secret_key = (getattr(lf, "secret_key", "") or "").strip()
    if not public_key or not secret_key:
        logger.info("Langfuse: disabled (no public_key/secret_key in config)")
        return False

    host = (getattr(lf, "host", "") or "https://cloud.langfuse.com").rstrip("/")

    # The LangSmith integration reads these flags when it is configured.
    # They hold no credentials.
    os.environ.setdefault("LANGSMITH_OTEL_ENABLED", "true")
    os.environ.setdefault("LANGSMITH_OTEL_ONLY", "true")
    os.environ.setdefault("LANGSMITH_TRACING", "true")

    try:
        from langfuse import Langfuse
        from langfuse._client.span_filter import is_default_export_span
    except ImportError as e:
        logger.warning(
            "Langfuse: package not importable (%s) — observability disabled. "
            "Run `uv sync` to reinstall Nerve's dependencies.", e,
        )
        return False

    _redact_patterns = _compile_patterns(getattr(lf, "redact_patterns", []))
    export_ready = False

    def should_export_span(span: Any) -> bool:
        return export_ready and is_default_export_span(span) and _session_allows(span)

    try:
        client = Langfuse(
            public_key=public_key,
            secret_key=secret_key,
            base_url=host,
            should_export_span=should_export_span,
        )
    except Exception as e:
        logger.warning(
            "Langfuse: client setup failed (%s) — observability disabled",
            type(e).__name__,
        )
        return False

    try:
        _install_redaction(client)
    except Exception as e:
        logger.warning(
            "Langfuse: redaction setup failed (%s) — observability disabled",
            type(e).__name__,
        )
        _shutdown_quietly(client)
        return False

    if _session_mode == SESSIONS_OPT_IN:
        # Without the session id on child spans, the filter would send only
        # the root span of a traced session's turn.
        try:
            _install_session_propagation(client)
        except Exception as e:
            logger.warning(
                "Langfuse: session filter setup failed (%s) — observability "
                "disabled", type(e).__name__,
            )
            _shutdown_quietly(client)
            return False

    # Key check: the same request as ``Langfuse.auth_check()``, which also
    # returns the project id for the UI deep link.
    try:
        projects = client.api.projects.get()
        data = list(getattr(projects, "data", None) or [])
        if not data:
            logger.warning(
                "Langfuse: %s returned no project for this key pair — "
                "observability disabled. Verify the pk/sk pair.", host,
            )
            _shutdown_quietly(client)
            return False
        _project_id = str(data[0].id)
        _auth_ok = True
    except Exception as e:
        status = getattr(e, "status_code", None)
        if status in _REJECTED_KEY_STATUSES:
            logger.warning(
                "Langfuse: %s rejected the key pair (HTTP %s) — "
                "observability disabled. Verify the pk/sk pair.", host, status,
            )
            _shutdown_quietly(client)
            return False
        logger.warning(
            "Langfuse: could not verify the keys against %s (%s) — tracing "
            "stays on, and spans are sent when the host answers",
            host, f"HTTP {status}" if status else type(e).__name__,
        )
        _auth_ok = False

    # Wrap the Langfuse OTLP exporter so LangSmith agent spans get
    # cache-aware usage attributes. Without this, Langfuse prices every
    # cached input token at the full uncached rate (~5-10x overcount on
    # agent sessions). See nerve/observability/usage_rewrite.py.
    try:
        from nerve.observability.usage_rewrite import install_usage_rewriter
        _usage_rewriter = install_usage_rewriter(client)
        if _usage_rewriter:
            logger.info("Langfuse: cache-aware usage rewriter installed")
        else:
            logger.warning(
                "Langfuse: usage rewriter not installed (SDK layout "
                "mismatch?) — agent-loop costs in Langfuse will overcount "
                "cached input tokens"
            )
    except Exception as e:
        _usage_rewriter = False
        logger.warning(
            "Langfuse: usage rewriter installation failed (%s) — "
            "agent-loop costs in Langfuse will overcount cached input "
            "tokens", e,
        )

    export_ready = True

    # Wrap Claude Agent SDK. Failure here disables agent tracing but doesn't
    # disable the rest — direct Anthropic instrumentation still covers
    # session titles and memU's Anthropic calls.
    if _session_mode == SESSIONS_OPT_IN:
        _keep_unpatched_reader()
    try:
        from langsmith.integrations.claude_agent_sdk import (
            configure_claude_agent_sdk,
        )
        configure_claude_agent_sdk()
    except Exception as e:
        logger.warning(
            "Langfuse: failed to configure Claude Agent SDK tracing (%s) — "
            "agent loop will not be traced", e,
        )

    # Wrap direct Anthropic SDK calls (session titles, memU on Bedrock,
    # memU date resolution).
    try:
        from opentelemetry.instrumentation.anthropic import AnthropicInstrumentor
        AnthropicInstrumentor().instrument()
    except Exception as e:
        logger.warning(
            "Langfuse: failed to instrument Anthropic SDK (%s) — "
            "direct Anthropic calls will not be traced", e,
        )

    _client = client
    _enabled = True
    _host = host
    logger.info(
        "Langfuse: enabled (host=%s, project=%s, sessions=%s)",
        host, _project_id or "unverified", _session_mode,
    )
    return True


def _compile_patterns(raw_patterns: Any) -> list[re.Pattern[str]]:
    """Compile redact patterns. Bad regexes are skipped, not fatal."""
    compiled: list[re.Pattern[str]] = []
    for pat in list(raw_patterns or []):
        try:
            compiled.append(re.compile(pat))
        except (re.error, TypeError) as e:
            logger.warning(
                "Langfuse: invalid redact pattern %r (%s) — skipped", pat, e,
            )
    return compiled


def _shutdown_quietly(client: Any) -> None:
    """Stop a client that will not be used. Errors are logged, never raised."""
    try:
        client.shutdown()
    except Exception as e:
        logger.debug("Langfuse: client shutdown failed (%s)", e)


def _redact_text(text: str, patterns: list[re.Pattern[str]]) -> str:
    out = text
    for pat in patterns:
        out = pat.sub(REDACTED, out)
    return out


def _decode_json(text: str) -> Any:
    """Return the decoded value of JSON object, array or string text.

    Returns ``_NOT_JSON`` for any other text.
    """
    if not text.lstrip().startswith(("{", "[", '"')):
        return _NOT_JSON
    try:
        return json.loads(text)
    except ValueError:
        return _NOT_JSON


def _encode_json(value: Any, like: str) -> str:
    """Encode ``value`` as JSON text with the separators that ``like`` uses."""
    spaced = ": " in like or ", " in like
    separators = (", ", ": ") if spaced else (",", ":")
    return json.dumps(value, ensure_ascii=False, separators=separators)


def _redact_string(value: str, patterns: list[re.Pattern[str]]) -> str:
    """Return a redacted copy of a string, or ``value`` itself.

    The patterns match the string as text first. If the result is JSON
    text, they also match each string, key and scalar in the decoded
    value. If a decoded part changes, the value is encoded again with the
    same separators and the patterns match the new text. A match that
    the first step removed is not in the decoded value, so the new
    encoding cannot bring it back.

    If the text match makes JSON text invalid and the decoded original
    value also has a match (for example behind an escaped character), no
    single form is safe: a new encoding can lose the layout that the text
    match needed. The whole string then becomes the redaction marker.
    """
    text = _redact_text(value, patterns)
    decoded = _decode_json(text)
    if decoded is _NOT_JSON:
        if text == value:
            return value
        decoded = _decode_json(value)
        if decoded is _NOT_JSON:
            return text
        if _redact_json(decoded, patterns) is decoded:
            return text
        return REDACTED
    redacted = _redact_json(decoded, patterns)
    if redacted is not decoded:
        text = _redact_text(_encode_json(redacted, text), patterns)
    return value if text == value else text


def _redact_value(value: Any, patterns: list[re.Pattern[str]]) -> Any:
    """Return a redacted copy of an OTEL attribute value.

    Returns ``value`` itself when nothing matched, so callers can detect a
    change with ``is``. Text in bytes, mappings, sequences and serialized
    JSON is included. Non-UTF-8 bytes are replaced with the redaction marker.
    """
    if isinstance(value, bytes):
        try:
            text = value.decode("utf-8")
        except UnicodeDecodeError:
            return REDACTED.encode("utf-8")
        redacted = _redact_string(text, patterns)
        return value if redacted is text else redacted.encode("utf-8")
    if isinstance(value, str):
        return _redact_string(value, patterns)
    if isinstance(value, Mapping):
        items = {
            _redact_text(key, patterns): _redact_value(item, patterns)
            for key, item in value.items()
        }
        return value if items == value else items
    if isinstance(value, (list, tuple)):
        items = tuple(_redact_value(item, patterns) for item in value)
        return value if all(a is b for a, b in zip(value, items)) else items
    return value


def _is_metadata_attribute(key: Any) -> bool:
    return isinstance(key, str) and any(
        key == prefix or key.startswith(prefix + ".")
        for prefix in _METADATA_ATTRIBUTE_PREFIXES
    )


def _redact_json(value: Any, patterns: list[re.Pattern[str]]) -> Any:
    """Return a redacted copy of a decoded JSON value.

    Returns ``value`` itself when nothing matched. Strings go through
    :func:`_redact_string`. A number, boolean or null whose JSON text a
    pattern matches becomes the redacted text, as a string.
    """
    if isinstance(value, str):
        return _redact_string(value, patterns)
    if isinstance(value, dict):
        items: dict[str, Any] = {}
        changed = False
        for key, item in value.items():
            new_key = _redact_text(key, patterns)
            new_item = _redact_json(item, patterns)
            changed = changed or new_key != key or new_item is not item
            items[new_key] = new_item
        return items if changed else value
    if isinstance(value, list):
        items_list = [_redact_json(item, patterns) for item in value]
        if any(a is not b for a, b in zip(value, items_list)):
            return items_list
        return value
    text = json.dumps(value)
    redacted = _redact_text(text, patterns)
    return value if redacted == text else redacted


def _redact_metadata_value(value: Any, patterns: list[re.Pattern[str]]) -> Any:
    """Return a redacted copy of a Langfuse metadata attribute value.

    Returns ``value`` itself when nothing matched. The result is always
    JSON text. The SDK encodes each metadata value as JSON text:

    - A string value gets quotes from the SDK. The string is decoded and
      goes through :func:`_redact_string`, so the patterns do not match
      the quotes that the SDK adds.
    - An object, array, number or boolean gets no quotes. The attribute
      text goes through :func:`_redact_string`, as for other attributes.
      If the result is not JSON text, it is encoded as a JSON string.

    A value that is not JSON text is redacted as plain text.
    """
    if not isinstance(value, str):
        return _redact_value(value, patterns)
    try:
        decoded = json.loads(value)
    except ValueError:
        return _redact_value(value, patterns)
    if isinstance(decoded, str):
        redacted = _redact_string(decoded, patterns)
        if redacted is decoded:
            return value
        return json.dumps(redacted, ensure_ascii=False)
    redacted = _redact_string(value, patterns)
    if redacted is value:
        return value
    try:
        json.loads(redacted)
    except ValueError:
        return _encode_json_string(redacted, patterns)
    return redacted


def _encode_json_string(text: str, patterns: list[re.Pattern[str]]) -> str:
    """Encode text that has no match as a JSON string.

    The encoding adds an escape character in front of each quote and
    backslash. If a pattern matches the escaped text, the result is the
    JSON string of the redaction marker.
    """
    encoded = json.dumps(text, ensure_ascii=False)
    escaped = encoded[1:-1]
    if _redact_text(escaped, patterns) != escaped:
        return json.dumps(REDACTED)
    return encoded


def redact_attributes(
    attributes: Any, patterns: list[re.Pattern[str]],
) -> dict[str, Any]:
    """Return only the attributes that the patterns change, redacted."""
    changed: dict[str, Any] = {}
    if not patterns:
        return changed
    for key, value in attributes.items():
        if _is_metadata_attribute(key):
            redacted = _redact_metadata_value(value, patterns)
        else:
            redacted = _redact_value(value, patterns)
        if redacted is not value:
            changed[key] = redacted
    return changed


def _mask_otel_spans(*, params: Any) -> Any:
    """Redact span attributes before media extraction and export.

    Runs on the span processor's export thread for every batch this client
    sends. If it raises, Langfuse drops the whole batch, so a bug here
    loses spans and never sends them unredacted.
    """
    patterns = _redact_patterns
    if not patterns:
        return None

    from langfuse.types import MaskOtelSpansResult, OtelSpanPatch

    patches = {}
    for identifier, span in params.spans.items():
        changed = redact_attributes(span.attributes, patterns)
        if changed:
            patches[identifier] = OtelSpanPatch(set_attributes=changed)
    if not patches:
        return None
    return MaskOtelSpansResult(span_patches=patches)


def _install_redaction(client: Any) -> None:
    """Install masking ahead of the client's media-processing exporter.

    Requires the Langfuse 5 / OpenTelemetry 1.45 exporter layout. The
    client's span filter stays closed until this setup succeeds.
    """
    from langfuse._client.span_exporter import LangfuseTransformingSpanExporter
    from langfuse._client.span_processor import LangfuseSpanProcessor

    resources = client._resources
    processors = resources.tracer_provider._active_span_processor._span_processors
    matching = [
        processor for processor in processors
        if isinstance(processor, LangfuseSpanProcessor)
        and processor.public_key == resources.public_key
    ]
    if len(matching) != 1:
        raise RuntimeError("Expected one Langfuse span processor")
    batch = matching[0]._batch_processor
    batch._exporter = LangfuseTransformingSpanExporter(
        exporter=batch._exporter,
        media_manager=None,
        mask_otel_spans=_mask_otel_spans,
    )


class _SpanSessions:
    """The session id of each recent span, for at most ``max_spans`` spans.

    Each span that ends with a session id records it under its span. A
    lookup moves the span to the newest record, and when the map is full,
    the span with the oldest record goes first. Thread-safe: spans start
    and end on the event loop and on LangSmith's background thread.
    """

    def __init__(self, max_spans: int) -> None:
        self._max_spans = max_spans
        self._ids: OrderedDict[tuple[int, int], str] = OrderedDict()
        self._lock = threading.Lock()

    def get(self, key: tuple[int, int]) -> str | None:
        with self._lock:
            session_id = self._ids.get(key)
            if session_id is not None:
                self._ids.move_to_end(key)
            return session_id

    def record(self, key: tuple[int, int], session_id: str) -> None:
        with self._lock:
            self._ids[key] = session_id
            self._ids.move_to_end(key)
            while len(self._ids) > self._max_spans:
                self._ids.popitem(last=False)

    def __len__(self) -> int:
        with self._lock:
            return len(self._ids)


def _span_key(span: Any) -> tuple[int, int] | None:
    """The trace id and span id of a span of this process, or None.

    None for an invalid span context, and for a remote one: a span context
    from another process (or from a header) is not a span that this
    processor saw end.
    """
    context = span.get_span_context()
    if context is None or not context.is_valid or context.is_remote:
        return None
    return (context.trace_id, context.span_id)


def _copy_parent_session_id(
    span: Any, parent_context: Any, span_sessions: _SpanSessions,
) -> None:
    """Give a starting span its parent span's session id, if it has no
    ``session.id`` attribute.

    ``propagate_attributes`` puts the session id on the spans that start in
    its context. LangSmith starts a child span on its background thread, with
    a context that holds only the parent, so the child starts without one.
    If that context holds the live parent span, the id comes from its
    attributes. If it holds only the parent's span context (LangSmith does
    this for a run that ended), the id comes from the record that
    :func:`_record_session_id` made when the parent ended.

    Never raises: OpenTelemetry calls span processors without a guard, on
    the thread that starts the span.
    """
    try:
        attributes = getattr(span, "attributes", None)
        if attributes is not None and _SESSION_ID_ATTRIBUTE in attributes:
            return
        from opentelemetry import trace as otel_trace

        parent = otel_trace.get_current_span(parent_context)
        session_id = _session_id_of(parent)
        if session_id is None:
            parent_key = _span_key(parent)
            if parent_key is not None:
                session_id = span_sessions.get(parent_key)
        if session_id is not None:
            span.set_attribute(_SESSION_ID_ATTRIBUTE, session_id)
    except Exception as e:
        logger.debug("Langfuse: session id copy failed (%s)", e)


def _record_session_id(span: Any, span_sessions: _SpanSessions) -> None:
    """Record the session id of an ending span, for its children that start
    after it ended. The attributes of an ended span do not change. Never
    raises, as :func:`_copy_parent_session_id`."""
    try:
        session_id = _session_id_of(span)
        key = _span_key(span)
        if session_id is not None and key is not None:
            span_sessions.record(key, session_id)
    except Exception as e:
        logger.debug("Langfuse: session id record failed (%s)", e)


def _session_id_of(span: Any) -> str | None:
    """The session id attribute of a span, or None. A ``NonRecordingSpan``
    has no attributes."""
    value = (getattr(span, "attributes", None) or {}).get(_SESSION_ID_ATTRIBUTE)
    return value if isinstance(value, str) and value else None


def _install_session_propagation(client: Any) -> None:
    """Add the span processor that copies session ids to child spans.

    It goes on the client's tracer provider, after the Langfuse span
    processor. The order does not matter for the filter: a child span gets
    the id when it starts, and the filter reads it when the span ends.
    """
    from opentelemetry.sdk.trace import SpanProcessor

    class _SessionIdProcessor(SpanProcessor):
        def __init__(self) -> None:
            self._span_sessions = _SpanSessions(_SPAN_SESSIONS_MAX)

        def on_start(self, span: Any, parent_context: Any = None) -> None:
            _copy_parent_session_id(span, parent_context, self._span_sessions)

        def on_end(self, span: Any) -> None:
            _record_session_id(span, self._span_sessions)

    client._resources.tracer_provider.add_span_processor(_SessionIdProcessor())


@contextmanager
def attributes(
    *,
    session_id: str | None = None,
    user_id: str | None = None,
    tags: list[str] | None = None,
    metadata: dict[str, Any] | None = None,
) -> Iterator[None]:
    """Wrap a block so OTEL spans inside it carry these Langfuse attributes.

    With a session id, the LangSmith runs of the block start a new trace
    (:func:`_start_langsmith_trace`). No-op when Langfuse is disabled. Setup failures (missing optional
    package, ``propagate_attributes`` raising on bad kwargs) are logged
    and the block runs without propagation. Exceptions thrown into the
    yielded block (e.g. ``asyncio.TimeoutError`` from the engine's idle-
    timeout path) propagate normally — they are never swallowed and never
    converted into a spurious ``RuntimeError`` from a double-yield.
    """
    if not _enabled:
        yield
        return

    try:
        from langfuse import propagate_attributes
    except Exception:
        yield
        return

    kwargs: dict[str, Any] = {}
    if session_id:
        kwargs["session_id"] = session_id
    if user_id:
        kwargs["user_id"] = user_id
    if tags:
        kwargs["tags"] = list(tags)
    if metadata:
        # Filter out None values — Langfuse rejects them in some versions.
        clean_meta = {k: v for k, v in metadata.items() if v is not None}
        if clean_meta:
            kwargs["metadata"] = clean_meta

    # Guard ENTER only — never wrap the yield. ExitStack closes the inner
    # context on the way out even when the yielded block raises, so spans
    # are still finalized correctly. A previous version wrapped the yield
    # in a try/except Exception and yielded a second time on failure,
    # which produced "RuntimeError: generator didn't stop after throw()"
    # whenever an exception was thrown into the yield, masking the real
    # exception (e.g. the engine's asyncio.TimeoutError).
    with ExitStack() as stack:
        try:
            stack.enter_context(propagate_attributes(**kwargs))
        except Exception as e:
            logger.debug(
                "Langfuse propagate_attributes failed (%s) — continuing", e,
            )
        if session_id:
            _start_langsmith_trace(stack)
        yield


@contextmanager
def new_langsmith_trace() -> Iterator[None]:
    """Wrap a block so its LangSmith runs, and those of the tasks that it
    starts, have no LangSmith parent. No-op when Langfuse is disabled.

    For the connection of a Claude client: the SDK starts the task that runs
    the client's hooks there, and the tool runs of the hooks take their
    parent from that task's context when the turn has no run (an untraced
    turn).
    """
    if not _enabled:
        yield
        return
    with ExitStack() as stack:
        _start_langsmith_trace(stack)
        yield


def _start_langsmith_trace(stack: ExitStack) -> None:
    """Make the LangSmith runs of a block start a new trace.

    A tool of one session can start a turn of another session in a new task
    (a plan revision does). The task inherits the LangSmith context of the
    tool call, which has the tool's run as the parent. LangSmith then starts
    the turn's runs as children of that run, in a context without the turn's
    session id, so the turn would get the other session's id.

    ``tracing_context`` sets each of its keys. The client of the context
    stays; Nerve sets no other key. Errors are logged, never raised.
    """
    try:
        from langsmith.run_helpers import get_tracing_context, tracing_context

        client = get_tracing_context().get("client")
        stack.enter_context(tracing_context(parent=False, client=client))
    except Exception as e:
        logger.debug("Langfuse: new LangSmith trace failed (%s)", e)


def redact(text: str) -> str:
    """Apply configured redact patterns to a string. No-op when disabled."""
    if not _enabled or not text or not _redact_patterns:
        return text
    return _redact_text(text, _redact_patterns)


def flush(timeout: float = 5.0) -> None:
    """Flush pending spans. Safe to call when disabled. Swallows errors.

    The ``timeout`` arg is accepted for forward compatibility — the current
    Langfuse Python SDK doesn't expose a per-call timeout on ``flush()``.
    """
    global _last_flush_at
    if not _enabled or _client is None:
        return
    try:
        _client.flush()
        _last_flush_at = datetime.now(timezone.utc).isoformat()
    except Exception as e:
        logger.debug("Langfuse flush failed (%s)", e)

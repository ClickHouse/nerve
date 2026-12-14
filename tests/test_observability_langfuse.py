"""Tests for nerve.observability.langfuse — covers no-op behavior when
keys are absent, redaction, init wiring with mocked SDK, and flush.

The ``init_langfuse`` tests patch ``sys.modules`` with a fake SDK before
``init_langfuse`` runs, so they never touch the real packages or the
network. The span redaction tests use the real ``langfuse`` types and span
processor (skipped when the package is missing), because the hook contract
belongs to the SDK.
"""

from __future__ import annotations

import asyncio
import base64
import json
import os
import re
import sys
from queue import Queue
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from nerve.observability import langfuse as lf


@pytest.fixture(autouse=True)
def _reset_lf_state(monkeypatch):
    """Reset module state and clear LANGFUSE_* env vars between tests."""
    lf._enabled = False
    lf._host = ""
    lf._project_id = None
    lf._redact_patterns = []
    lf._last_flush_at = None
    lf._auth_ok = False
    lf._usage_rewriter = False
    lf._client = None
    lf._session_mode = lf.SESSIONS_ALL
    lf._traced_sessions = frozenset()
    lf._spans_sent = 0
    lf._spans_dropped = 0
    lf._unpatched_receive_messages = None
    for var in (
        "LANGFUSE_PUBLIC_KEY", "LANGFUSE_SECRET_KEY", "LANGFUSE_HOST",
        "LANGFUSE_BASE_URL",
        "LANGSMITH_OTEL_ENABLED", "LANGSMITH_OTEL_ONLY", "LANGSMITH_TRACING",
    ):
        monkeypatch.delenv(var, raising=False)
    yield
    lf._enabled = False
    lf._redact_patterns = []
    lf._client = None
    lf._session_mode = lf.SESSIONS_ALL
    lf._traced_sessions = frozenset()
    lf._unpatched_receive_messages = None


def _config_with(**kwargs):
    """Build a minimal config-shaped object with a ``langfuse`` attr."""
    from nerve.config import LangfuseConfig
    cfg = SimpleNamespace()
    cfg.langfuse = LangfuseConfig(**kwargs)
    return cfg


# ---------------------------------------------------------------------------
# init_langfuse — disabled paths
# ---------------------------------------------------------------------------


def test_init_noop_without_keys():
    assert lf.init_langfuse(_config_with()) is False
    assert lf.is_enabled() is False
    status = lf.get_status()
    assert status["enabled"] is False
    assert status["auth_ok"] is False
    assert status["host"] is None


def test_init_noop_when_only_public_key():
    assert lf.init_langfuse(_config_with(public_key="pk-lf-x")) is False


def test_init_noop_when_only_secret_key():
    assert lf.init_langfuse(_config_with(secret_key="sk-lf-x")) is False


def test_init_noop_when_config_lacks_langfuse_attr():
    """If the config object has no ``langfuse`` field at all, init bails."""
    bare = SimpleNamespace()
    assert lf.init_langfuse(bare) is False


# ---------------------------------------------------------------------------
# init_langfuse — happy path with mocked SDK
# ---------------------------------------------------------------------------


class _FakeApiError(Exception):
    """Stands in for langfuse.api.core.api_error.ApiError."""

    def __init__(self, status_code: int | None) -> None:
        super().__init__(f"status_code: {status_code}")
        self.status_code = status_code


def _install_fake_langfuse(monkeypatch, *, auth_ok: bool = True):
    """Install a fake langfuse + langsmith + opentelemetry-instrumentation
    into sys.modules so ``init_langfuse`` doesn't touch the real packages.

    ``auth_ok=True`` makes the key check return one project; ``False`` makes
    it raise an HTTP 401 error. Returns the client, the ``Langfuse``
    constructor, and the configure_claude_agent_sdk and AnthropicInstrumentor
    mocks so tests can assert they were called.
    """
    fake_client = MagicMock()
    if auth_ok:
        fake_client.api.projects.get.return_value = SimpleNamespace(
            data=[SimpleNamespace(id="proj-test", name="test project")],
        )
    else:
        fake_client.api.projects.get.side_effect = _FakeApiError(401)
    fake_client.flush = MagicMock()

    fake_lf = MagicMock()
    fake_lf.Langfuse = MagicMock(return_value=fake_client)
    fake_filter = MagicMock()
    fake_filter.is_default_export_span.return_value = True
    fake_install = MagicMock()
    monkeypatch.setattr(lf, "_install_redaction", fake_install)
    # propagate_attributes returns a context manager — use MagicMock's
    # __enter__/__exit__ defaults.
    fake_lf.propagate_attributes = MagicMock(return_value=MagicMock(
        __enter__=MagicMock(return_value=None),
        __exit__=MagicMock(return_value=False),
    ))

    fake_configure = MagicMock()
    fake_langsmith_int = MagicMock()
    fake_langsmith_int.configure_claude_agent_sdk = fake_configure

    fake_instrumentor_inst = MagicMock()
    fake_instrumentor_cls = MagicMock(return_value=fake_instrumentor_inst)
    fake_anthropic_instr = MagicMock()
    fake_anthropic_instr.AnthropicInstrumentor = fake_instrumentor_cls

    monkeypatch.setitem(sys.modules, "langfuse", fake_lf)
    monkeypatch.setitem(sys.modules, "langfuse._client.span_filter", fake_filter)
    monkeypatch.setitem(sys.modules, "langsmith", MagicMock())
    monkeypatch.setitem(sys.modules, "langsmith.integrations", MagicMock())
    monkeypatch.setitem(
        sys.modules, "langsmith.integrations.claude_agent_sdk",
        fake_langsmith_int,
    )
    monkeypatch.setitem(sys.modules, "opentelemetry", MagicMock())
    monkeypatch.setitem(sys.modules, "opentelemetry.instrumentation", MagicMock())
    monkeypatch.setitem(
        sys.modules, "opentelemetry.instrumentation.anthropic",
        fake_anthropic_instr,
    )
    return SimpleNamespace(
        client=fake_client,
        constructor=fake_lf.Langfuse,
        install=fake_install,
        span_filter=fake_filter.is_default_export_span,
        configure=fake_configure,
        instrumentor_inst=fake_instrumentor_inst,
        instrumentor_cls=fake_instrumentor_cls,
    )


def test_init_with_keys_passes_keys_to_client_and_calls_instrumentors(monkeypatch):
    fakes = _install_fake_langfuse(monkeypatch, auth_ok=True)

    cfg = _config_with(
        public_key="pk-lf-test",
        secret_key="sk-lf-test",
        host="https://cloud.langfuse.com/",
    )
    assert lf.init_langfuse(cfg) is True
    assert lf.is_enabled() is True

    # The keys go to the client constructor.
    fakes.constructor.assert_called_once()
    kwargs = fakes.constructor.call_args.kwargs
    assert kwargs["public_key"] == "pk-lf-test"
    assert kwargs["secret_key"] == "sk-lf-test"
    assert kwargs["base_url"] == "https://cloud.langfuse.com"
    fakes.install.assert_called_once_with(fakes.client)
    assert kwargs["should_export_span"](object()) is True
    fakes.span_filter.return_value = False
    assert kwargs["should_export_span"](object()) is False

    # LangSmith flags are set; they hold no credentials.
    assert os.environ["LANGSMITH_OTEL_ENABLED"] == "true"
    assert os.environ["LANGSMITH_OTEL_ONLY"] == "true"
    assert os.environ["LANGSMITH_TRACING"] == "true"

    # Key check ran once and its project id reaches the status block.
    fakes.client.api.projects.get.assert_called_once()
    status = lf.get_status()
    assert status["project_id"] == "proj-test"
    assert status["auth_ok"] is True
    assert status["host"] == "https://cloud.langfuse.com"

    # Instrumentors called
    fakes.configure.assert_called_once()
    fakes.instrumentor_cls.assert_called_once()
    fakes.instrumentor_inst.instrument.assert_called_once()


def test_init_keeps_keys_out_of_the_process_environment(monkeypatch):
    """Child processes (the Claude CLI, shell tools, Codex) copy
    ``os.environ``, so the keys must never be written there."""
    _install_fake_langfuse(monkeypatch, auth_ok=True)
    cfg = _config_with(public_key="pk-lf-test", secret_key="sk-lf-test")
    assert lf.init_langfuse(cfg) is True

    assert "LANGFUSE_PUBLIC_KEY" not in os.environ
    assert "LANGFUSE_SECRET_KEY" not in os.environ
    assert "LANGFUSE_HOST" not in os.environ
    assert not any("sk-lf-test" in value for value in os.environ.values())


@pytest.mark.parametrize("status_code", [401, 403])
def test_init_disabled_when_host_rejects_keys(monkeypatch, status_code):
    fakes = _install_fake_langfuse(monkeypatch, auth_ok=True)
    fakes.client.api.projects.get.side_effect = _FakeApiError(status_code)
    cfg = _config_with(public_key="pk-lf-bad", secret_key="sk-lf-bad")

    assert lf.init_langfuse(cfg) is False
    assert lf.is_enabled() is False
    fakes.client.shutdown.assert_called_once()
    fakes.configure.assert_not_called()
    fakes.instrumentor_cls.assert_not_called()


def test_init_disabled_when_auth_check_fails(monkeypatch):
    _install_fake_langfuse(monkeypatch, auth_ok=False)
    cfg = _config_with(public_key="pk-lf-bad", secret_key="sk-lf-bad")
    assert lf.init_langfuse(cfg) is False
    assert lf.is_enabled() is False


def test_init_disabled_when_no_project_matches_keys(monkeypatch):
    fakes = _install_fake_langfuse(monkeypatch, auth_ok=True)
    fakes.client.api.projects.get.return_value = SimpleNamespace(data=[])
    cfg = _config_with(public_key="pk-lf-x", secret_key="sk-lf-x")

    assert lf.init_langfuse(cfg) is False
    assert lf.is_enabled() is False
    fakes.client.shutdown.assert_called_once()


@pytest.mark.parametrize(
    "error", [ConnectionError("network down"), _FakeApiError(503)],
)
def test_init_stays_enabled_when_key_check_cannot_reach_host(monkeypatch, error):
    """A Langfuse outage at startup must not turn tracing off until the
    next restart; only a rejected key pair does that."""
    fakes = _install_fake_langfuse(monkeypatch, auth_ok=True)
    fakes.client.api.projects.get.side_effect = error
    cfg = _config_with(public_key="pk-lf-x", secret_key="sk-lf-x")

    assert lf.init_langfuse(cfg) is True
    assert lf.is_enabled() is True
    status = lf.get_status()
    assert status["auth_ok"] is False
    assert status["project_id"] is None
    fakes.client.shutdown.assert_not_called()
    fakes.configure.assert_called_once()
    fakes.instrumentor_inst.instrument.assert_called_once()


def test_init_disabled_when_client_constructor_raises(monkeypatch):
    fakes = _install_fake_langfuse(monkeypatch, auth_ok=True)
    fakes.constructor.side_effect = ValueError("bad base_url")
    cfg = _config_with(public_key="pk-lf-x", secret_key="sk-lf-x")

    assert lf.init_langfuse(cfg) is False
    assert lf.is_enabled() is False
    fakes.configure.assert_not_called()


def test_init_keeps_export_closed_when_redaction_setup_fails(monkeypatch):
    fakes = _install_fake_langfuse(monkeypatch)

    def fail_install(client):
        assert fakes.constructor.call_args.kwargs["should_export_span"](object()) is False
        raise AttributeError("unsupported exporter layout")

    fakes.install.side_effect = fail_install
    assert lf.init_langfuse(_config_with(public_key="pk-test", secret_key="sk-test")) is False
    assert fakes.constructor.call_args.kwargs["should_export_span"](object()) is False
    fakes.client.shutdown.assert_called_once()
    fakes.configure.assert_not_called()
    fakes.instrumentor_cls.assert_not_called()


def test_init_continues_when_anthropic_instrumentor_fails(monkeypatch):
    """Failing to instrument Anthropic SDK shouldn't disable the rest."""
    fakes = _install_fake_langfuse(monkeypatch, auth_ok=True)
    fakes.instrumentor_inst.instrument.side_effect = RuntimeError("boom")

    cfg = _config_with(public_key="pk-lf-x", secret_key="sk-lf-x")
    assert lf.init_langfuse(cfg) is True  # still enabled overall
    assert lf.is_enabled() is True


# ---------------------------------------------------------------------------
# attributes()
# ---------------------------------------------------------------------------


def test_attributes_nullcontext_when_disabled():
    """When disabled, attributes() must yield without touching the SDK."""
    with lf.attributes(session_id="s1", tags=["a"]):
        pass  # Just verify no crash and the block runs.


def test_attributes_calls_propagate_when_enabled(monkeypatch):
    fakes = _install_fake_langfuse(monkeypatch, auth_ok=True)
    cfg = _config_with(public_key="pk-lf", secret_key="sk-lf")
    assert lf.init_langfuse(cfg) is True

    with lf.attributes(
        session_id="s1",
        user_id="u1",
        tags=["source:web", "model:opus-4-8"],
        metadata={"k": "v", "ignored": None},
    ):
        pass

    # Called once with the expected kwargs (None values stripped).
    sys.modules["langfuse"].propagate_attributes.assert_called_once()
    call_kwargs = sys.modules["langfuse"].propagate_attributes.call_args.kwargs
    assert call_kwargs["session_id"] == "s1"
    assert call_kwargs["user_id"] == "u1"
    assert call_kwargs["tags"] == ["source:web", "model:opus-4-8"]
    assert call_kwargs["metadata"] == {"k": "v"}


def test_attributes_propagates_exception_thrown_into_yield(monkeypatch):
    """Regression: an exception raised inside the with-block must propagate
    as itself, not get swallowed and rethrown as RuntimeError from a
    double-yield.

    Pre-fix the ``except Exception`` branch caught the thrown-in exception
    and ``yield``ed a second time, which violated the
    @contextmanager generator protocol and produced
    ``RuntimeError("generator didn't stop after throw()")``. The engine's
    idle-timeout path throws ``asyncio.TimeoutError`` into this context
    manager and relies on the same type coming back out so its retry
    logic catches it.
    """
    import asyncio

    _install_fake_langfuse(monkeypatch, auth_ok=True)
    cfg = _config_with(public_key="pk-lf", secret_key="sk-lf")
    assert lf.init_langfuse(cfg) is True

    with pytest.raises(asyncio.TimeoutError, match="idle"):
        with lf.attributes(session_id="s1", tags=["a"]):
            raise asyncio.TimeoutError("idle")


def test_attributes_propagates_exception_when_setup_fails(monkeypatch):
    """If ``propagate_attributes()`` itself raises during setup,
    ``attributes()`` falls back to a bare yield AND must still propagate
    exceptions raised inside the with-block.
    """
    import asyncio

    _install_fake_langfuse(monkeypatch, auth_ok=True)
    cfg = _config_with(public_key="pk-lf", secret_key="sk-lf")
    assert lf.init_langfuse(cfg) is True
    sys.modules["langfuse"].propagate_attributes = MagicMock(
        side_effect=RuntimeError("bad kwargs"),
    )

    with pytest.raises(asyncio.TimeoutError, match="idle"):
        with lf.attributes(session_id="s1"):
            raise asyncio.TimeoutError("idle")


def test_attributes_propagates_non_timeout_exceptions(monkeypatch):
    """Generalize the regression: ANY exception type raised inside the
    block must propagate unchanged (not just TimeoutError)."""
    _install_fake_langfuse(monkeypatch, auth_ok=True)
    cfg = _config_with(public_key="pk-lf", secret_key="sk-lf")
    assert lf.init_langfuse(cfg) is True

    with pytest.raises(ValueError, match="boom"):
        with lf.attributes(session_id="s1"):
            raise ValueError("boom")


def test_attributes_normal_exit_when_block_succeeds(monkeypatch):
    """Sanity: a clean exit through the block still works after the fix
    (regression coverage doesn't paper over normal use)."""
    _install_fake_langfuse(monkeypatch, auth_ok=True)
    cfg = _config_with(public_key="pk-lf", secret_key="sk-lf")
    assert lf.init_langfuse(cfg) is True

    ran = False
    with lf.attributes(session_id="s1", tags=["normal"]):
        ran = True
    assert ran is True


# ---------------------------------------------------------------------------
# redact()
# ---------------------------------------------------------------------------


def test_redact_noop_when_disabled():
    # Even with patterns set, when not enabled redact returns input unchanged.
    lf._redact_patterns = [re.compile(r"sk-ant-\w+")]
    assert lf.redact("hello sk-ant-AAAA") == "hello sk-ant-AAAA"


def test_redact_strips_anthropic_key_when_enabled():
    lf._enabled = True
    lf._redact_patterns = [re.compile(r"sk-ant-[A-Za-z0-9_\-]+")]
    assert lf.redact("API key: sk-ant-AAAABBBBCC123") == "API key: [REDACTED]"


def test_redact_handles_empty_input():
    lf._enabled = True
    lf._redact_patterns = [re.compile(r"x+")]
    assert lf.redact("") == ""


def test_redact_handles_no_patterns():
    lf._enabled = True
    lf._redact_patterns = []
    assert lf.redact("anything") == "anything"


# ---------------------------------------------------------------------------
# Span redaction on export (mask_otel_spans)
# ---------------------------------------------------------------------------

# Synthetic values in the shape of the default patterns. Not real keys.
_FAKE_ANTHROPIC_KEY = "sk-ant-" + "A1b2C3d4" * 4
_FAKE_LANGFUSE_SECRET = "sk-lf-" + "0f0f0f0f" * 4


def _default_patterns():
    from nerve.config import LangfuseConfig
    return lf._compile_patterns(LangfuseConfig().redact_patterns)


def test_compile_patterns_skips_invalid_regex():
    compiled = lf._compile_patterns(["(", r"ok-\d+"])
    assert [p.pattern for p in compiled] == [r"ok-\d+"]


def test_redact_attributes_returns_only_changed_values():
    patterns = _default_patterns()
    attributes = {
        "gen_ai.prompt.0.content": f"use {_FAKE_ANTHROPIC_KEY} for the call",
        "gen_ai.prompt.1.content": "nothing secret here",
        "gen_ai.usage.input_tokens": 12,
        "langfuse.trace.tags": ("source:web", _FAKE_LANGFUSE_SECRET),
        "flags": (True, False),
    }
    changed = lf.redact_attributes(attributes, patterns)

    assert changed == {
        "gen_ai.prompt.0.content": "use [REDACTED] for the call",
        "langfuse.trace.tags": ("source:web", "[REDACTED]"),
    }


def test_redact_attributes_without_patterns_changes_nothing():
    assert lf.redact_attributes({"a": _FAKE_ANTHROPIC_KEY}, []) == {}


def test_redact_attributes_handles_nested_values_and_bytes():
    value = {
        "nested": [{"token": _FAKE_ANTHROPIC_KEY.encode(), "count": 12}],
        "binary": b"\xff" + _FAKE_ANTHROPIC_KEY.encode(),
        "flags": (True, False),
    }
    changed = lf.redact_attributes({"input": value}, _default_patterns())
    assert changed == {"input": {
        "nested": ({"token": b"[REDACTED]", "count": 12},),
        "binary": b"[REDACTED]",
        "flags": (True, False),
    }}
    assert value["nested"][0]["token"] == _FAKE_ANTHROPIC_KEY.encode()


@pytest.mark.parametrize("as_bytes", [False, True])
def test_redact_attributes_decodes_json_text(as_bytes):
    value = json.dumps({"input": "private-π-token line1\nline2"})
    if as_bytes:
        value = value.encode()
    patterns = lf._compile_patterns(["private-π-token", "line1\nline2"])
    changed = lf.redact_attributes({"input": value}, patterns)
    assert json.loads(changed["input"]) == {"input": "[REDACTED] [REDACTED]"}
    assert isinstance(changed["input"], type(value))


def test_redact_attributes_preserves_unmatched_values():
    attributes = {
        "json": b'{"input": "plain text"}',
        "nested": {"items": ("plain text", 1, None)},
        "invalid_json": '{"input":',
    }
    assert lf.redact_attributes(attributes, _default_patterns()) == {}


_METADATA_KEYS = (
    "langfuse.trace.metadata.note",
    "langfuse.observation.metadata.note",
    "langfuse.trace.metadata",
    "langfuse.observation.metadata",
)


@pytest.mark.parametrize("key", _METADATA_KEYS)
@pytest.mark.parametrize(("decoded", "expected"), [
    (f"key {_FAKE_ANTHROPIC_KEY} here", "key [REDACTED] here"),
    ({"outer": {"inner": _FAKE_ANTHROPIC_KEY}, "count": 3},
     {"outer": {"inner": "[REDACTED]"}, "count": 3}),
    ([_FAKE_LANGFUSE_SECRET, {"items": [1, _FAKE_ANTHROPIC_KEY]}, None, True],
     ["[REDACTED]", {"items": [1, "[REDACTED]"]}, None, True]),
    (json.dumps({"input": _FAKE_ANTHROPIC_KEY}), '{"input": "[REDACTED]"}'),
])
def test_redact_attributes_keeps_metadata_json(key, decoded, expected):
    value = json.dumps(decoded, ensure_ascii=False)
    changed = lf.redact_attributes({key: value}, _default_patterns())

    assert json.loads(changed[key]) == expected
    assert _FAKE_ANTHROPIC_KEY not in changed[key]
    assert _FAKE_LANGFUSE_SECRET not in changed[key]


# A string value: the patterns do not see the quotes that the SDK adds. An
# object value: the patterns see its text, the match breaks the JSON and the
# decoded value also has a match, so the whole value fails closed.
@pytest.mark.parametrize(("pattern", "decoded", "expected"), [
    (r'"', 'say "hi"', "say [REDACTED]hi[REDACTED]"),
    (r'"', {"quote": 'a "b"'}, "[REDACTED]"),
    (r'token="[^"]*"', 'token="abc" end', "[REDACTED] end"),
    (r"(?s).+", "line1\nline2", "[REDACTED]"),
    (r"(?s).+", {"a": "b"}, "[REDACTED]"),
])
def test_metadata_pattern_that_matches_quotes_keeps_json(pattern, decoded, expected):
    key = "langfuse.trace.metadata.note"
    changed = lf.redact_attributes(
        {key: json.dumps(decoded)}, lf._compile_patterns([pattern]),
    )
    assert json.loads(changed[key]) == expected


@pytest.mark.parametrize("decoded", [
    1234567890123, {"account": 1234567890123, "ok": 7}, [1234567890123],
])
def test_metadata_number_that_matches_makes_the_value_a_redacted_string(decoded):
    # The text match on the number breaks the JSON text, and the decoded
    # number also matches, so an object or array fails closed.
    key = "langfuse.observation.metadata.account"
    changed = lf.redact_attributes(
        {key: json.dumps(decoded)}, lf._compile_patterns([r"\d{10,}"]),
    )
    assert json.loads(changed[key]) == "[REDACTED]"


def test_metadata_object_with_leaf_match_keeps_its_shape():
    key = "langfuse.trace.metadata.cfg"
    value = json.dumps({"token": _FAKE_ANTHROPIC_KEY, "keep": "x"}, separators=(",", ":"))
    changed = lf.redact_attributes({key: value}, _default_patterns())
    assert json.loads(changed[key]) == {"token": "[REDACTED]", "keep": "x"}


def test_metadata_object_text_that_is_not_json_becomes_a_json_string():
    key = "langfuse.trace.metadata.cfg"
    value = json.dumps({"a": {"token": "TOP-SECRET"}}, separators=(",", ":"))
    changed = lf.redact_attributes({key: value}, lf._compile_patterns([r'token":"[^"]*"']))
    assert json.loads(changed[key]) == '{"a":{"[REDACTED]}}'


def test_metadata_json_string_form_with_a_match_becomes_the_marker():
    # The text match breaks the JSON and leaves text with quotes. The JSON
    # string form escapes each quote, and the backslash pattern matches it.
    key = "langfuse.observation.metadata.cfg"
    value = json.dumps({"token": "TOP-SECRET", "b": "c"}, separators=(",", ":"))
    patterns = lf._compile_patterns([r'token":"[^"]*"', r"\\"])
    changed = lf.redact_attributes({key: value}, patterns)
    assert changed == {key: '"[REDACTED]"'}


def test_metadata_value_that_is_not_json_is_redacted_as_text():
    key = "langfuse.trace.metadata.note"
    raw = f"raw {_FAKE_ANTHROPIC_KEY} value"
    changed = lf.redact_attributes({key: raw}, _default_patterns())
    assert changed == {key: "raw [REDACTED] value"}


def test_metadata_without_matches_is_unchanged():
    attributes = {
        "langfuse.trace.metadata.note": json.dumps("plain text"),
        "langfuse.observation.metadata.nested": json.dumps({"a": [1, "b", None]}),
        "langfuse.trace.metadata.count": "3",
    }
    assert lf.redact_attributes(attributes, _default_patterns()) == {}


@pytest.mark.parametrize("key", [
    "gen_ai.custom",
    "langfuse.trace.metadatax",
    "langfuse.trace.tags",
])
def test_other_attributes_keep_plain_text_redaction(key):
    changed = lf.redact_attributes(
        {key: "1234567890123"}, lf._compile_patterns([r"\d{10,}"]),
    )
    assert changed == {key: "[REDACTED]"}


# A pattern that spans JSON syntax only matches the text form of a value.
_JSON_TEXT_PATTERNS = (
    (r'token":"[^"]*"', '{"token":"TOP-SECRET"}', '{"[REDACTED]}'),
    (r'token": "[^"]*"', '{"token": "TOP-SECRET"}', '{"[REDACTED]}'),
)


@pytest.mark.parametrize("key", [
    "langfuse.trace.metadata.note", "langfuse.observation.metadata",
])
@pytest.mark.parametrize(("pattern", "text", "expected"), _JSON_TEXT_PATTERNS)
def test_metadata_string_that_holds_json_is_matched_as_text(key, pattern, text, expected):
    changed = lf.redact_attributes(
        {key: json.dumps(text)}, lf._compile_patterns([pattern]),
    )
    assert json.loads(changed[key]) == expected
    assert "TOP-SECRET" not in changed[key]


@pytest.mark.parametrize("key", ["input", "gen_ai.prompt"])
@pytest.mark.parametrize(("pattern", "text", "expected"), _JSON_TEXT_PATTERNS)
def test_attribute_that_holds_json_is_matched_as_text(key, pattern, text, expected):
    changed = lf.redact_attributes({key: text}, lf._compile_patterns([pattern]))
    assert changed == {key: expected}


@pytest.mark.parametrize(("indent", "pattern"), [
    (None, r'token": "[^"]*"'),
    (2, r'\n  "token": "[^"]*"'),
])
@pytest.mark.parametrize("key", [
    "input", "langfuse.trace.metadata.note", "langfuse.observation.metadata",
])
def test_text_match_and_decoded_match_in_one_json_value_fail_closed(key, indent, pattern):
    # The text match breaks the JSON text. The second secret has an escaped
    # character, so only the decoded value shows it. A new encoding drops
    # the indentation that the indented pattern needs.
    value = json.dumps({"token": "TOP-SECRET", "note": "private-π-token"}, indent=indent)
    patterns = lf._compile_patterns([pattern, "private-π-token"])
    metadata = key.startswith("langfuse.")
    attribute = json.dumps(value) if metadata else value
    redacted = lf.redact_attributes({key: attribute}, patterns)[key]
    assert (json.loads(redacted) if metadata else redacted) == "[REDACTED]"


def test_number_in_json_text_fails_closed_when_the_text_match_breaks_json():
    value = json.dumps({"account": 1234567890123, "ok": 7})
    changed = lf.redact_attributes(
        {"input": value}, lf._compile_patterns([r"\d{10,}"]),
    )
    assert changed == {"input": "[REDACTED]"}


def test_mask_hook_patches_only_spans_with_secrets():
    types = pytest.importorskip("langfuse.types", reason="langfuse not installed")
    lf._redact_patterns = _default_patterns()

    def span(span_id: str, attributes: dict):
        return types.OtelSpanData(
            trace_id="0" * 32, span_id=span_id, parent_span_id=None,
            name="claude.assistant.turn", instrumentation_scope_name="langsmith",
            instrumentation_scope_version=None, attributes=attributes,
            resource_attributes={},
        )

    secret_id = types.OtelSpanIdentifier(trace_id="0" * 32, span_id="1" * 16)
    clean_id = types.OtelSpanIdentifier(trace_id="0" * 32, span_id="2" * 16)
    params = types.MaskOtelSpansParams(spans={
        secret_id: span("1" * 16, {"output": f"key={_FAKE_LANGFUSE_SECRET}"}),
        clean_id: span("2" * 16, {"output": "plain text"}),
    })

    result = lf._mask_otel_spans(params=params)

    assert isinstance(result, types.MaskOtelSpansResult)
    assert set(result.span_patches) == {secret_id}
    assert dict(result.span_patches[secret_id].set_attributes) == {
        "output": "key=[REDACTED]",
    }


def test_mask_hook_returns_none_without_patterns_or_matches():
    types = pytest.importorskip("langfuse.types", reason="langfuse not installed")
    identifier = types.OtelSpanIdentifier(trace_id="0" * 32, span_id="1" * 16)
    params = types.MaskOtelSpansParams(spans={
        identifier: types.OtelSpanData(
            trace_id="0" * 32, span_id="1" * 16, parent_span_id=None, name="s",
            instrumentation_scope_name="langsmith",
            instrumentation_scope_version=None,
            attributes={"output": "plain text"}, resource_attributes={},
        ),
    })

    lf._redact_patterns = []
    assert lf._mask_otel_spans(params=params) is None
    lf._redact_patterns = _default_patterns()
    assert lf._mask_otel_spans(params=params) is None


class _RecordingExporter:
    """Minimal SpanExporter that keeps every exported batch."""

    def __init__(self):
        self.batches = []

    def export(self, spans):
        from opentelemetry.sdk.trace.export import SpanExportResult
        self.batches.append(list(spans))
        return SpanExportResult.SUCCESS

    def shutdown(self):
        return None

    def force_flush(self, timeout_millis: int = 30_000) -> bool:
        return True


def test_real_pipeline_redacts_spans_and_keeps_usage_rewrite():
    """End a span through a real LangfuseSpanProcessor that has the hook
    and the usage rewriter installed, the way init_langfuse wires them."""
    span_processor = pytest.importorskip(
        "langfuse._client.span_processor", reason="langfuse not installed",
    )
    from opentelemetry.sdk.trace import TracerProvider

    from nerve.observability.usage_rewrite import (
        GEN_AI_CACHE_READ_TOKENS,
        GEN_AI_INPUT_TOKENS,
        USAGE_METADATA_ATTR,
        install_usage_rewriter,
    )

    lf._redact_patterns = _default_patterns()
    delegate = _RecordingExporter()
    processor = span_processor.LangfuseSpanProcessor(
        public_key="pk-test",
        secret_key="sk-test",
        base_url="http://localhost:9",
        span_exporter=delegate,
    )
    provider = TracerProvider()
    provider.add_span_processor(processor)
    client = SimpleNamespace(_resources=SimpleNamespace(
        tracer_provider=provider, public_key="pk-test",
    ))

    try:
        lf._install_redaction(client)
        assert install_usage_rewriter(client) is True
        tracer = provider.get_tracer("langsmith")
        with tracer.start_as_current_span("claude.assistant.turn") as span:
            span.set_attribute(
                "gen_ai.prompt.0.content", f"token {_FAKE_ANTHROPIC_KEY} here",
            )
            span.set_attribute(
                USAGE_METADATA_ATTR,
                '{"input_tokens": 100, "output_tokens": 5, '
                '"input_token_details": {"cache_read": 90}}',
            )
            span.set_attribute(GEN_AI_INPUT_TOKENS, 100)
        processor.force_flush()

        exported = [s for batch in delegate.batches for s in batch]
        assert len(exported) == 1
        attributes = exported[0].attributes
        assert attributes["gen_ai.prompt.0.content"] == "token [REDACTED] here"
        assert attributes[GEN_AI_INPUT_TOKENS] == 10
        assert attributes[GEN_AI_CACHE_READ_TOKENS] == 90
        assert not any(
            isinstance(v, str) and _FAKE_ANTHROPIC_KEY in v
            for v in attributes.values()
        )
    finally:
        provider.shutdown()


@pytest.fixture
def real_export_pipeline():
    from langfuse._client.span_processor import LangfuseSpanProcessor
    from langfuse._task_manager.media_manager import MediaManager
    from opentelemetry.sdk.trace import TracerProvider

    uploads = Queue()
    media = MediaManager(
        api_client=MagicMock(), httpx_client=MagicMock(), media_upload_queue=uploads,
    )
    delegate = _RecordingExporter()
    processor = LangfuseSpanProcessor(
        public_key="pk-test", secret_key="sk-test", base_url="http://localhost:9",
        span_exporter=delegate, media_manager=media,
    )
    provider = TracerProvider()
    provider.add_span_processor(processor)
    client = SimpleNamespace(_resources=SimpleNamespace(
        tracer_provider=provider, public_key="pk-test",
    ))
    lf._install_redaction(client)
    try:
        yield provider, delegate, uploads
    finally:
        provider.shutdown()


def test_langsmith_byte_payloads_are_redacted_on_export(real_export_pipeline):
    from langsmith import Client, traceable, tracing_context
    from opentelemetry.exporter.otlp.proto.common.trace_encoder import encode_spans

    provider, delegate, _ = real_export_pipeline
    lf._redact_patterns = _default_patterns()
    client = Client(tracing_mode="otel", otel_tracer_provider=provider)

    @traceable(run_type="tool", client=client)
    def sample_tool(text):
        return text

    try:
        with tracing_context(enabled=True):
            sample_tool(_FAKE_ANTHROPIC_KEY)
        client.flush()
        provider.force_flush()
        exported = [span for batch in delegate.batches for span in batch]
        assert len(exported) == 1
        assert json.loads(exported[0].attributes["gen_ai.prompt"]) == {"text": "[REDACTED]"}
        assert json.loads(exported[0].attributes["gen_ai.completion"]) == {"output": "[REDACTED]"}
        assert _FAKE_ANTHROPIC_KEY.encode() not in encode_spans(exported).SerializeToString()
    finally:
        client.close()


@pytest.mark.asyncio
async def test_anthropic_json_text_is_redacted_on_export(real_export_pipeline):
    from opentelemetry.instrumentation.anthropic.span_utils import aset_input_attributes

    provider, delegate, _ = real_export_pipeline
    lf._redact_patterns = lf._compile_patterns(["private-π-token", "line1\nline2"])
    tracer = provider.get_tracer("opentelemetry.instrumentation.anthropic")
    with tracer.start_as_current_span("anthropic.chat") as span:
        await aset_input_attributes(span, {
            "messages": [{"role": "user", "content": "private-π-token line1\nline2"}],
        })
    provider.force_flush()
    exported = [span for batch in delegate.batches for span in batch]
    assert len(exported) == 1
    messages = json.loads(exported[0].attributes["gen_ai.input.messages"])
    assert messages[0]["parts"][0]["content"] == "[REDACTED] [REDACTED]"


def test_json_text_in_strings_is_matched_as_text_on_export(real_export_pipeline):
    """A pattern that spans JSON syntax redacts metadata strings and other
    attributes that hold JSON text. The metadata attributes stay JSON."""
    from langfuse._client.attributes import create_span_attributes
    from opentelemetry.exporter.otlp.proto.common.trace_encoder import encode_spans

    provider, delegate, _ = real_export_pipeline
    lf._redact_patterns = lf._compile_patterns([
        r'token":"[^"]*"', r'\n  "token": "[^"]*"', "private-π-token",
        r"leaf-secret-\d+",
    ])
    lf._enabled = True
    text = json.dumps({"token": "TOP-SECRET"}, separators=(",", ":"))
    # The indented pattern breaks this JSON text, and the escaped second
    # secret only shows in the decoded value: the value fails closed.
    indented = json.dumps({"token": "TOP-SECRET", "note": "private-π-token"}, indent=2)
    shared = {
        "s": text,
        "indented": indented,
        "leaf": {"key": "leaf-secret-42", "keep": "x"},
    }
    trace_metadata = {**shared, "cfg": {"token": "TOP-SECRET"}}
    observation_metadata = {**shared, "cfg": {"a": {"token": "TOP-SECRET"}}}
    tracer = provider.get_tracer("langsmith")
    with lf.attributes(session_id="session-1", metadata=trace_metadata):
        with tracer.start_as_current_span("claude.assistant.turn") as span:
            span.set_attributes(create_span_attributes(metadata=observation_metadata))
            span.set_attribute("input", text)
    provider.force_flush()

    exported = [span for batch in delegate.batches for span in batch]
    assert len(exported) == 1
    attributes = exported[0].attributes
    for prefix in ("langfuse.trace.metadata", "langfuse.observation.metadata"):
        assert json.loads(attributes[f"{prefix}.s"]) == '{"[REDACTED]}'
        assert json.loads(attributes[f"{prefix}.indented"]) == "[REDACTED]"
        assert json.loads(attributes[f"{prefix}.leaf"]) == {"key": "[REDACTED]", "keep": "x"}
    # Object values: the patterns match the attribute text.
    assert json.loads(attributes["langfuse.trace.metadata.cfg"]) == '{"[REDACTED]}'
    assert json.loads(attributes["langfuse.observation.metadata.cfg"]) == '{"a":{"[REDACTED]}}'
    assert attributes["input"] == '{"[REDACTED]}'
    serialized = encode_spans(exported).SerializeToString()
    assert b"TOP-SECRET" not in serialized
    assert b"private-" not in serialized
    assert b"leaf-secret" not in serialized


def test_sdk_metadata_is_redacted_on_export_and_stays_json(real_export_pipeline):
    """The real SDK writes the trace and observation metadata attributes."""
    from langfuse._client.attributes import create_span_attributes
    from opentelemetry.exporter.otlp.proto.common.trace_encoder import encode_spans

    provider, delegate, _ = real_export_pipeline
    lf._redact_patterns = _default_patterns()
    lf._enabled = True
    tracer = provider.get_tracer("langsmith")
    with lf.attributes(
        session_id="session-1",
        metadata={"parent_session_id": f"p-{_FAKE_ANTHROPIC_KEY}", "fork_from": None},
    ):
        with tracer.start_as_current_span("claude.assistant.turn") as span:
            span.set_attributes(create_span_attributes(metadata={
                "note": f"key {_FAKE_LANGFUSE_SECRET}",
                "nested": {"items": [_FAKE_ANTHROPIC_KEY, 3]},
                "count": 3,
            }))
    provider.force_flush()

    exported = [span for batch in delegate.batches for span in batch]
    assert len(exported) == 1
    metadata = {
        key: json.loads(value)
        for key, value in exported[0].attributes.items()
        if lf._is_metadata_attribute(key)
    }
    assert metadata == {
        "langfuse.trace.metadata.parent_session_id": "p-[REDACTED]",
        "langfuse.observation.metadata.note": "key [REDACTED]",
        "langfuse.observation.metadata.nested": {"items": ["[REDACTED]", 3]},
        "langfuse.observation.metadata.count": 3,
    }
    serialized = encode_spans(exported).SerializeToString()
    assert _FAKE_ANTHROPIC_KEY.encode() not in serialized
    assert _FAKE_LANGFUSE_SECRET.encode() not in serialized


@pytest.mark.asyncio
@pytest.mark.parametrize("patterns", [[], [r"(?s).+"]])
async def test_media_queue_obeys_redaction(real_export_pipeline, patterns):
    from opentelemetry.instrumentation.anthropic.span_utils import aset_input_attributes

    provider, delegate, uploads = real_export_pipeline
    lf._redact_patterns = lf._compile_patterns(patterns)
    content = "data:text/plain;base64," + base64.b64encode(b"private content").decode()
    tracer = provider.get_tracer("opentelemetry.instrumentation.anthropic")
    with tracer.start_as_current_span("anthropic.chat") as span:
        await aset_input_attributes(span, {
            "messages": [{"role": "user", "content": content}],
        })
    provider.force_flush()
    exported = [span for batch in delegate.batches for span in batch]
    assert len(exported) == 1
    if patterns:
        assert uploads.empty()
        assert "[REDACTED]" in exported[0].attributes["gen_ai.input.messages"]
        assert content not in exported[0].attributes["gen_ai.input.messages"]
    else:
        assert uploads.get_nowait()["content_bytes"] == b"private content"
        assert "@@@langfuseMedia:" in exported[0].attributes["gen_ai.input.messages"]


def test_masking_failure_drops_batch_before_media_extraction(real_export_pipeline, monkeypatch):
    provider, delegate, uploads = real_export_pipeline
    lf._redact_patterns = _default_patterns()
    monkeypatch.setattr(lf, "redact_attributes", MagicMock(side_effect=RuntimeError("test")))
    tracer = provider.get_tracer("langsmith")
    with tracer.start_as_current_span("media") as span:
        span.set_attribute("input", "data:text/plain;base64,cHJpdmF0ZQ==")
    provider.force_flush()
    assert delegate.batches == []
    assert uploads.empty()


# ---------------------------------------------------------------------------
# flush()
# ---------------------------------------------------------------------------


def test_flush_noop_when_disabled():
    # Should not raise even though no SDK is loaded.
    lf.flush()
    assert lf._last_flush_at is None


def test_flush_calls_client_flush_when_enabled(monkeypatch):
    fakes = _install_fake_langfuse(monkeypatch, auth_ok=True)
    cfg = _config_with(public_key="pk-lf", secret_key="sk-lf")
    assert lf.init_langfuse(cfg) is True

    lf.flush()
    fakes.client.flush.assert_called_once()
    assert lf._last_flush_at is not None
    # ISO timestamp shape
    assert "T" in lf._last_flush_at


def test_flush_swallows_errors(monkeypatch):
    fakes = _install_fake_langfuse(monkeypatch, auth_ok=True)
    cfg = _config_with(public_key="pk-lf", secret_key="sk-lf")
    assert lf.init_langfuse(cfg) is True

    fakes.client.flush.side_effect = RuntimeError("network gone")
    # Must not raise.
    lf.flush()


# ---------------------------------------------------------------------------
# langfuse.sessions — tracing only the sessions whose switch is on
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("value, mode", [
    ("all", "all"), ("opt_in", "opt_in"), (" OPT_IN ", "opt_in"), ("All", "all"),
])
def test_session_mode_values(value, mode):
    assert lf.resolve_session_mode(value) == mode


@pytest.mark.parametrize("value", ["opt-in", "everything", "", None, "true", 1])
def test_unknown_session_mode_is_opt_in(value, caplog):
    with caplog.at_level("WARNING", logger=lf.__name__):
        assert lf.resolve_session_mode(value) == lf.SESSIONS_OPT_IN
    assert "langfuse.sessions" in caplog.text


def _ended_span(session_id=None):
    """A span as the processor passes it to the filter when it ends."""
    attributes = {"session.id": session_id} if session_id else {}
    return SimpleNamespace(end_time=1, attributes=attributes)


def _starting_span(session_id=None):
    """A span as the processor passes it to the filter when it starts."""
    attributes = {"session.id": session_id} if session_id else {}
    return SimpleNamespace(end_time=None, attributes=attributes)


def _init_with_mode(monkeypatch, sessions):
    fakes = _install_fake_langfuse(monkeypatch, auth_ok=True)
    propagation = MagicMock()
    monkeypatch.setattr(lf, "_install_session_propagation", propagation)
    cfg = _config_with(public_key="pk-lf-x", secret_key="sk-lf-x", sessions=sessions)
    assert lf.init_langfuse(cfg) is True
    return fakes, propagation, fakes.constructor.call_args.kwargs["should_export_span"]


def test_default_mode_traces_every_session_as_before(monkeypatch):
    fakes, propagation, should_export = _init_with_mode(monkeypatch, "all")

    assert lf.get_status()["mode"] == "all"
    propagation.assert_not_called()
    assert should_export(_ended_span()) is True
    assert should_export(_ended_span("s-anything")) is True
    fakes.span_filter.return_value = False
    assert should_export(_ended_span("s-anything")) is False


def test_opt_in_sends_only_spans_of_traced_sessions(monkeypatch):
    _, propagation, should_export = _init_with_mode(monkeypatch, "opt_in")
    propagation.assert_called_once()
    lf.set_traced_sessions(["s-on"])

    assert should_export(_ended_span("s-on")) is True
    assert should_export(_ended_span("s-off")) is False
    assert should_export(_ended_span()) is False   # no session: dropped
    status = lf.get_status()
    assert (status["mode"], status["traced_sessions"]) == ("opt_in", 1)
    assert (status["spans_sent"], status["spans_dropped"]) == (1, 2)


def test_opt_in_start_time_answer_ignores_the_session(monkeypatch):
    """The processor asks at span start to mark the trace's root. That answer
    must not depend on the switch, and is not counted."""
    _, _, should_export = _init_with_mode(monkeypatch, "opt_in")

    assert should_export(_starting_span("s-off")) is True
    assert should_export(_starting_span()) is True
    status = lf.get_status()
    assert (status["spans_sent"], status["spans_dropped"]) == (0, 0)


def test_spans_the_default_filter_drops_are_not_counted(monkeypatch):
    fakes, _, should_export = _init_with_mode(monkeypatch, "opt_in")
    lf.set_traced_sessions(["s-on"])
    fakes.span_filter.return_value = False

    assert should_export(_ended_span("s-on")) is False
    assert (lf.get_status()["spans_sent"], lf.get_status()["spans_dropped"]) == (0, 0)


def test_an_unknown_mode_filters_like_opt_in(monkeypatch):
    _, propagation, should_export = _init_with_mode(monkeypatch, "everything")

    assert lf.get_status()["mode"] == "opt_in"
    propagation.assert_called_once()
    assert should_export(_ended_span("s-1")) is False
    lf.set_session_traced("s-1", True)
    assert should_export(_ended_span("s-1")) is True


def test_mode_is_reported_without_keys():
    assert lf.init_langfuse(_config_with(sessions="opt_in")) is False
    status = lf.get_status()
    assert (status["enabled"], status["mode"], status["traced_sessions"]) == (False, "opt_in", 0)


def test_init_disabled_when_the_session_filter_cannot_be_installed(monkeypatch):
    fakes = _install_fake_langfuse(monkeypatch, auth_ok=True)
    monkeypatch.setattr(
        lf, "_install_session_propagation", MagicMock(side_effect=AttributeError("layout")),
    )
    cfg = _config_with(public_key="pk-lf-x", secret_key="sk-lf-x", sessions="opt_in")

    assert lf.init_langfuse(cfg) is False
    assert lf.is_enabled() is False
    assert fakes.constructor.call_args.kwargs["should_export_span"](_ended_span()) is False
    fakes.client.shutdown.assert_called_once()
    fakes.configure.assert_not_called()


def test_switch_on_off_and_repeated():
    lf.set_session_traced("s1", True)
    lf.set_session_traced("s1", True)
    lf.set_session_traced("s2", True)
    assert lf._traced_sessions == {"s1", "s2"}
    lf.set_session_traced("s1", False)
    lf.set_session_traced("s1", False)
    assert lf._traced_sessions == {"s2"}


def test_session_traced_follows_mode_and_switch():
    assert lf.session_traced("s1") is False          # Langfuse off
    lf._enabled = True
    lf._session_mode = lf.SESSIONS_OPT_IN
    assert lf.session_traced("s1") is False
    lf.set_session_traced("s1", True)
    assert lf.session_traced("s1") is True
    assert lf.session_traced(None) is False
    lf._session_mode = lf.SESSIONS_ALL
    assert lf.session_traced("s2") is True


@pytest.mark.asyncio
async def test_load_traced_sessions_replaces_the_set():
    lf.set_traced_sessions(["stale"])
    db = SimpleNamespace(session_ids_with_metadata_flag=AsyncMock(return_value=["a", "b"]))

    await lf.load_traced_sessions(db)

    db.session_ids_with_metadata_flag.assert_awaited_once_with("langfuse_trace")
    assert lf._traced_sessions == {"a", "b"}


@pytest.mark.asyncio
async def test_load_failure_traces_nothing(caplog):
    lf.set_traced_sessions(["stale"])
    db = SimpleNamespace(session_ids_with_metadata_flag=AsyncMock(side_effect=RuntimeError("db")))

    with caplog.at_level("WARNING", logger=lf.__name__):
        await lf.load_traced_sessions(db)

    assert lf._traced_sessions == frozenset()
    assert "could not read" in caplog.text


@pytest.fixture
def opt_in_pipeline():
    """The export path that ``init_langfuse`` builds with
    ``langfuse.sessions: opt_in``: a real ``LangfuseSpanProcessor`` with the
    session filter, redaction, media handling and the session id processor."""
    from langfuse._client.span_filter import is_default_export_span
    from langfuse._client.span_processor import LangfuseSpanProcessor
    from langfuse._task_manager.media_manager import MediaManager
    from opentelemetry.sdk.trace import TracerProvider

    uploads = Queue()
    media = MediaManager(
        api_client=MagicMock(), httpx_client=MagicMock(), media_upload_queue=uploads,
    )
    delegate = _RecordingExporter()
    processor = LangfuseSpanProcessor(
        public_key="pk-test", secret_key="sk-test", base_url="http://localhost:9",
        span_exporter=delegate, media_manager=media,
        should_export_span=lambda span: (
            is_default_export_span(span) and lf._session_allows(span)
        ),
    )
    provider = TracerProvider()
    provider.add_span_processor(processor)
    client = SimpleNamespace(_resources=SimpleNamespace(
        tracer_provider=provider, public_key="pk-test",
    ))
    lf._install_redaction(client)
    lf._install_session_propagation(client)
    lf._session_mode = lf.SESSIONS_OPT_IN
    lf._enabled = True   # lf.attributes() propagates only when enabled
    try:
        yield provider, delegate, uploads
    finally:
        provider.shutdown()


def _exported(provider, delegate):
    provider.force_flush()
    return [span for batch in delegate.batches for span in batch]


def test_real_pipeline_exports_only_traced_sessions(opt_in_pipeline):
    provider, delegate, _ = opt_in_pipeline
    lf.set_traced_sessions(["s-on"])
    tracer = provider.get_tracer("langsmith")

    for session_id in ("s-on", "s-off"):
        with lf.attributes(session_id=session_id):
            with tracer.start_as_current_span(f"turn {session_id}"):
                pass
    with tracer.start_as_current_span("no session"):
        pass

    exported = _exported(provider, delegate)
    assert [span.name for span in exported] == ["turn s-on"]
    assert exported[0].attributes["session.id"] == "s-on"
    assert (lf.get_status()["spans_sent"], lf.get_status()["spans_dropped"]) == (1, 2)


def test_real_pipeline_filter_decides_each_span_as_it_ends(opt_in_pipeline):
    """The filter sends a span when the switch is on as it ends, and drops it
    otherwise: switching off drops at once. (A turn that starts with the
    switch off builds no spans in the first place: read_untraced.)"""
    provider, delegate, _ = opt_in_pipeline
    tracer = provider.get_tracer("langsmith")

    with lf.attributes(session_id="s1"):
        with tracer.start_as_current_span("root"):
            with tracer.start_as_current_span("before on"):
                pass
            lf.set_session_traced("s1", True)
            with tracer.start_as_current_span("while on"):
                pass
            with tracer.start_as_current_span("off during it"):
                lf.set_session_traced("s1", False)
            lf.set_session_traced("s1", True)
            with tracer.start_as_current_span("on again"):
                pass

    exported = _exported(provider, delegate)
    assert [span.name for span in exported] == ["while on", "on again", "root"]
    # The trace's root stays its root although the switch was off when it started.
    app_roots = [s.name for s in exported if s.attributes.get("langfuse.internal.is_app_root")]
    assert app_roots == ["root"]


def test_real_pipeline_dropped_spans_skip_redaction_and_media(opt_in_pipeline, monkeypatch):
    provider, delegate, uploads = opt_in_pipeline
    lf._redact_patterns = _default_patterns()
    seen = []
    real_redact = lf.redact_attributes

    def recording_redact(attributes, patterns):
        seen.append(dict(attributes))
        return real_redact(attributes, patterns)

    monkeypatch.setattr(lf, "redact_attributes", recording_redact)
    tracer = provider.get_tracer("langsmith")
    content = "data:text/plain;base64," + base64.b64encode(b"private content").decode()

    with lf.attributes(session_id="s-off"):
        with tracer.start_as_current_span("untraced") as span:
            span.set_attribute("input", f"{content} {_FAKE_ANTHROPIC_KEY}")

    assert _exported(provider, delegate) == []
    assert seen == []
    assert uploads.empty()

    lf.set_session_traced("s-on", True)
    with lf.attributes(session_id="s-on"):
        with tracer.start_as_current_span("traced") as span:
            span.set_attribute("input", f"key {_FAKE_ANTHROPIC_KEY}")
    exported = _exported(provider, delegate)
    assert [s.name for s in exported] == ["traced"]
    assert exported[0].attributes["input"] == "key [REDACTED]"
    assert len(seen) == 1


def _langsmith_client(provider):
    from langsmith import Client
    return Client(tracing_mode="otel", otel_tracer_provider=provider)


def test_langsmith_child_spans_get_the_session_id(opt_in_pipeline):
    """LangSmith starts child spans on its background thread, outside the
    propagated context: without the session id processor only the root of
    the turn would carry the session id, and the filter would drop the rest."""
    from langsmith.run_helpers import trace, tracing_context

    provider, delegate, _ = opt_in_pipeline
    lf.set_session_traced("s1", True)
    client = _langsmith_client(provider)
    try:
        with tracing_context(enabled=True, client=client):
            with lf.attributes(session_id="s1"):
                with trace(name="claude.conversation", run_type="chain", client=client) as root:
                    llm = root.create_child(name="claude.assistant.turn", run_type="llm")
                    llm.post()
                    tool = root.create_child(name="Bash", run_type="tool")
                    tool.post()
                    tool.end(outputs={"output": "ok"})
                    tool.patch()
                    llm.end(outputs={"content": "done"})
                    llm.patch()
                    agent = root.create_child(name="Agent", run_type="chain")
                    agent.post()
                    sub_llm = agent.create_child(name="claude.assistant.turn", run_type="llm")
                    sub_llm.post()
                    sub_llm.end(outputs={})
                    sub_llm.patch()
                    agent.end(outputs={})
                    agent.patch()
                    root.end(outputs={"final": "done"})
        client.flush()
        exported = _exported(provider, delegate)
        assert sorted(span.name for span in exported) == [
            "Agent", "Bash", "claude.assistant.turn", "claude.assistant.turn",
            "claude.conversation",
        ]
        assert {span.attributes.get("session.id") for span in exported} == {"s1"}
    finally:
        client.close()


def test_langsmith_spans_that_end_while_on_are_sent_with_their_root(opt_in_pipeline):
    """Spans built in a traced turn that was switched off and on again: those
    that end while it is on are sent, and the root stays the trace's root."""
    from langsmith.run_helpers import trace, tracing_context

    provider, delegate, _ = opt_in_pipeline
    client = _langsmith_client(provider)
    try:
        with tracing_context(enabled=True, client=client):
            with lf.attributes(session_id="s1"):
                with trace(name="claude.conversation", run_type="chain", client=client) as root:
                    first = root.create_child(name="Read", run_type="tool")
                    first.post()
                    first.end(outputs={})
                    first.patch()
                    client.flush()          # the first tool span ends while off
                    lf.set_session_traced("s1", True)
                    second = root.create_child(name="Bash", run_type="tool")
                    second.post()
                    second.end(outputs={})
                    second.patch()
                    root.end(outputs={"final": "done"})
        client.flush()
        exported = _exported(provider, delegate)
        assert sorted(span.name for span in exported) == ["Bash", "claude.conversation"]
        app_roots = [s.name for s in exported if s.attributes.get("langfuse.internal.is_app_root")]
        assert app_roots == ["claude.conversation"]
    finally:
        client.close()


def test_langsmith_untraced_session_sends_nothing(opt_in_pipeline):
    from langsmith.run_helpers import trace, tracing_context

    provider, delegate, _ = opt_in_pipeline
    client = _langsmith_client(provider)
    try:
        with tracing_context(enabled=True, client=client):
            with lf.attributes(session_id="s-off"):
                with trace(name="claude.conversation", run_type="chain", client=client) as root:
                    tool = root.create_child(name="Bash", run_type="tool")
                    tool.post()
                    tool.end(outputs={"output": _FAKE_ANTHROPIC_KEY})
                    tool.patch()
                    root.end(outputs={"final": "done"})
        client.flush()
        assert _exported(provider, delegate) == []
        assert lf.get_status()["spans_dropped"] == 2
    finally:
        client.close()


def _ended(span):
    """The context with which LangSmith starts a child of a run that ended
    already: it holds only the parent's span context, with no attributes."""
    from opentelemetry import trace as otel_trace
    from opentelemetry.trace import NonRecordingSpan

    return otel_trace.set_span_in_context(NonRecordingSpan(span.get_span_context()))


def test_child_of_an_ended_parent_gets_the_parents_session_id(opt_in_pipeline):
    from opentelemetry import trace as otel_trace
    from opentelemetry.trace import NonRecordingSpan, SpanContext, TraceFlags

    provider, delegate, _ = opt_in_pipeline
    lf.set_session_traced("s1", True)
    tracer = provider.get_tracer("langsmith")

    with lf.attributes(session_id="s1"):
        with tracer.start_as_current_span("root") as root:
            pass
    with tracer.start_as_current_span("child", context=_ended(root)) as child:
        pass
    with tracer.start_as_current_span("grandchild", context=_ended(child)):
        pass
    unknown = otel_trace.set_span_in_context(NonRecordingSpan(SpanContext(
        trace_id=0x1234, span_id=0x5678, is_remote=False,
        trace_flags=TraceFlags(TraceFlags.SAMPLED),
    )))
    with tracer.start_as_current_span("unknown parent", context=unknown):
        pass

    exported = _exported(provider, delegate)
    assert [span.name for span in exported] == ["root", "child", "grandchild"]
    assert {span.attributes.get("session.id") for span in exported} == {"s1"}
    assert lf.get_status()["spans_dropped"] == 1


def test_two_sessions_in_one_trace_keep_their_own_session_ids(opt_in_pipeline):
    """Turns of two sessions under one enclosing remote parent share its
    trace. A span of the untraced session must not get the traced
    session's id, and a span of neither session gets none."""
    from opentelemetry import context as otel_context
    from opentelemetry import trace as otel_trace
    from opentelemetry.trace import NonRecordingSpan, SpanContext, TraceFlags

    provider, delegate, _ = opt_in_pipeline
    lf.set_session_traced("s-on", True)
    tracer = provider.get_tracer("langsmith")
    enclosing = otel_trace.set_span_in_context(NonRecordingSpan(SpanContext(
        trace_id=0xABC, span_id=0xDEF, is_remote=True,
        trace_flags=TraceFlags(TraceFlags.SAMPLED),
    )))

    token = otel_context.attach(enclosing)
    try:
        with lf.attributes(session_id="s-off"):
            with tracer.start_as_current_span("private root") as private_root:
                pass
        with lf.attributes(session_id="s-on"):
            with tracer.start_as_current_span("traced root") as traced_root:
                pass
        with tracer.start_as_current_span("private child", context=_ended(private_root)):
            pass
        with tracer.start_as_current_span("no session"):
            pass
    finally:
        otel_context.detach(token)

    assert private_root.get_span_context().trace_id == traced_root.get_span_context().trace_id
    assert [span.name for span in _exported(provider, delegate)] == ["traced root"]


def test_child_of_an_ended_parent_gets_the_id_the_parent_ended_with(opt_in_pipeline):
    """``propagate_attributes`` also writes the session id on the span that is
    current when it starts, so a live span can change its session id."""
    provider, delegate, _ = opt_in_pipeline
    lf.set_session_traced("s-on", True)
    tracer = provider.get_tracer("langsmith")

    with lf.attributes(session_id="s-on"):
        with tracer.start_as_current_span("parent") as parent:
            with lf.attributes(session_id="s-off"):
                pass
    assert parent.attributes["session.id"] == "s-off"
    with tracer.start_as_current_span("child", context=_ended(parent)):
        pass

    assert _exported(provider, delegate) == []


def test_a_child_keeps_its_own_session_id(opt_in_pipeline):
    from opentelemetry import trace as otel_trace

    provider, delegate, _ = opt_in_pipeline
    lf.set_session_traced("s-on", True)
    tracer = provider.get_tracer("langsmith")

    with lf.attributes(session_id="s-on"):
        with tracer.start_as_current_span("parent") as parent:
            pass
    for context in (otel_trace.set_span_in_context(parent), _ended(parent)):
        for session_id in ("s-off", 17, 0, ""):
            with tracer.start_as_current_span(
                "child", context=context, attributes={"session.id": session_id},
            ):
                pass

    assert [span.name for span in _exported(provider, delegate)] == ["parent"]


def test_a_remote_parent_passes_on_no_session_id(opt_in_pipeline):
    """A span context from a header has the ids of a span of this process,
    but the processor did not see the span end with the session id it has."""
    from opentelemetry import trace as otel_trace
    from opentelemetry.trace import NonRecordingSpan, SpanContext

    provider, delegate, _ = opt_in_pipeline
    lf.set_session_traced("s-on", True)
    tracer = provider.get_tracer("langsmith")

    with lf.attributes(session_id="s-on"):
        with tracer.start_as_current_span("parent") as parent:
            pass
    local = parent.get_span_context()
    remote = otel_trace.set_span_in_context(NonRecordingSpan(SpanContext(
        trace_id=local.trace_id, span_id=local.span_id, is_remote=True,
        trace_flags=local.trace_flags,
    )))
    with tracer.start_as_current_span("child", context=remote):
        pass

    assert [span.name for span in _exported(provider, delegate)] == ["parent"]


def test_span_key_is_none_for_an_invalid_span_context():
    from opentelemetry.trace import NonRecordingSpan, SpanContext

    def key(**ids):
        return lf._span_key(NonRecordingSpan(SpanContext(is_remote=False, **ids)))

    assert key(trace_id=1, span_id=2) == (1, 2)
    assert key(trace_id=1, span_id=0) is None
    assert key(trace_id=1, span_id=2**64) is None


def test_a_parent_that_stays_live_is_found_after_it_ends(monkeypatch):
    """A long turn: many other spans end while its root is live."""
    from opentelemetry.sdk.trace import TracerProvider

    monkeypatch.setattr(lf, "_SPAN_SESSIONS_MAX", 2)
    provider = TracerProvider()
    lf._install_session_propagation(SimpleNamespace(
        _resources=SimpleNamespace(tracer_provider=provider),
    ))
    tracer = provider.get_tracer("langsmith")

    root = tracer.start_span("root", attributes={"session.id": "s1"})
    for index in range(3):
        tracer.start_span(f"other {index}", attributes={"session.id": "s2"}).end()
    root.end()
    with tracer.start_as_current_span("late child", context=_ended(root)) as child:
        pass

    assert child.attributes["session.id"] == "s1"
    provider.shutdown()


def test_span_sessions_keep_the_newest_records_up_to_their_bound():
    span_sessions = lf._SpanSessions(max_spans=2)
    span_sessions.record((1, 1), "s1")
    span_sessions.record((1, 2), "s1")
    assert span_sessions.get((1, 1)) == "s1"   # a lookup makes it the newest
    span_sessions.record((2, 3), "s2")

    assert len(span_sessions) == 2
    assert span_sessions.get((1, 2)) is None
    assert (span_sessions.get((1, 1)), span_sessions.get((2, 3))) == ("s1", "s2")


def test_session_id_copy_and_record_never_raise():
    from opentelemetry import trace as otel_trace

    broken = MagicMock()
    broken.attributes = {"session.id": "s1"}
    broken.get_span_context.side_effect = RuntimeError("no context")
    span_sessions = lf._SpanSessions(max_spans=2)
    lf._record_session_id(broken, span_sessions)
    assert len(span_sessions) == 0

    parent = MagicMock(spec=otel_trace.Span)
    parent.get_span_context.side_effect = RuntimeError("no context")
    child = MagicMock()
    child.attributes = {}
    lf._copy_parent_session_id(child, otel_trace.set_span_in_context(parent), span_sessions)
    parent.get_span_context.assert_called_once()
    child.set_attribute.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("tool_ended", [False, True])
@pytest.mark.parametrize("switched_off", [False, True])
async def test_a_turn_started_by_a_tool_of_another_session_has_its_own_id(
    opt_in_pipeline, tool_ended, switched_off,
):
    """A tool of one session starts a turn of another session in a new task
    (a plan revision does). The task inherits the tool's LangSmith run as
    the parent, while the run is live or after it ended."""
    from claude_agent_sdk import ClaudeAgentOptions
    from langsmith.integrations.claude_agent_sdk._client import instrument_claude_client
    from langsmith.run_helpers import get_current_run_tree, trace, tracing_context

    provider, delegate, _ = opt_in_pipeline
    StandIn = _standin_class()
    lf._unpatched_receive_messages = StandIn.receive_messages
    instrument_claude_client(StandIn)
    client = _langsmith_client(provider)
    lf.set_traced_sessions(["s-tool", "s-turn"])
    start = asyncio.Event()

    async def turn():
        await start.wait()
        # The context keeps a weak reference to the run: tool_run keeps it.
        assert get_current_run_tree() is tool_run
        with lf.attributes(session_id="s-turn"):
            sdk = StandIn(ClaudeAgentOptions())
            await sdk.query("hello")
            async for message in sdk.receive_response():
                if switched_off and type(message).__name__ == "AssistantMessage":
                    lf.set_session_traced("s-turn", False)

    try:
        with tracing_context(enabled=True, client=client), lf.attributes(session_id="s-tool"):
            with trace(name="tool", run_type="tool", client=client) as tool_run:
                client.flush()
                task = asyncio.create_task(turn())
                if not tool_ended:
                    start.set()
                    await task
                    client.flush()
            client.flush()
            start.set()
            await task
        client.flush()
        exported = {
            (span.name, span.attributes.get("session.id"))
            for span in _exported(provider, delegate)
        }
        expected = {("tool", "s-tool")}
        if not switched_off:
            expected |= {("claude.conversation", "s-turn"), ("claude.assistant.turn", "s-turn")}
        assert exported == expected
    finally:
        client.close()


@pytest.mark.asyncio
async def test_a_claude_client_connects_without_the_callers_langsmith_parent():
    """The SDK starts the task that runs the client's hooks in ``connect``.
    For an untraced turn, the hooks take the parent of a tool run from it."""
    from claude_agent_sdk import ClaudeAgentOptions
    from langsmith.run_helpers import (
        get_current_run_tree, get_tracing_context, trace, tracing_context,
    )
    from nerve.agent.backends.base import SessionSpec
    from nerve.agent.backends.claude import ClaudeClient

    seen = []

    class FakeSdk:
        async def connect(self):
            seen.append((get_current_run_tree(), get_tracing_context()["client"]))

    spec = SessionSpec(
        session_id="s", source="web", model="claude-test", effort="high",
        system_prompt="x", cwd="/tmp",
    )
    claude_client = ClaudeClient(spec, ClaudeAgentOptions(model="claude-test"))
    claude_client._sdk = FakeSdk()
    langsmith_client = MagicMock()
    lf._enabled = True
    with tracing_context(enabled=True, client=langsmith_client):
        with trace(name="tool", run_type="tool", client=langsmith_client):
            await claude_client.connect()

    assert seen == [(None, langsmith_client)]


# --------------------------------------------------------------------------- #
#  A turn that starts untraced builds no spans                                #
# --------------------------------------------------------------------------- #


def _fake_sdk_module(monkeypatch, instrumented: bool = False):
    """A claude_agent_sdk whose ClaudeSDKClient LangSmith has not patched yet."""
    async def receive_messages(self):
        yield None

    cls = type("ClaudeSDKClient", (), {"receive_messages": receive_messages})
    if instrumented:
        cls._langsmith_instrumented = True
    monkeypatch.setitem(sys.modules, "claude_agent_sdk", SimpleNamespace(ClaudeSDKClient=cls))
    return cls, receive_messages


def test_opt_in_keeps_the_reader_before_langsmith_patches_the_class(monkeypatch):
    fakes = _install_fake_langfuse(monkeypatch, auth_ok=True)
    monkeypatch.setattr(lf, "_install_session_propagation", MagicMock())
    cls, original = _fake_sdk_module(monkeypatch)
    kept_at_configure = []
    fakes.configure.side_effect = lambda: kept_at_configure.append(lf._unpatched_receive_messages)

    cfg = _config_with(public_key="pk-lf-x", secret_key="sk-lf-x", sessions="opt_in")
    assert lf.init_langfuse(cfg) is True
    assert kept_at_configure == [original]


def test_all_mode_keeps_no_reader(monkeypatch):
    _install_fake_langfuse(monkeypatch, auth_ok=True)
    _fake_sdk_module(monkeypatch)
    assert lf.init_langfuse(_config_with(public_key="pk-lf-x", secret_key="sk-lf-x")) is True
    assert lf._unpatched_receive_messages is None


def test_a_class_patched_already_keeps_no_reader(monkeypatch, caplog):
    _install_fake_langfuse(monkeypatch, auth_ok=True)
    monkeypatch.setattr(lf, "_install_session_propagation", MagicMock())
    _fake_sdk_module(monkeypatch, instrumented=True)
    cfg = _config_with(public_key="pk-lf-x", secret_key="sk-lf-x", sessions="opt_in")
    with caplog.at_level("WARNING", logger=lf.__name__):
        assert lf.init_langfuse(cfg) is True
    assert lf._unpatched_receive_messages is None
    assert "patched before" in caplog.text


def test_read_untraced_binds_the_kept_reader_and_end_puts_the_class_back():
    async def unpatched(self):
        yield "unpatched"

    class Client:
        async def receive_messages(self):
            yield "patched"

    lf._enabled = True
    lf._session_mode = lf.SESSIONS_OPT_IN
    lf._unpatched_receive_messages = unpatched
    client = Client()

    assert lf.read_untraced(client, "s-off") is True
    assert client.receive_messages.__func__ is unpatched
    lf.end_untraced(client)
    lf.end_untraced(client)                    # twice is harmless
    assert client.receive_messages.__func__ is Client.receive_messages

    lf.set_session_traced("s-on", True)
    assert lf.read_untraced(client, "s-on") is False
    assert "receive_messages" not in vars(client)


def test_no_session_reads_untraced():
    """A turn with no session id would only build spans the filter drops."""
    async def unpatched(self):
        yield None

    lf._enabled = True
    lf._session_mode = lf.SESSIONS_OPT_IN
    lf._unpatched_receive_messages = unpatched
    client = SimpleNamespace()
    assert lf.read_untraced(client, None) is True
    lf.end_untraced(client)


def _standin_class():
    """A fresh stand-in for ClaudeSDKClient: LangSmith patches it in place."""
    from claude_agent_sdk.types import AssistantMessage, ResultMessage, TextBlock

    class StandIn:
        def __init__(self, options=None):
            self.options = options

        async def query(self, prompt):
            return None

        async def receive_messages(self):
            yield AssistantMessage(content=[TextBlock(text="hi")], model="claude-test")
            yield ResultMessage(subtype="success", duration_ms=1, duration_api_ms=1,
                                is_error=False, num_turns=1, session_id="native-1",
                                total_cost_usd=0.0, usage={})

        def receive_response(self):
            async def gen():
                async for m in self.receive_messages():
                    yield m
                    if isinstance(m, ResultMessage):
                        return
            return gen()

    return StandIn


@pytest.mark.asyncio
async def test_langsmith_builds_nothing_for_an_untraced_turn(opt_in_pipeline):
    """Through LangSmith's real instrumentation: an untraced turn creates no
    span at all (none is built and dropped); a traced one is exported."""
    from claude_agent_sdk import ClaudeAgentOptions
    from langsmith.integrations.claude_agent_sdk._client import instrument_claude_client
    from langsmith.run_helpers import tracing_context

    provider, delegate, _ = opt_in_pipeline
    StandIn = _standin_class()
    lf._unpatched_receive_messages = StandIn.receive_messages
    instrument_claude_client(StandIn)
    client = _langsmith_client(provider)

    async def turn(session_id):
        sdk = StandIn(ClaudeAgentOptions())
        with tracing_context(enabled=True, client=client), lf.attributes(session_id=session_id):
            await sdk.query("hello")
            untraced = lf.read_untraced(sdk, session_id)
            try:
                async for _ in sdk.receive_response():
                    pass
            finally:
                if untraced:
                    lf.end_untraced(sdk)
        client.flush()

    try:
        await turn("s-off")
        assert _exported(provider, delegate) == []
        assert (lf.get_status()["spans_sent"], lf.get_status()["spans_dropped"]) == (0, 0)

        lf.set_session_traced("s-on", True)
        await turn("s-on")
        names = sorted(s.name for s in _exported(provider, delegate))
        assert names == ["claude.assistant.turn", "claude.conversation"]
    finally:
        client.close()

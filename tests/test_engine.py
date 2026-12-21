"""Tests for nerve.agent.engine and nerve.agent.backends.claude — pure
helpers (no SDK subprocess)."""

import asyncio
import contextlib
import json
import logging
import math
import os
import re
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
from claude_agent_sdk import AssistantMessage, ResultMessage, TextBlock, UserMessage

from nerve.agent.backends import events as ev
from nerve.agent.backends.base import SessionSpec, TransportDiedError
from nerve.agent.backends.claude import ClaudeBackend, ClaudeClient, translate_message
from nerve.agent.engine import AgentEngine, _TurnState, _model_family
from nerve.config import DEFAULT_EFFORT, AgentConfig, NerveConfig
from tests.rate_limited_upstream import RateLimitedUpstream


@pytest.mark.parametrize(
    "value, model, expected",
    [
        # Fable 5 (Mythos-class) supports the full effort ladder
        ("max",    "claude-fable-5",            "max"),
        ("xhigh",  "claude-fable-5",            "xhigh"),
        ("low",    "claude-fable-5",            "low"),
        # Fable 5.2 keeps the full ladder (default effort high; verified 2026-11-09)
        ("max",    "claude-fable-5-2",          "max"),
        ("xhigh",  "claude-fable-5-2",          "xhigh"),
        # Opus 5 supports the full ladder (verified via Models API 2026-07-28)
        ("max",    "claude-opus-5",             "max"),
        ("xhigh",  "claude-opus-5",             "xhigh"),
        ("xhigh",  "claude-opus-5-20260720",    "xhigh"),
        ("max",    "us.anthropic.claude-opus-5", "max"),
        # Opus 5.5 supports the full ladder
        ("max",    "claude-opus-5-5",           "max"),
        ("low",    "claude-opus-5-5",           "low"),
        # Sonnet 5 supports the full ladder (unlike Sonnet 4.6's high cap)
        ("max",    "claude-sonnet-5",           "max"),
        ("xhigh",  "claude-sonnet-5",           "xhigh"),
        # Sonnet 5.5 supports the full ladder (verified via Models API 2026-09-28)
        ("max",    "claude-sonnet-5-5",         "max"),
        ("xhigh",  "claude-sonnet-5-5",         "xhigh"),
        ("low",    "claude-sonnet-5-5",         "low"),
        # Haiku 5.5 supports the full ladder
        ("max",    "claude-haiku-5-5",          "max"),
        ("xhigh",  "claude-haiku-5-5",          "xhigh"),
        ("low",    "claude-haiku-5-5",          "low"),
        # Opus 4.8 supports every level (same ladder as 4.7)
        ("max",    "claude-opus-4-8",           "max"),
        ("xhigh",  "claude-opus-4-8",           "xhigh"),
        ("high",   "claude-opus-4-8",           "high"),
        # Bedrock dateless ID resolves via substring match
        ("max",    "us.anthropic.claude-opus-4-8", "max"),
        # Opus 4.7 still resolves correctly for legacy configs
        ("max",    "claude-opus-4-7",           "max"),
        ("xhigh",  "claude-opus-4-7",           "xhigh"),
        ("high",   "claude-opus-4-7",           "high"),
        # Dated alias resolves via substring match
        ("max",    "claude-opus-4-7-20260416",  "max"),
        # Opus 4.6: max OK, xhigh caps to high (not registered)
        ("max",    "claude-opus-4-6",           "max"),
        ("xhigh",  "claude-opus-4-6",           "high"),
        # Sonnet 4.6 tops out at high
        ("max",    "claude-sonnet-4-6",         "high"),
        ("xhigh",  "claude-sonnet-4-6",         "high"),
        ("high",   "claude-sonnet-4-6",         "high"),
        ("medium", "claude-sonnet-4-6",         "medium"),
        ("low",    "claude-sonnet-4-6",         "low"),
        # Unknown models (including Haiku which uses budget_tokens, not levels)
        # pass through unchanged — capping is a no-op for non-level-based thinking
        ("max",    "claude-haiku-4-5-20251001", "max"),
        ("max",    "some-future-model",         "max"),
        ("max",    None,                        "max"),
        ("max",    "",                          "max"),
        # Invalid effort string → None (same as the pre-existing behaviour)
        ("invalid", "claude-opus-4-7",          None),
        ("",        "claude-sonnet-4-6",        None),
    ],
)
def test_effective_effort(value, model, expected):
    assert ClaudeBackend._effective_effort(value, model) == expected


def test_effective_effort_model_default_none():
    # Signature symmetry with _parse_thinking_config
    assert ClaudeBackend._effective_effort("max") == "max"


@pytest.mark.parametrize(
    "model, expected",
    [
        # Opus 5.5 and Sonnet 5.5 reject thinking.type="disabled"; send adaptive.
        ("claude-opus-5-5",              {"type": "adaptive"}),
        ("us.anthropic.claude-opus-5-5", {"type": "adaptive"}),
        ("claude-sonnet-5-5",            {"type": "adaptive"}),
        ("claude-opus-5",                {"type": "disabled"}),
        ("claude-sonnet-5",              {"type": "disabled"}),
        ("claude-opus-4-8",              {"type": "disabled"}),
        (None,                           {"type": "disabled"}),
    ],
)
def test_parse_thinking_config_disabled(model, expected):
    assert ClaudeBackend._parse_thinking_config("disabled", model) == expected


@pytest.mark.parametrize(
    "effort, expected",
    [
        # Haiku 5.5 accepts thinking.type="disabled" at high effort or below.
        ("low",    {"type": "disabled"}),
        ("medium", {"type": "disabled"}),
        ("high",   {"type": "disabled"}),
        ("xhigh",  {"type": "adaptive"}),
        ("max",    {"type": "adaptive"}),
        (None,     {"type": "adaptive"}),
    ],
)
@pytest.mark.parametrize("model", ["claude-haiku-5-5", "us.anthropic.claude-haiku-5-5"])
def test_parse_thinking_config_disabled_haiku_5_5(model, effort, expected):
    assert ClaudeBackend._parse_thinking_config("disabled", model, effort) == expected


@pytest.mark.parametrize(
    "source, expected",
    [
        # Interactive sources keep the full interactive effort.
        ("web",      "max"),
        ("telegram", "max"),
        ("wakeup",   "max"),
        ("api",      "max"),
        # Cron and hook turns drop to cron_effort.
        ("cron",     "medium"),
        ("hook",     "medium"),
    ],
)
def test_base_effort_for_source(source, expected):
    assert AgentEngine._base_effort_for_source(source, "max", "medium") == expected


def test_base_effort_for_source_then_capped():
    # A cron turn at the default cron_effort stays "medium" after the model-cap
    # pass on Sonnet 4.6 (which tops out at "high", so medium is unaffected).
    base = AgentEngine._base_effort_for_source("cron", "max", "medium")
    assert ClaudeBackend._effective_effort(base, "claude-sonnet-4-6") == "medium"
    # Sonnet 5 is not in the cap table, so cron_effort passes through unchanged.
    assert ClaudeBackend._effective_effort(base, "claude-sonnet-5") == "medium"
    # An interactive turn keeps "max", which caps to "high" on Sonnet 4.6.
    base = AgentEngine._base_effort_for_source("web", "max", "medium")
    assert ClaudeBackend._effective_effort(base, "claude-sonnet-4-6") == "high"
    # A cron turn whose cron_effort is left at "max" still caps to the model max.
    base = AgentEngine._base_effort_for_source("cron", "max", "max")
    assert ClaudeBackend._effective_effort(base, "claude-sonnet-4-6") == "high"


def test_agent_config_cron_effort_default_and_override():
    # Default is medium when unset.
    assert AgentConfig.from_dict({}).cron_effort == "medium"
    # Explicit value is respected, and interactive effort stays independent.
    cfg = AgentConfig.from_dict({"cron_effort": "low"})
    assert cfg.cron_effort == "low"
    assert cfg.effort == DEFAULT_EFFORT


def test_claude_system_prompt_excludes_codex_runbook_policy(tmp_path):
    """Codex-only runbook semantics must never alter Claude's prompt."""
    cfg = NerveConfig.from_dict({"workspace": str(tmp_path)})
    backend = ClaudeBackend(SimpleNamespace(
        config=lambda: cfg,
        claude_plugins=lambda: [],
        managed_mcp=False,
    ))
    marker = "exact claude system prompt"
    spec = SessionSpec(
        session_id="claude-prompt-isolation",
        source="web",
        model=cfg.agent.model,
        effort="high",
        system_prompt=marker,
        cwd=str(tmp_path),
    )

    with patch.object(backend, "_build_mcp_servers", return_value={}), \
         patch.object(backend, "_build_hooks", return_value={}):
        options = backend._build_options(spec)

    # The prompt travels by file (never argv), so the exactness check is on
    # what landed on disk.
    rendered = Path(options.system_prompt["path"]).read_text(encoding="utf-8")
    assert rendered == marker
    assert "Nerve runbooks" not in rendered
    assert "Codex-native skills" not in rendered


def test_max_turns_default_and_zero_means_no_cap(tmp_path):
    """The default cap is a loop guard, not a budget, and 0 (or any non-positive
    value) lifts it: the CLI options then carry None, which the SDK turns into
    *no* --max-turns flag."""
    assert AgentConfig.from_dict({}).max_turns == 1000

    cfg = NerveConfig.from_dict({"workspace": str(tmp_path)})
    backend = ClaudeBackend(SimpleNamespace(
        config=lambda: cfg,
        claude_plugins=lambda: [],
        managed_mcp=False,
    ))
    base = dict(
        session_id="max-turns-cap",
        source="web",
        model=cfg.agent.model,
        effort="high",
        system_prompt="cap check",
        cwd=str(tmp_path),
    )
    with patch.object(backend, "_build_mcp_servers", return_value={}), \
         patch.object(backend, "_build_hooks", return_value={}):
        capped = backend._build_options(SessionSpec(**base, max_turns=1000))
        uncapped = [
            backend._build_options(SessionSpec(**base, max_turns=n)).max_turns
            for n in (0, -1)
        ]
    assert capped.max_turns == 1000
    assert uncapped == [None, None]


# ---------------------------------------------------------------------------
# ClaudeClient.receive_turn — per-message idle timeout (hung-CLI detection)
# ---------------------------------------------------------------------------


class _StubClient:
    """Minimal SDK-shaped client whose receive_response yields a fixed list.

    If ``hang`` is True, the generator sleeps after yielding all real
    messages instead of exiting cleanly — simulating a CLI that streams
    initial output then goes silent forever.

    Tracks whether ``aclose`` was called on the returned generator so the
    timeout path can assert cleanup.
    """

    def __init__(self, messages, hang=False, hang_seconds=10.0):
        self._messages = messages
        self._hang = hang
        self._hang_seconds = hang_seconds
        self.aclose_calls = 0

    def receive_response(self):
        outer = self

        async def _gen():
            try:
                for msg in outer._messages:
                    yield msg
                if outer._hang:
                    await asyncio.sleep(outer._hang_seconds)
            finally:
                outer.aclose_calls += 1

        return _gen()


def _turn_client(sdk: _StubClient, session_id: str, idle_timeout: float) -> ClaudeClient:
    """A ClaudeClient wired to a stub SDK (no subprocess)."""
    client = ClaudeClient.__new__(ClaudeClient)
    client._sdk = sdk
    client._spec = SessionSpec(
        session_id=session_id, source="web", model="m", effort="high",
        system_prompt="", cwd="/tmp", idle_timeout=idle_timeout,
    )
    client._native_session_id = None
    return client


def _text_msg(text: str) -> AssistantMessage:
    return AssistantMessage(content=[TextBlock(text=text)], model="claude-test")


def _translated(messages: list) -> list:
    """The normalized events the given SDK messages translate into."""
    return [event for m in messages for event in translate_message(m)]


def _result_msg(session_id: str = "sdk-1", **overrides) -> ResultMessage:
    """A terminal ResultMessage: translates to one TurnCompleted."""
    values = {
        "subtype": "success", "duration_ms": 1, "duration_api_ms": 1,
        "is_error": False, "num_turns": 1, "session_id": session_id,
        "total_cost_usd": 0.5, "usage": {"input_tokens": 1},
    }
    values.update(overrides)
    return ResultMessage(**values)


@pytest.mark.asyncio
async def test_receive_turn_yields_events_normally():
    """Fast SDK stream completes without timing out.

    The stream ends with a ResultMessage: that terminal event is what
    makes the turn complete, so ``receive_turn`` returns rather than
    reporting the exhausted stream as a transport death.
    """
    messages = [_text_msg("a"), _text_msg("b"), _text_msg("c"), _result_msg()]
    sdk = _StubClient(messages)
    client = _turn_client(sdk, "sess-1", idle_timeout=5.0)
    seen = []
    async for event in client.receive_turn():
        seen.append(event)
    assert seen == _translated(messages)
    # Generator was closed cleanly when it ran to completion.
    assert sdk.aclose_calls == 1


@pytest.mark.asyncio
async def test_receive_turn_raises_on_idle_timeout():
    """If the SDK goes silent past idle_timeout, raise TimeoutError."""
    # Yields one message, then hangs long enough to trip a 50ms timeout.
    messages = [_text_msg("a")]
    sdk = _StubClient(messages, hang=True, hang_seconds=2.0)
    client = _turn_client(sdk, "sess-2", idle_timeout=0.05)
    seen = []
    with pytest.raises(asyncio.TimeoutError):
        async for event in client.receive_turn():
            seen.append(event)
    # The first message's events arrived before the hang.
    assert seen == _translated(messages)
    # The underlying iterator was closed before the exception propagated.
    assert sdk.aclose_calls == 1


@pytest.mark.asyncio
async def test_receive_turn_captures_fork_anchor_uuid():
    """The turn's TurnCompleted carries the last MAIN-CHAIN transcript-entry
    uuid as native_turn_id — the ``resume_session_at`` fork anchor. Sidechain
    (subagent) entries and uuid-less messages must not win."""
    messages = [
        AssistantMessage(content=[TextBlock(text="a")], model="m", uuid="uuid-1"),
        # Sidechain entry arrives later but is not a valid truncation point.
        AssistantMessage(
            content=[TextBlock(text="sub")], model="m",
            uuid="uuid-side", parent_tool_use_id="tool-1",
        ),
        AssistantMessage(content=[TextBlock(text="b")], model="m", uuid="uuid-2"),
        # End-turn tool shape: the kept turn can close on a user entry.
        UserMessage(content=[], uuid="uuid-3"),
        _result_msg(),
    ]
    sdk = _StubClient(messages)
    client = _turn_client(sdk, "sess-fork", idle_timeout=5.0)
    completed = [
        e async for e in client.receive_turn()
        if isinstance(e, ev.TurnCompleted)
    ]
    assert len(completed) == 1
    assert completed[0].native_turn_id == "uuid-3"


@pytest.mark.asyncio
async def test_start_turn_resets_fork_anchor():
    """A new turn must not inherit the previous turn's anchor uuid."""

    class _QueryStub:
        async def query(self, *_a, **_k):
            return None

    client = _turn_client(_StubClient([]), "sess-reset", idle_timeout=5.0)
    client._last_entry_uuid = "stale-uuid"
    client._sdk = _QueryStub()
    from nerve.agent.backends.base import TurnInput
    await client.start_turn(TurnInput(text="hi"))
    assert client._last_entry_uuid is None


def test_claude_options_pass_resume_session_at_only_for_forks(tmp_path):
    """fork_last_turn_id maps to resume_session_at, gated on spec.fork —
    without fork_session the flag would truncate the ORIGINAL session."""
    cfg = NerveConfig.from_dict({"workspace": str(tmp_path)})
    backend = ClaudeBackend(SimpleNamespace(
        config=lambda: cfg,
        claude_plugins=lambda: [],
        managed_mcp=False,
    ))
    base = dict(
        session_id="fork-opts", source="web", model=cfg.agent.model,
        effort="high", system_prompt="p", cwd=str(tmp_path),
        resume_native_id="native-1", fork_last_turn_id="uuid-9",
    )
    with patch.object(backend, "_build_mcp_servers", return_value={}), \
         patch.object(backend, "_build_hooks", return_value={}):
        forked = backend._build_options(SessionSpec(**base, fork=True))
        plain = backend._build_options(SessionSpec(**base, fork=False))
    assert forked.fork_session is True
    assert forked.resume_session_at == "uuid-9"
    assert plain.resume_session_at is None


def test_claude_options_set_stdout_buffer_from_config(tmp_path):
    """The SDK's 1 MiB per-line default aborts the turn on any large image
    tool result; the configured cap must reach ClaudeAgentOptions."""
    def _opts(cfg):
        backend = ClaudeBackend(SimpleNamespace(
            config=lambda: cfg,
            claude_plugins=lambda: [],
            managed_mcp=False,
        ))
        spec = SessionSpec(
            session_id="buf-opts", source="web", model=cfg.agent.model,
            effort="high", system_prompt="p", cwd=str(tmp_path),
        )
        with patch.object(backend, "_build_mcp_servers", return_value={}), \
             patch.object(backend, "_build_hooks", return_value={}):
            return backend._build_options(spec)

    default = NerveConfig.from_dict({"workspace": str(tmp_path)})
    assert default.agent.cli_max_message_bytes == 64 * 1024 * 1024
    assert _opts(default).max_buffer_size == 64 * 1024 * 1024

    custom = NerveConfig.from_dict({
        "workspace": str(tmp_path),
        "agent": {"cli_max_message_bytes": 8 * 1024 * 1024},
    })
    assert _opts(custom).max_buffer_size == 8 * 1024 * 1024


@pytest.mark.asyncio
async def test_receive_turn_disabled_when_timeout_zero():
    """idle_timeout <= 0 disables the timeout (legacy behaviour)."""
    # Hangs forever after 1 message.  Without a timeout we'd wait forever;
    # to verify "disabled" we wrap the whole call in our own short outer
    # timeout and assert that's what fired (not the inner one).
    messages = [_text_msg("a")]
    sdk = _StubClient(messages, hang=True, hang_seconds=10.0)
    client = _turn_client(sdk, "sess-3", idle_timeout=0)
    seen = []
    with pytest.raises(asyncio.TimeoutError):
        async with asyncio.timeout(0.1):
            async for event in client.receive_turn():
                seen.append(event)
    assert seen == _translated(messages)
    # Outer-cancel still triggers the finally block → aclose() runs.
    assert sdk.aclose_calls == 1


@pytest.mark.asyncio
async def test_receive_turn_raises_on_empty_stream():
    """An exhausted stream with no result is a dead runtime, not a turn.

    Previously this returned silently with no events, which the engine's
    receive loop could not tell apart from a completed turn. base.py
    requires every turn to end in a terminal event, so a pre-result EOF
    now raises. The stream can only end this way after the subprocess
    exited zero (a non-zero exit raises inside the SDK), so the
    transport really is gone.
    """
    sdk = _StubClient([])
    client = _turn_client(sdk, "sess-4", idle_timeout=5.0)
    seen = []
    with pytest.raises(TransportDiedError):
        async for event in client.receive_turn():
            seen.append(event)
    assert seen == []
    # Kept from the test this replaces. It counts the stub generator's own
    # finally, which runs on exhaustion regardless of receive_turn's cleanup;
    # test_receive_turn_closes_the_iterator_when_eof_raises pins that.
    assert sdk.aclose_calls == 1


@pytest.mark.asyncio
async def test_receive_turn_raises_when_stream_ends_after_content():
    """A stream that streams text then dies without a result also raises."""
    messages = [_text_msg("half an answer")]
    sdk = _StubClient(messages)
    client = _turn_client(sdk, "sess-4b", idle_timeout=5.0)
    seen = []
    with pytest.raises(TransportDiedError):
        async for event in client.receive_turn():
            seen.append(event)
    # The partial content arrived before the death was reported.
    assert seen == _translated(messages)
    assert sdk.aclose_calls == 1


@pytest.mark.asyncio
async def test_receive_turn_completes_on_result_without_raising():
    """A stream ending in a ResultMessage yields exactly one TurnCompleted."""
    messages = [_text_msg("a"), _result_msg("sdk-xyz")]
    sdk = _StubClient(messages)
    client = _turn_client(sdk, "sess-4c", idle_timeout=5.0)
    seen = []
    async for event in client.receive_turn():
        seen.append(event)
    terminal = [e for e in seen if isinstance(e, ev.TurnCompleted)]
    assert len(terminal) == 1
    assert terminal[0].status == "completed"
    assert sdk.aclose_calls == 1


@pytest.mark.parametrize(
    ("message", "status", "error"),
    [
        (
            _result_msg(
                subtype="error_max_turns", is_error=True,
                terminal_reason="max_turns", num_turns=50,
            ),
            "failed",
            "max turns (50) exhausted",
        ),
        (
            _result_msg(is_error=True, api_error_status=529),
            "failed",
            "API error (HTTP 529)",
        ),
        (
            _result_msg(is_error=True, terminal_reason="aborted_streaming"),
            "interrupted",
            "aborted streaming",
        ),
    ],
)
def test_result_message_preserves_abnormal_terminal_state(message, status, error):
    event = translate_message(message)[0]

    assert isinstance(event, ev.TurnCompleted)
    assert (event.status, event.error) == (status, error)


@pytest.mark.asyncio
async def test_receive_turn_idle_timeout_is_not_a_transport_death():
    """A hung (but live) CLI must stay distinguishable from a dead one.

    A caller that handles only TransportDiedError must not swallow an
    idle timeout, so assert the timeout is NOT a TransportDiedError.
    """
    sdk = _StubClient([_text_msg("a")], hang=True, hang_seconds=2.0)
    client = _turn_client(sdk, "sess-4d", idle_timeout=0.05)
    with pytest.raises(asyncio.TimeoutError) as excinfo:
        async for _event in client.receive_turn():
            pass
    assert not isinstance(excinfo.value, TransportDiedError)


@pytest.mark.asyncio
async def test_receive_turn_propagates_other_errors_unchanged():
    """A real error from the stream is not relabelled a transport death."""

    class _BoomClient:
        def __init__(self):
            self.aclose_calls = 0

        def receive_response(self):
            outer = self

            async def _gen():
                try:
                    raise RuntimeError("boom from the stream")
                    yield  # pragma: no cover - unreachable, makes this a generator
                finally:
                    outer.aclose_calls += 1

            return _gen()

    sdk = _BoomClient()
    client = _turn_client(sdk, "sess-4e", idle_timeout=5.0)
    with pytest.raises(RuntimeError, match="boom from the stream"):
        async for _event in client.receive_turn():
            pass
    assert sdk.aclose_calls == 1


class _AcloseCountingClient:
    """Counts explicit ``aclose()`` calls, not the generator's own finally.

    ``_StubClient.aclose_calls`` counts its generator's ``finally``, which
    also runs on plain exhaustion and on cancellation, so it stays 1 even
    with ``receive_turn``'s own ``finally`` deleted and cannot pin the
    cleanup. Delegating through a wrapper counts only the real call.
    """

    def __init__(self, messages):
        self._messages = messages
        self.explicit_aclose = 0

    def receive_response(self):
        outer = self

        async def _gen():
            for msg in outer._messages:
                yield msg

        class _Counting:
            def __init__(self, inner):
                self._inner = inner

            def __anext__(self):
                return self._inner.__anext__()

            async def aclose(self):
                outer.explicit_aclose += 1
                return await self._inner.aclose()

        return _Counting(_gen())


@pytest.mark.asyncio
async def test_receive_turn_closes_the_iterator_when_eof_raises():
    """The EOF raise still closes the SDK iterator exactly once."""
    sdk = _AcloseCountingClient([])
    client = _turn_client(sdk, "sess-4f", idle_timeout=5.0)
    with pytest.raises(TransportDiedError):
        async for _event in client.receive_turn():
            pass
    assert sdk.explicit_aclose == 1


@pytest.mark.asyncio
async def test_receive_turn_closes_the_iterator_on_a_completed_turn():
    """The normal path closes it exactly once too, via the same finally."""
    sdk = _AcloseCountingClient([_text_msg("a"), _result_msg()])
    client = _turn_client(sdk, "sess-4g", idle_timeout=5.0)
    async for _event in client.receive_turn():
        pass
    assert sdk.explicit_aclose == 1


# ---------------------------------------------------------------------------
# ClaudeClient.receive_turn — silence while the person decides is no hang
# ---------------------------------------------------------------------------


class _Hub:
    """The session's interaction hub, as ``receive_turn`` reads it."""

    def __init__(self, *pending: str):
        self.pending = list(pending)

    @property
    def has_pending(self) -> bool:
        return bool(self.pending)

    def pending_interaction_types(self) -> list[str]:
        return list(self.pending)


class _AskingClient:
    """SDK double for a CLI that asked the person through ``can_use_tool``:
    it streams ``before``, is silent until ``answer()``, then streams
    ``after``. The pause is over before the CLI speaks again, so the hub
    clears in the same step as the next message.

    ``receive_response`` is a real async generator, like the SDK's: a
    cancelled ``__anext__()`` finalizes it, and waiting on it again would
    report a dead runtime.
    """

    def __init__(self, hub: _Hub, before: list, after: list):
        self._hub, self._before, self._after = hub, before, after
        self._answered = asyncio.Event()

    def answer(self) -> None:
        self._answered.set()

    def receive_response(self):
        async def _gen():
            for msg in self._before:
                yield msg
            await self._answered.wait()
            self._hub.pending.clear()
            for msg in self._after:
                yield msg

        return _gen()


def _deferrals(caplog) -> list[str]:
    return [
        r.getMessage() for r in caplog.records
        if "idle timeout deferred" in r.getMessage()
    ]


@pytest.mark.asyncio
async def test_receive_turn_waits_for_the_person_past_the_idle_timeout(caplog):
    """A CLI paused on a plan decision is silent because it waits for Nerve's
    answer, which waits for the person. Past the idle timeout the turn keeps
    waiting (no TimeoutError), and after the decision the rest of the stream
    arrives on the same iterator. The deferral is logged once."""
    hub = _Hub("plan_exit")
    before = [_text_msg("Here is the plan.")]
    after = [_text_msg("Approved, building."), _result_msg()]
    sdk = _AskingClient(hub, before, after)
    client = _turn_client(sdk, "sess-plan", idle_timeout=0.05)
    client._spec.interactive = hub
    seen: list = []

    async def _consume():
        async for event in client.receive_turn():
            seen.append(event)

    with caplog.at_level(logging.INFO, logger="nerve.agent.interactive"):
        turn = asyncio.create_task(_consume())
        try:
            await asyncio.sleep(0.4)  # eight idle timeouts of silence
            assert not turn.done()
            sdk.answer()
            await asyncio.wait_for(turn, timeout=2)
        finally:
            turn.cancel()

    assert seen == _translated(before + after)
    assert _deferrals(caplog) == [
        "idle timeout deferred for session sess-plan: waiting for the person "
        "(plan_exit pending)",
    ]


@pytest.mark.asyncio
async def test_receive_turn_times_out_when_nothing_waits_for_the_person():
    """With a hub but nothing pending, silence past the idle timeout is a
    hang as before: TimeoutError, and the SDK iterator is closed."""
    sdk = _StubClient([_text_msg("a")], hang=True, hang_seconds=2.0)
    client = _turn_client(sdk, "sess-idle", idle_timeout=0.05)
    client._spec.interactive = _Hub()
    with pytest.raises(asyncio.TimeoutError):
        async for _event in client.receive_turn():
            pass
    assert sdk.aclose_calls == 1


@pytest.mark.asyncio
async def test_receive_turn_times_out_once_the_interaction_is_over():
    """The wait lasts only while the interaction is pending: once it is
    over, silence past the idle timeout is a hang again."""
    hub = _Hub("question")
    sdk = _StubClient([_text_msg("a")], hang=True, hang_seconds=5.0)
    client = _turn_client(sdk, "sess-q", idle_timeout=0.05)
    client._spec.interactive = hub

    async def _consume():
        async for _event in client.receive_turn():
            pass

    turn = asyncio.create_task(_consume())
    try:
        await asyncio.sleep(0.2)
        assert not turn.done()
        hub.pending.clear()
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(turn, timeout=2)
    finally:
        turn.cancel()
    assert sdk.aclose_calls == 1


# ---------------------------------------------------------------------------
# Engine receive loop: what a pre-result EOF does to a turn.
#
# These drive the REAL retry loop (engine.py) with a scripted client, so they
# pin both sides of its "retry only if no content arrived yet" gate.
# ---------------------------------------------------------------------------


class _ScriptedClient:
    """Minimal AgentClient whose receive_turn follows a script.

    Script items: ``("text", str)``, ``("result", session_id)``,
    ``("result", session_id, overrides)`` -> ``_result_msg(session_id,
    **overrides)``, ``("raise",)`` -> TransportDiedError, as a pre-result
    EOF produces, ``("raise", error)`` -> that error, ``("hang",)`` -> waits
    forever (a turn still in flight).
    """

    def __init__(self, script: list[tuple], label: str):
        self._script = script
        self.label = label
        self.model = "claude-test"
        self.disconnect_calls = 0

    @property
    def native_session_id(self) -> str:
        return f"native-{self.label}"

    async def connect(self) -> None:
        pass

    async def start_turn(self, turn) -> None:
        pass

    async def receive_turn(self):
        for item in self._script:
            if item[0] == "raise":
                if len(item) > 1:
                    raise item[1]
                raise TransportDiedError("claude runtime ended the turn without a result")
            if item[0] == "hang":
                await asyncio.Event().wait()
            if item[0] == "text":
                msg = _text_msg(item[1])
            else:
                msg = _result_msg(item[1], **(item[2] if len(item) > 2 else {}))
            for event in translate_message(msg):
                yield event

    async def interrupt(self) -> None:
        pass

    def is_alive(self) -> bool:
        return True

    async def disconnect(self, timeout: float = 5.0) -> None:
        self.disconnect_calls += 1

    # Sync, like the real client's: the idle drain calls it without await.
    def try_receive_idle_events(self):
        return None

    def buffer_used(self) -> int:
        return 0


async def _engine_with_scripted_clients(db, tmp_path, session_id, scripts):
    """An AgentEngine that serves one _ScriptedClient per script, in order."""
    workspace = tmp_path / f"ws-{session_id}"
    workspace.mkdir(parents=True, exist_ok=True)
    cfg = NerveConfig.from_dict({
        "workspace": str(workspace), "agent": {"backend": "claude"},
    })
    engine = AgentEngine(cfg, db)
    await engine.sessions.get_or_create(
        session_id, title="t", source="web", backend="claude", actor=None,
    )
    made: list[_ScriptedClient] = []

    async def _fake_get_or_create(sid, source, model, **kw):
        script = scripts[min(len(made), len(scripts) - 1)]
        client = _ScriptedClient(script, f"c{len(made)}")
        made.append(client)
        engine.sessions.set_client(sid, client)
        return client

    engine._get_or_create_client = _fake_get_or_create
    return engine, made


@pytest.mark.asyncio
async def test_engine_retries_fresh_client_when_eof_precedes_content(db, tmp_path):
    """No content yet: the dead client is replaced and the turn retried.

    This is the pre-existing hung/dead-client path: the EOF raise simply
    routes into it instead of being read as an empty success.
    """
    engine, made = await _engine_with_scripted_clients(
        db, tmp_path, "eof-no-content",
        [[("raise",)], [("text", "recovered"), ("result", "sdk-ok")]],
    )
    out = await engine.run("eof-no-content", "hello", source="web", channel="web", actor=None)
    assert out == "recovered"
    # Exactly one retry: the dead client was disconnected, the fresh one kept.
    assert [c.label for c in made] == ["c0", "c1"]
    assert made[0].disconnect_calls == 1
    assert made[1].disconnect_calls == 0


@pytest.mark.asyncio
async def test_engine_fails_turn_when_eof_follows_content(db, tmp_path):
    """Content already streamed: the turn fails instead of retrying.

    Retrying would duplicate output, so the engine re-raises to its error
    handler. Two consequences are asserted deliberately: the live view and
    the return value carry the error while the stored row keeps the partial
    text in ``blocks``, and the native session id survives for resume.
    """
    engine, made = await _engine_with_scripted_clients(
        db, tmp_path, "eof-after-content",
        [[("text", "half an answer"), ("raise",)]],
    )
    out = await engine.run("eof-after-content", "hello", source="web", channel="web", actor=None)
    # No retry: the return value carries the error, not the partial text.
    assert [c.label for c in made] == ["c0"]
    assert out.startswith("Agent error:")
    assert "half an answer" not in out
    # Resume is preserved: the id is read off the client before removal.
    row = await db.get_session("eof-after-content")
    assert row["sdk_session_id"] == "native-c0"
    # The dead client is replaced, not returned to the pool: this is what
    # makes a spent stream unreusable.
    assert made[0].disconnect_calls == 1
    assert engine.sessions.get_client("eof-after-content") is None
    # The durable split: the error is the message content, while the partial
    # text survives in `blocks` (the error path never clears ordered_blocks).
    rows = await db.get_messages("eof-after-content")
    asst = [r for r in rows if r["role"] == "assistant"][-1]
    assert asst["content"].startswith("Agent error:")
    assert json.dumps(asst["blocks"] or []).count("half an answer") == 1


# ---------------------------------------------------------------------------
# ClaudeBackend.validate_resume_target
# ---------------------------------------------------------------------------

def _make_backend() -> ClaudeBackend:
    """Minimal ClaudeBackend (validate_resume_target reads no config)."""
    return ClaudeBackend(SimpleNamespace(config=lambda: SimpleNamespace()))


def _cli_project_dir(path: str) -> str:
    """The CLI's project directory name for an ASCII *path* of up to 200
    encoded characters."""
    return re.sub(r"[^a-zA-Z0-9]", "-", path)


class TestValidateResumeTarget:
    WORKSPACE = "/root/nerve-workspace"

    def test_returns_true_when_file_present(self):
        backend = _make_backend()
        with patch("nerve.agent.backends.claude.os.path.isfile", return_value=True):
            assert backend.validate_resume_target(
                "some-session-id", self.WORKSPACE,
            ) is True

    def test_returns_false_when_file_missing(self):
        backend = _make_backend()
        with patch("nerve.agent.backends.claude.os.path.isfile", return_value=False):
            assert backend.validate_resume_target(
                "some-session-id", self.WORKSPACE,
            ) is False

    def test_fail_open_on_exception(self):
        """Any unexpected error returns True rather than crashing the turn."""
        backend = _make_backend()
        with patch(
            "nerve.agent.backends.claude.os.path.isfile",
            side_effect=OSError("denied"),
        ):
            assert backend.validate_resume_target(
                "some-session-id", self.WORKSPACE,
            ) is True

    def test_path_encodes_workspace_slashes(self):
        """'/' in the workspace path are replaced with '-' in the projects subdir."""
        backend = _make_backend()
        captured: dict = {}

        def _capture(path: str) -> bool:
            captured["path"] = path
            return True

        # Pin realpath to identity so this test exercises only the
        # slash-encoding, independent of any host symlinks.  Symlink
        # resolution itself is covered by the symlinked-workspace tests.
        with patch("nerve.agent.backends.claude.os.path.realpath",
                   side_effect=lambda p: p), \
             patch("nerve.agent.backends.claude.os.path.isfile",
                   side_effect=_capture):
            backend.validate_resume_target("sid-abc", "/root/nerve-workspace")

        assert "-root-nerve-workspace" in captured["path"]
        assert "sid-abc.jsonl" in captured["path"]

    def test_path_ends_with_jsonl(self):
        """The constructed path always ends with <session_id>.jsonl."""
        backend = _make_backend()
        captured: dict = {}

        def _capture(path: str) -> bool:
            captured["path"] = path
            return True

        with patch("nerve.agent.backends.claude.os.path.isfile",
                   side_effect=_capture):
            backend.validate_resume_target("myid", "/workspace")

        assert captured["path"].endswith("myid.jsonl")

    def test_symlinked_workspace_checks_realpath(self, tmp_path, monkeypatch):
        """A symlinked workspace finds its history under the *resolved*
        (realpath) directory, matching where the CLI actually writes it.

        Regression test for resume-history loss on the Docker deployment,
        where config.workspace (/root/nerve-workspace) is a symlink and
        the guard previously checked the unresolved-path-encoded dir,
        which never exists, then wiped the stored sdk_session_id.
        """
        real_ws = tmp_path / "real-workspace"
        real_ws.mkdir()
        link_ws = tmp_path / "linked-workspace"
        link_ws.symlink_to(real_ws)

        fake_home = tmp_path / "home"
        monkeypatch.setenv("HOME", str(fake_home))

        sid = "11111111-2222-3333-4444-555555555555"
        encoded = _cli_project_dir(os.path.realpath(str(link_ws)))
        proj_dir = fake_home / ".claude" / "projects" / encoded
        proj_dir.mkdir(parents=True)
        (proj_dir / f"{sid}.jsonl").write_text("{}")

        backend = _make_backend()
        assert backend.validate_resume_target(sid, str(link_ws)) is True

    def test_symlinked_workspace_missing_returns_false(self, tmp_path, monkeypatch):
        """Symlinked workspace, but the .jsonl genuinely does not exist:
        the guard returns False so the caller starts a fresh conversation."""
        real_ws = tmp_path / "real-workspace"
        real_ws.mkdir()
        link_ws = tmp_path / "linked-workspace"
        link_ws.symlink_to(real_ws)

        fake_home = tmp_path / "home"
        monkeypatch.setenv("HOME", str(fake_home))

        encoded = _cli_project_dir(os.path.realpath(str(link_ws)))
        (fake_home / ".claude" / "projects" / encoded).mkdir(parents=True)

        backend = _make_backend()
        assert backend.validate_resume_target("does-not-exist", str(link_ws)) is False

    def test_falls_back_to_unresolved_path(self, tmp_path, monkeypatch):
        """If history lives under the unresolved (symlink) encoding, the
        fallback still finds it (non-symlinked layouts, or a future CLI
        that stops resolving the cwd)."""
        real_ws = tmp_path / "real-workspace"
        real_ws.mkdir()
        link_ws = tmp_path / "linked-workspace"
        link_ws.symlink_to(real_ws)

        fake_home = tmp_path / "home"
        monkeypatch.setenv("HOME", str(fake_home))

        sid = "abcd"
        encoded_unresolved = _cli_project_dir(str(link_ws))
        proj_dir = fake_home / ".claude" / "projects" / encoded_unresolved
        proj_dir.mkdir(parents=True)
        (proj_dir / f"{sid}.jsonl").write_text("{}")

        backend = _make_backend()
        assert backend.validate_resume_target(sid, str(link_ws)) is True

    def test_path_encodes_non_alphanumerics(self):
        """Every character outside [a-zA-Z0-9] becomes '-', as in the CLI."""
        backend = _make_backend()
        captured: dict = {}

        def _capture(path: str) -> bool:
            captured["path"] = path
            return True

        with patch("nerve.agent.backends.claude.os.path.realpath",
                   side_effect=lambda p: p), \
             patch("nerve.agent.backends.claude.os.path.isfile",
                   side_effect=_capture):
            backend.validate_resume_target("sid-abc", "/srv/my_agent/ws.v1")

        assert captured["path"].endswith("/-srv-my-agent-ws-v1/sid-abc.jsonl")

    def test_path_encodes_astral_character_as_two_dashes(self):
        """The CLI replaces per UTF-16 code unit, so a character outside
        the Basic Multilingual Plane becomes two '-'."""
        backend = _make_backend()
        captured: dict = {}

        def _capture(path: str) -> bool:
            captured["path"] = path
            return True

        with patch("nerve.agent.backends.claude.os.path.realpath",
                   side_effect=lambda p: p), \
             patch("nerve.agent.backends.claude.os.path.isfile",
                   side_effect=_capture):
            backend.validate_resume_target("sid-abc", "/srv/ws-\U0001F600")

        assert captured["path"].endswith("/-srv-ws---/sid-abc.jsonl")

    def test_workspace_with_underscore_and_dot(self, tmp_path, monkeypatch):
        """A workspace path with '_' and '.' finds its history under the
        directory name the CLI writes."""
        ws = tmp_path / "my_agent" / "ws.v1"
        ws.mkdir(parents=True)

        fake_home = tmp_path / "home"
        monkeypatch.setenv("HOME", str(fake_home))

        sid = "11111111-2222-3333-4444-555555555555"
        encoded = _cli_project_dir(os.path.realpath(str(ws)))
        assert "-my-agent-ws-v1" in encoded
        proj_dir = fake_home / ".claude" / "projects" / encoded
        proj_dir.mkdir(parents=True)
        (proj_dir / f"{sid}.jsonl").write_text("{}")

        backend = _make_backend()
        assert backend.validate_resume_target(sid, str(ws)) is True
        assert backend.validate_resume_target("does-not-exist", str(ws)) is False

    def test_long_path_matches_cut_name_prefix(self, tmp_path, monkeypatch):
        """An encoded name over 200 characters is cut to 200 and gets a
        hash suffix. The lookup matches on the cut name plus '-'."""
        ws = tmp_path / ("w" * 220)
        ws.mkdir()

        fake_home = tmp_path / "home"
        monkeypatch.setenv("HOME", str(fake_home))
        projects = fake_home / ".claude" / "projects"

        encoded = _cli_project_dir(os.path.realpath(str(ws)))
        assert len(encoded) > 200
        sid = "11111111-2222-3333-4444-555555555555"
        (projects / (encoded[:200] + "-other")).mkdir(parents=True)
        proj_dir = projects / (encoded[:200] + "-1a2b3c")
        proj_dir.mkdir()
        (proj_dir / f"{sid}.jsonl").write_text("{}")
        # Differs from the cut name in its last character: not this cwd.
        decoy = projects / (encoded[:199] + "x-1a2b3c")
        decoy.mkdir()
        (decoy / "decoy.jsonl").write_text("{}")

        backend = _make_backend()
        assert backend.validate_resume_target(sid, str(ws)) is True
        assert backend.validate_resume_target("does-not-exist", str(ws)) is False
        assert backend.validate_resume_target("decoy", str(ws)) is False

    def test_long_path_without_projects_dir_returns_false(
        self, tmp_path, monkeypatch,
    ):
        """No projects directory at all means no history, not an error."""
        ws = tmp_path / ("w" * 220)
        ws.mkdir()
        monkeypatch.setenv("HOME", str(tmp_path / "home"))

        backend = _make_backend()
        assert backend.validate_resume_target("some-session-id", str(ws)) is False


# ---------------------------------------------------------------------------
# ClaudeBackend._build_hooks — background-agent permission parity
# ---------------------------------------------------------------------------

def _make_hook_backend(
    background_agent_permissions: bool,
    cli_max_message_bytes: int = 64 * 1024 * 1024,
) -> ClaudeBackend:
    """Minimal backend stub for exercising _build_hooks's PreToolUse wiring."""
    config = SimpleNamespace(
        agent=SimpleNamespace(
            background_agent_permissions=background_agent_permissions,
            cli_max_message_bytes=cli_max_message_bytes,
        ),
    )
    return ClaudeBackend(SimpleNamespace(config=lambda: config))


def _hook_spec(session_id: str) -> SessionSpec:
    return SessionSpec(
        session_id=session_id, source="web", model="m", effort="high",
        system_prompt="", cwd="/tmp",
    )


def _catch_all_grant_hook(hooks: dict):
    """Return the catch-all (matcher=None) PreToolUse hook callback, or None."""
    for matcher in hooks.get("PreToolUse", []):
        if matcher.matcher is None:
            return matcher.hooks[0]
    return None


def _read_validator_hook(backend: ClaudeBackend):
    for matcher in backend._build_hooks(_hook_spec("sess-img"))["PreToolUse"]:
        if matcher.matcher == "Read":
            return matcher.hooks[0]
    raise AssertionError("Read image validator hook not registered")


def _fake_png(tmp_path: Path, size: int) -> str:
    png = tmp_path / "shot.png"
    png.write_bytes(b"\x89PNG\r\n\x1a\n" + b"\0" * size)
    return str(png)


class TestReadHookTransportBound:
    """A valid image can still be too big for the SDK transport: its result
    is one stream-json line, and a line over max_buffer_size aborts the
    whole turn. The Read validator refuses it up front instead."""

    @pytest.mark.asyncio
    async def test_denies_image_that_cannot_fit_the_configured_cap(self, tmp_path):
        # 600 KB → ~820 KB of base64, shipped twice per line → > 1 MiB.
        path = _fake_png(tmp_path, 600 * 1024)
        hook = _read_validator_hook(
            _make_hook_backend(True, cli_max_message_bytes=1024 * 1024),
        )
        out = await hook(
            {"tool_name": "Read", "tool_input": {"file_path": path}}, "tid", None,
        )
        spec = out["hookSpecificOutput"]
        assert spec.get("permissionDecision") == "deny"
        assert "cli_max_message_bytes" in spec["permissionDecisionReason"]

    @pytest.mark.asyncio
    async def test_allows_the_same_image_under_the_default_cap(self, tmp_path):
        path = _fake_png(tmp_path, 600 * 1024)
        hook = _read_validator_hook(_make_hook_backend(True))
        out = await hook(
            {"tool_name": "Read", "tool_input": {"file_path": path}}, "tid", None,
        )
        assert "permissionDecision" not in out["hookSpecificOutput"]


class TestBuildHooksBackgroundPermissions:
    """The catch-all PreToolUse hook gives background sub-agents (whose nested
    tool calls never reach can_use_tool) the same permissions as foreground."""

    @pytest.mark.asyncio
    async def test_grants_non_interactive_tools_when_enabled(self):
        backend = _make_hook_backend(True)
        hooks = backend._build_hooks(_hook_spec("sess-x"))
        grant = _catch_all_grant_hook(hooks)
        assert grant is not None, "permission-grant hook should be registered"

        # Permission-requiring, non-interactive tools are pre-approved so a
        # detached background sub-agent can run them without a prompt.
        for tool in ("Bash", "Write", "Edit", "NotebookEdit", "Glob",
                     "mcp__some_server__write_thing"):
            out = await grant({"tool_name": tool}, "tid", None)
            spec = out["hookSpecificOutput"]
            assert spec.get("permissionDecision") == "allow", tool

    @pytest.mark.asyncio
    async def test_defers_interactive_but_grants_read_when_enabled(self):
        backend = _make_hook_backend(True)
        grant = _catch_all_grant_hook(backend._build_hooks(_hook_spec("sess-x")))

        # Interactive tools defer to can_use_tool (pause / inject / deny):
        # the hook must NOT pre-decide them, or the web pause-for-input breaks.
        for tool in ("AskUserQuestion", "ExitPlanMode", "EnterPlanMode"):
            out = await grant({"tool_name": tool}, "tid", None)
            assert "permissionDecision" not in out["hookSpecificOutput"], tool

        # Read IS parity-allowed: can_use_tool never fires for detached
        # background agents, so excluding Read only broke their
        # out-of-cwd reads (Edit/Write worked while Read was denied).
        # The image validator still runs and its deny wins over this allow.
        out = await grant({"tool_name": "Read"}, "tid", None)
        assert out["hookSpecificOutput"].get("permissionDecision") == "allow"

    @pytest.mark.asyncio
    async def test_no_grant_when_disabled(self):
        backend = _make_hook_backend(False)
        hooks = backend._build_hooks(_hook_spec("sess-y"))
        # The only catch-all left notes the effort and decides nothing.
        catch_all = _catch_all_grant_hook(hooks)
        assert catch_all is not None
        for tool in ("Bash", "Write", "Read", "mcp__some_server__write_thing"):
            out = await catch_all({"tool_name": tool}, "tid", None)
            assert "permissionDecision" not in out["hookSpecificOutput"], tool
        # Snapshot + image-validator hooks stay registered regardless.
        matchers = {m.matcher for m in hooks["PreToolUse"]}
        assert "Edit|Write|NotebookEdit" in matchers
        assert "Read" in matchers


# ---------------------------------------------------------------------------
# _model_family — serving-model identifier normalization
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "model, expected",
    [
        # Bare alias passes through
        ("claude-fable-5",                    "claude-fable-5"),
        ("claude-opus-4-8",                   "claude-opus-4-8"),
        # Dated release ids collapse onto the alias
        ("claude-fable-5-20260601",           "claude-fable-5"),
        ("claude-opus-4-8-20260115",          "claude-opus-4-8"),
        # Bedrock inference-profile spellings
        ("us.anthropic.claude-fable-5-20260601-v1:0", "claude-fable-5"),
        ("global.anthropic.claude-fable-5",   "claude-fable-5"),
        # Context-window suffix
        ("claude-sonnet-4-5[1m]",             "claude-sonnet-4-5"),
        # "-latest" alias
        ("claude-haiku-4-5-latest",           "claude-haiku-4-5"),
        # Case / whitespace robustness
        ("  Claude-Fable-5-20260601 ",        "claude-fable-5"),
        # Version-looking tails that are NOT dates stay intact
        ("claude-opus-4",                     "claude-opus-4"),
        ("claude-3-5-sonnet-20241022",        "claude-3-5-sonnet"),
    ],
)
def test_model_family(model, expected):
    assert _model_family(model) == expected


def test_model_family_distinguishes_real_changes():
    # The pair that matters: a frontier model downgrading to the prior tier
    # must NOT normalize to the same family.
    assert _model_family("claude-fable-5-20260601") != _model_family(
        "claude-opus-4-8-20260115",
    )


# ---------------------------------------------------------------------------
# _track_serving_model — downgrade / recovery detection via
# translate_message + _process_agent_event (the shared user-run +
# autonomous-turn path)
# ---------------------------------------------------------------------------


def _make_model_engine(configured: str | None = "claude-fable-5") -> AgentEngine:
    """Minimal AgentEngine stub for serving-model tracking tests."""
    engine = AgentEngine.__new__(AgentEngine)
    engine._session_models = {"s1": configured} if configured else {}
    engine._observed_models = {}
    engine._workflows = {}
    return engine


def _assistant(model: str, parent_tool_use_id: str | None = None) -> AssistantMessage:
    return AssistantMessage(
        content=[], model=model, parent_tool_use_id=parent_tool_use_id,
    )


async def _process_sdk_message(engine: AgentEngine, session_id, message, st) -> bool:
    """Feed one SDK message through the live pipeline: translate it into
    normalized events, dispatch each to the engine. Returns True when the
    message completed the turn (TurnCompleted event)."""
    done = False
    for event in translate_message(message):
        done = await engine._process_agent_event(session_id, event, st)
    return done


class TestServingModelTracking:
    @pytest.mark.asyncio
    async def test_first_message_downgrade_fires_event(self):
        engine = _make_model_engine()
        st = _TurnState()
        with patch("nerve.agent.engine.broadcaster") as bc:
            bc.broadcast_model_changed = AsyncMock()
            await _process_sdk_message(
                engine, "s1", _assistant("claude-opus-4-8-20260115"), st,
            )
        assert st.last_model == "claude-opus-4-8-20260115"
        assert st.ordered_blocks == [{
            "type": "model_change",
            "from": "claude-fable-5",
            "to": "claude-opus-4-8-20260115",
            "downgrade": True,
        }]
        bc.broadcast_model_changed.assert_awaited_once_with(
            "s1",
            from_model="claude-fable-5",
            to_model="claude-opus-4-8-20260115",
            downgrade=True,
        )

    @pytest.mark.asyncio
    async def test_same_family_dated_id_is_not_a_change(self):
        engine = _make_model_engine()
        st = _TurnState()
        with patch("nerve.agent.engine.broadcaster") as bc:
            bc.broadcast_model_changed = AsyncMock()
            await _process_sdk_message(
                engine, "s1", _assistant("claude-fable-5-20260601"), st,
            )
        assert st.ordered_blocks == []
        bc.broadcast_model_changed.assert_not_awaited()
        # Baseline still updated for subsequent comparisons
        assert engine._observed_models["s1"] == "claude-fable-5-20260601"

    @pytest.mark.asyncio
    async def test_recovery_back_to_configured_is_not_downgrade(self):
        engine = _make_model_engine()
        engine._observed_models["s1"] = "claude-opus-4-8-20260115"
        st = _TurnState()
        with patch("nerve.agent.engine.broadcaster") as bc:
            bc.broadcast_model_changed = AsyncMock()
            await _process_sdk_message(
                engine, "s1", _assistant("claude-fable-5-20260601"), st,
            )
        assert st.ordered_blocks == [{
            "type": "model_change",
            "from": "claude-opus-4-8-20260115",
            "to": "claude-fable-5-20260601",
            "downgrade": False,
        }]

    @pytest.mark.asyncio
    async def test_mid_session_transition_uses_observed_baseline(self):
        engine = _make_model_engine()
        st = _TurnState()
        with patch("nerve.agent.engine.broadcaster") as bc:
            bc.broadcast_model_changed = AsyncMock()
            await _process_sdk_message(
                engine, "s1", _assistant("claude-fable-5-20260601"), st,
            )
            await _process_sdk_message(
                engine, "s1", _assistant("claude-opus-4-8-20260115"), st,
            )
        # Only the second message fires; "from" is the observed dated id,
        # not the configured alias.
        assert len(st.ordered_blocks) == 1
        assert st.ordered_blocks[0]["from"] == "claude-fable-5-20260601"
        assert st.ordered_blocks[0]["downgrade"] is True

    @pytest.mark.asyncio
    async def test_subagent_messages_are_ignored(self):
        engine = _make_model_engine()
        st = _TurnState()
        with patch("nerve.agent.engine.broadcaster") as bc:
            bc.broadcast_model_changed = AsyncMock()
            await _process_sdk_message(
                engine, "s1",
                _assistant("claude-haiku-4-5", parent_tool_use_id="tu_1"),
                st,
            )
        # Sub-agents legitimately run other models — no event, no baseline
        # pollution, and no cost-attribution model override.
        assert st.last_model is None
        assert st.ordered_blocks == []
        assert "s1" not in engine._observed_models
        bc.broadcast_model_changed.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_message_that_the_cli_wrote_itself_is_no_observation(self):
        """The CLI puts ``<synthetic>`` as the model on its own messages
        (the text of an API error). No model answered."""
        engine = _make_model_engine()
        st = _TurnState()
        with patch("nerve.agent.engine.broadcaster") as bc:
            bc.broadcast_model_changed = AsyncMock()
            await _process_sdk_message(engine, "s1", _assistant("<synthetic>"), st)
        assert st.last_model is None
        assert st.ordered_blocks == []
        assert "s1" not in engine._observed_models
        bc.broadcast_model_changed.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_no_configured_model_first_message_is_quiet(self):
        engine = _make_model_engine(configured=None)
        st = _TurnState()
        with patch("nerve.agent.engine.broadcaster") as bc:
            bc.broadcast_model_changed = AsyncMock()
            await _process_sdk_message(
                engine, "s1", _assistant("claude-opus-4-8-20260115"), st,
            )
        # Nothing to compare against — record the baseline silently.
        assert st.ordered_blocks == []
        bc.broadcast_model_changed.assert_not_awaited()
        assert engine._observed_models["s1"] == "claude-opus-4-8-20260115"


# ------------------------------------------------------------------ #
#  Title generation                                                   #
# ------------------------------------------------------------------ #


async def _title_engine(db, tmp_path, port: int) -> AgentEngine:
    """An engine whose Anthropic clients go through a proxy at ``port``."""
    workspace = tmp_path / "ws-title"
    workspace.mkdir(parents=True, exist_ok=True)
    cfg = NerveConfig.from_dict({
        "workspace": str(workspace),
        "proxy": {"enabled": True, "port": port, "api_key": "sk-local"},
    })
    engine = AgentEngine(cfg, db)
    await engine.sessions.get_or_create(
        "title-1", source="web", backend="claude", actor=None,
    )
    return engine


@pytest.mark.asyncio
async def test_title_generation_keeps_the_event_loop_running(db, tmp_path):
    """Against an upstream that always answers 429 the title call uses the
    whole proxy retry budget. The event loop must keep running through every
    backoff: the heartbeat ticks between each two requests. The backoff is
    shortened to keep the test fast; a blocking time.sleep would stop the
    loop for it all the same."""
    import anthropic._base_client as base_client

    from nerve.config import PROXY_CLIENT_MAX_RETRIES

    ticks: list[float] = []

    async def heartbeat() -> None:
        while True:
            ticks.append(time.monotonic())
            await asyncio.sleep(0.005)

    upstream = RateLimitedUpstream(failures=math.inf)
    engine = await _title_engine(db, tmp_path, upstream.port)
    beat = asyncio.create_task(heartbeat())
    try:
        with patch.object(
            base_client.BaseClient, "_calculate_retry_timeout", return_value=0.1,
        ):
            await engine._generate_session_title("title-1", "hello")
    finally:
        beat.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await beat
        upstream.close()

    requests = upstream.request_times
    assert len(requests) == PROXY_CLIENT_MAX_RETRIES + 1
    for before, after in zip(requests, requests[1:]):
        assert any(before < t < after for t in ticks), (
            "the event loop was blocked during a retry backoff"
        )


@pytest.mark.asyncio
async def test_title_generation_saves_the_title(db, tmp_path):
    upstream = RateLimitedUpstream(failures=0)
    try:
        engine = await _title_engine(db, tmp_path, upstream.port)
        await engine._generate_session_title("title-1", "hello")
    finally:
        upstream.close()
    assert (await db.get_session("title-1"))["title"] == "ok"


# ---------------------------------------------------------------------------
# Sidechain routing in a user turn: sub-agent frames streamed inside run()
# never reach the orchestrator's persisted message (content or blocks) and
# never count as the turn's content.
# ---------------------------------------------------------------------------


class _SdkScriptClient:
    """AgentClient stub whose turn replays a scripted SDK message list through
    the real translation; optionally the runtime crashes after the script."""

    def __init__(self, native_id: str, script: list, crash: bool = False):
        self._native_id = native_id
        self._script = script
        self._crash = crash
        self.model = "claude-test"
        self.turns: list[str] = []

    @property
    def native_session_id(self) -> str:
        return self._native_id

    async def connect(self) -> None:
        pass

    async def start_turn(self, turn) -> None:
        self.turns.append(turn.text)

    async def receive_turn(self):
        for msg in self._script:
            for event in translate_message(msg):
                yield event
        if self._crash:
            raise RuntimeError("runtime crashed mid-turn")

    async def interrupt(self) -> None:
        pass

    def is_alive(self) -> bool:
        return True

    async def disconnect(self, timeout: float = 5.0) -> None:
        pass

    def try_receive_idle_events(self):
        return None

    def buffer_used(self) -> int:
        return 0


class _SdkScriptBackend:
    name = "claude"

    def __init__(self, scripts: list[tuple[list, bool]]):
        from nerve.agent.backends.base import BackendCapabilities

        self.capabilities = BackendCapabilities(
            supports_idle_stream=False, supports_cache_ttl=False,
        )
        self._scripts = list(scripts)
        self.clients: list[_SdkScriptClient] = []

    def default_model(self, source):
        return "claude-test"

    def excluded_tools(self):
        return set()

    def validate_resume_target(self, native_id, cwd):
        return True

    async def create_client(self, spec):
        script, crash = self._scripts.pop(0)
        client = _SdkScriptClient(f"native-{len(self.clients)}", script, crash)
        self.clients.append(client)
        return client


def _sdk_script_engine(tmp_path, db, scripts) -> tuple[AgentEngine, _SdkScriptBackend]:
    ws = tmp_path / "ws"
    ws.mkdir(exist_ok=True)
    cfg = NerveConfig.from_dict({"workspace": str(ws), "agent": {"backend": "claude"}})
    engine = AgentEngine(cfg, db)
    backend = _SdkScriptBackend(scripts)
    engine._backends["claude"] = backend
    return engine, backend


def _sub_assistant(blocks: list, parent: str = "toolu_agent") -> AssistantMessage:
    return AssistantMessage(
        content=blocks, model="claude-sub", parent_tool_use_id=parent,
        usage={"input_tokens": 4, "output_tokens": 6}, message_id="msg_sub",
    )


@pytest.mark.asyncio
async def test_user_turn_excludes_sidechain_text_and_blocks(tmp_path, db):
    from claude_agent_sdk import ToolResultBlock, ToolUseBlock

    script = [
        AssistantMessage(content=[TextBlock(text="Launching the builder.")], model="claude-test"),
        AssistantMessage(content=[ToolUseBlock(
            id="toolu_agent", name="Agent",
            input={"description": "build-api", "prompt": "Build it", "run_in_background": False},
        )], model="claude-test"),
        # The sub-agent works inside the turn (foreground): its frames are
        # forwarded tagged with the spawn's tool_use_id.
        _sub_assistant([TextBlock(text="SUBAGENT-NARRATION")]),
        _sub_assistant([ToolUseBlock(
            id="toolu_bash", name="Bash", input={"command": "pytest -q"},
        )]),
        UserMessage(
            content=[ToolResultBlock(tool_use_id="toolu_bash", content="SUBAGENT-RESULT")],
            parent_tool_use_id="toolu_agent",
        ),
        UserMessage(
            content=[ToolResultBlock(tool_use_id="toolu_agent", content="Report: done")],
            tool_use_result={"status": "completed", "agentId": "a1b2c3d4e5f6a7b8c"},
        ),
        AssistantMessage(content=[TextBlock(text="It is built.")], model="claude-test"),
        ResultMessage(
            subtype="success", duration_ms=1, duration_api_ms=1, is_error=False,
            num_turns=1, session_id="native-0", total_cost_usd=0.01,
            usage={"input_tokens": 1},
        ),
    ]
    engine, backend = _sdk_script_engine(tmp_path, db, [(script, False)])
    with patch("nerve.agent.engine._maybe_broadcast_file_changed"), \
            patch("nerve.agent.engine._maybe_broadcast_plan_update"):
        reply = await engine.run("s-side", "build it", source="web", channel="web", actor=None)

    assert reply == "Launching the builder.It is built."
    rows = await db.get_messages("s-side")
    (assistant,) = [r for r in rows if r["role"] == "assistant"]
    assert "SUBAGENT" not in assistant["content"]
    blocks = assistant["blocks"]
    assert [b["type"] for b in blocks] == ["text", "tool_call", "text"]
    assert blocks[1]["tool"] == "Agent"
    assert blocks[1]["result"] == "Report: done"
    assert "SUBAGENT" not in json.dumps(blocks)
    assert all(b.get("tool") != "Bash" for b in blocks)


@pytest.mark.asyncio
async def test_sidechain_only_user_turn_still_crash_retries(tmp_path, db):
    """Sub-agent frames are not the turn's content: when the runtime dies
    after only those arrived, the user's turn retries on a fresh client
    (before, they set got_content and the turn failed instead)."""
    first = [_sub_assistant([TextBlock(text="sub chatter")])]
    second = [
        AssistantMessage(content=[TextBlock(text="recovered")], model="claude-test"),
        ResultMessage(
            subtype="success", duration_ms=1, duration_api_ms=1, is_error=False,
            num_turns=1, session_id="native-1", total_cost_usd=0.01,
            usage={"input_tokens": 1},
        ),
    ]
    engine, backend = _sdk_script_engine(tmp_path, db, [(first, True), (second, False)])
    reply = await engine.run("s-retry", "go", source="web", channel="web", actor=None)

    assert reply == "recovered"
    assert len(backend.clients) == 2  # retried on a fresh client
    rows = await db.get_messages("s-retry")
    assert [r["content"] for r in rows if r["role"] == "assistant"] == ["recovered"]


@pytest.mark.asyncio
async def test_successful_writes_record_session_workspaces(tmp_path, db):
    from claude_agent_sdk import ToolResultBlock, ToolUseBlock

    from nerve.agent.streaming import broadcaster

    def _checkout(name: str, branch: str) -> Path:
        (tmp_path / name / ".git").mkdir(parents=True)
        (tmp_path / name / ".git" / "HEAD").write_text(f"ref: refs/heads/{branch}\n")
        return (tmp_path / name).resolve()

    edited, committed, failed = _checkout("a", "main"), _checkout("b", "topic"), _checkout("c", "x")
    entered, nerve_ws = _checkout("e", "worktree-e"), _checkout("ws", "main")
    calls = [
        ("t1", "Edit", {"file_path": str(edited / "f.py")}, "ok", False),
        ("t2", "Bash", {"command": f"git -C {committed} commit -m x"}, "ok", False),
        ("t3", "Edit", {"file_path": str(failed / "f.py")}, "ok", True),
        ("t4", "Read", {"file_path": str(failed / "f.py")}, "ok", False),
        ("t5", "Write", {"file_path": str(nerve_ws / "MEMORY.md")}, "ok", False),
        ("t6", "EnterWorktree", {"name": "e"}, f"Created worktree at: {entered} on branch worktree-e.", False),
    ]
    script = [
        msg
        for tid, name, tool_input, result, is_error in calls
        for msg in (
            AssistantMessage(content=[ToolUseBlock(id=tid, name=name, input=tool_input)], model="claude-test"),
            UserMessage(content=[ToolResultBlock(tool_use_id=tid, content=result, is_error=is_error)]),
        )
    ] + [
        AssistantMessage(content=[TextBlock(text="Done.")], model="claude-test"),
        ResultMessage(
            subtype="success", duration_ms=1, duration_api_ms=1, is_error=False,
            num_turns=1, session_id="native-0", total_cost_usd=0.01,
            usage={"input_tokens": 1},
        ),
    ]
    engine, _ = _sdk_script_engine(tmp_path, db, [(script, False)])
    events: list[dict] = []

    async def _collect(_channel, message):
        if message.get("type") == "session_workspaces":
            events.append(message)

    await broadcaster.register("__global__", "workspaces-test", _collect)
    try:
        await engine.run("s-ws", "go", source="web", channel="web", actor=None)
    finally:
        await broadcaster.unregister("__global__", "workspaces-test")

    rows = (await db.list_session_workspaces(["s-ws"]))["s-ws"]
    assert {(r["toplevel"], r["branch"]) for r in rows} == {
        (str(edited), "main"), (str(committed), "topic"), (str(entered), "worktree-e"),
    }
    assert [[w["path"] for w in e["workspaces"]] for e in events] == [
        [str(edited)], [str(committed), str(edited)], [str(entered), str(committed), str(edited)],
    ]


@pytest.mark.asyncio
async def test_workspace_broadcasts_of_one_session_keep_their_order(tmp_path, db):
    from nerve.agent.streaming import broadcaster

    checkouts = []
    for name in ("a", "b"):
        (tmp_path / name / ".git").mkdir(parents=True)
        (tmp_path / name / ".git" / "HEAD").write_text("ref: refs/heads/main\n")
        checkouts.append((tmp_path / name).resolve())
    engine, _ = _sdk_script_engine(tmp_path, db, [])
    real_list = db.list_session_workspaces
    slowed = False

    async def _first_list_is_slow(ids):
        nonlocal slowed
        rows = await real_list(ids)
        if not slowed:
            slowed = True
            await asyncio.sleep(0.05)
        return rows

    events: list[dict] = []

    async def _collect(_channel, message):
        if message.get("type") == "session_workspaces":
            events.append(message)

    def _edit(tid: str, checkout: Path) -> list[dict]:
        return [{"tool_use_id": tid, "tool": "Edit", "input": {"file_path": str(checkout / "f.py")}}]

    await broadcaster.register("__global__", "workspaces-order", _collect)
    try:
        with patch.object(db, "list_session_workspaces", _first_list_is_slow):
            await asyncio.gather(
                engine._track_workspaces("s-order", "t1", "ok", _edit("t1", checkouts[0])),
                engine._track_workspaces("s-order", "t2", "ok", _edit("t2", checkouts[1])),
            )
    finally:
        await broadcaster.unregister("__global__", "workspaces-order")

    assert [[w["path"] for w in e["workspaces"]] for e in events] == [
        [str(checkouts[0])], [str(checkouts[1]), str(checkouts[0])],
    ]


def _thinking_script(first: list) -> list:
    """Thinking, then ``first`` (the turn's first text or tool call), then
    more thinking and a closing text."""
    from claude_agent_sdk import ThinkingBlock

    def _think(text: str) -> AssistantMessage:
        return AssistantMessage(content=[ThinkingBlock(thinking=text, signature="sig")], model="claude-test")

    return [
        _think("LEADING-1 "),
        _think("LEADING-2"),
        *first,
        _think("AFTER"),
        AssistantMessage(content=[TextBlock(text="Done.")], model="claude-test"),
        ResultMessage(
            subtype="success", duration_ms=1, duration_api_ms=1, is_error=False,
            num_turns=1, session_id="native-0", total_cost_usd=0.01,
            usage={"input_tokens": 1},
        ),
    ]


def _first_tool_call() -> list:
    from claude_agent_sdk import ToolResultBlock, ToolUseBlock

    return [
        AssistantMessage(content=[ToolUseBlock(
            id="toolu_read", name="Read", input={"file_path": "/tmp/notes.md"},
        )], model="claude-test"),
        UserMessage(content=[ToolResultBlock(tool_use_id="toolu_read", content="notes")]),
    ]


_FIRST_TEXT = [AssistantMessage(content=[TextBlock(text="Hello.")], model="claude-test")]


async def _run_with_thinking(tmp_path, db, sid, first, **run_kwargs):
    """Run :func:`_thinking_script`; the stored reply and the thinking sent to the chat."""
    from nerve.agent.streaming import broadcaster

    engine, _backend = _sdk_script_engine(tmp_path, db, [(_thinking_script(first), False)])
    sent = AsyncMock()
    with patch.object(broadcaster, "broadcast_thinking", sent), \
            patch("nerve.agent.engine._maybe_broadcast_file_changed"), \
            patch("nerve.agent.engine._maybe_broadcast_plan_update"):
        await engine.run(sid, "go", source="web", channel="web", actor=None, **run_kwargs)
    (assistant,) = [r for r in await db.get_messages(sid) if r["role"] == "assistant"]
    return assistant, [call.args[1] for call in sent.await_args_list]


@pytest.mark.asyncio
@pytest.mark.parametrize("first, first_type", [(_FIRST_TEXT, "text"), (_first_tool_call(), "tool_call")])
async def test_drop_leading_thinking_drops_only_the_thinking_before_the_first_output(
    tmp_path, db, first, first_type,
):
    """The onboarding conversation's first turn: the thinking before the
    first text or tool call is neither sent to the chat nor stored with the
    reply; the thinking after it is both."""
    assistant, sent = await _run_with_thinking(tmp_path, db, "s-drop", first, drop_leading_thinking=True)
    assert sent == ["AFTER"]
    assert assistant["thinking"] == "AFTER"
    assert [b["type"] for b in assistant["blocks"]] == [first_type, "thinking", "text"]
    assert "LEADING" not in json.dumps(assistant["blocks"])


@pytest.mark.asyncio
@pytest.mark.parametrize("first, first_type", [(_FIRST_TEXT, "text"), (_first_tool_call(), "tool_call")])
async def test_a_normal_turn_sends_and_stores_all_of_its_thinking(tmp_path, db, first, first_type):
    assistant, sent = await _run_with_thinking(tmp_path, db, "s-keep", first)
    assert sent == ["LEADING-1 ", "LEADING-2", "AFTER"]
    assert assistant["thinking"] == "LEADING-1 LEADING-2AFTER"
    assert [b["type"] for b in assistant["blocks"]] == ["thinking", first_type, "thinking", "text"]
    assert assistant["blocks"][0]["content"] == "LEADING-1 LEADING-2"


@pytest.mark.asyncio
async def test_process_agent_event_routes_sidechain_to_registry():
    """Every event carrying parent_tool_use_id (and every SubagentUsage) is
    handed to the agent registry and leaves the turn state untouched."""
    from nerve.agent.agents import AgentRegistry

    engine = AgentEngine.__new__(AgentEngine)
    engine.agents = AgentRegistry.for_tests()
    st = _TurnState()
    sidechain = [
        ev.TextDelta(text="t", parent_tool_use_id="p"),
        ev.ThinkingDelta(text="th", parent_tool_use_id="p"),
        ev.ToolUse(tool_use_id="c1", name="Read", input={}, parent_tool_use_id="p"),
        ev.ToolResult(tool_use_id="c1", content="r", parent_tool_use_id="p"),
        ev.ToolOutputDelta(tool_use_id="c1", content="o", parent_tool_use_id="p"),
        ev.SubagentStarted(
            tool_use_id="c2", subagent_type="x", description="d",
            parent_tool_use_id="p",
        ),
        ev.SubagentUsage(parent_tool_use_id="p", message_id="m", model=None, usage={}),
    ]
    with patch("nerve.agent.engine.broadcaster") as bc:
        for event in sidechain:
            assert await engine._process_agent_event("s1", event, st) is False
        assert not bc.method_calls  # nothing on the session channel
    assert st == _TurnState()  # no blocks, no text, got_content still False
    # Everything landed on the agent the route "p" names (unknown here, so a
    # placeholder record): its transcript and usage.
    (rec,) = engine.agents._sessions["s1"].records.values()
    page = await engine.agents.transcript("s1", rec.id)
    assert [i["kind"] for i in page["items"]] == [
        "text", "thinking", "tool_call", "tool_result",
    ]
    assert rec.spawn_tool_use_id == "p"


# ---------------------------------------------------------------------------
# Sub-agents' tool results keep the shared side effects (file_changed,
# plan_update, MCP usage) through the agent registry, and spawn blocks link
# to their agent records.
# ---------------------------------------------------------------------------


def _sidechain_engine(tmp_path, db) -> AgentEngine:
    ws = tmp_path / "ws-side"
    ws.mkdir(exist_ok=True)
    cfg = NerveConfig.from_dict({"workspace": str(ws), "agent": {"backend": "claude"}})
    return AgentEngine(cfg, db)


async def _sub_tool(engine, sid, name, tool_input, result="ok", *, is_error=False):
    await engine.agents.ingest_sidechain(sid, ev.ToolUse(
        tool_use_id=f"toolu_{name}", name=name, input=tool_input,
        parent_tool_use_id="toolu_agent",
    ))
    await engine.agents.ingest_sidechain(sid, ev.ToolResult(
        tool_use_id=f"toolu_{name}", content=result, is_error=is_error,
        parent_tool_use_id="toolu_agent",
    ))
    await asyncio.sleep(0)  # the broadcasts are scheduled as tasks


@pytest.mark.asyncio
async def test_sidechain_edit_result_emits_file_changed(tmp_path, db):
    engine = _sidechain_engine(tmp_path, db)
    with patch("nerve.agent.engine.broadcaster") as bc:
        bc.broadcast_file_changed = AsyncMock()
        await _sub_tool(engine, "s-fc", "Edit", {"file_path": "/tmp/app.py", "old_string": "a"})
        await asyncio.sleep(0)
    bc.broadcast_file_changed.assert_awaited_once_with(
        "s-fc", path="/tmp/app.py", operation="edit", tool_use_id="toolu_Edit",
    )


@pytest.mark.asyncio
async def test_sidechain_failed_edit_emits_nothing(tmp_path, db):
    engine = _sidechain_engine(tmp_path, db)
    with patch("nerve.agent.engine.broadcaster") as bc:
        bc.broadcast_file_changed = AsyncMock()
        await _sub_tool(engine, "s-fc2", "Edit", {"file_path": "/tmp/app.py"}, is_error=True)
        await asyncio.sleep(0)
    bc.broadcast_file_changed.assert_not_awaited()


@pytest.mark.asyncio
async def test_sidechain_plan_write_emits_plan_update(tmp_path, db):
    engine = _sidechain_engine(tmp_path, db)
    plan = tmp_path / "home" / ".claude" / "plans" / "plan.md"
    plan.parent.mkdir(parents=True)
    plan.write_text("# The plan\n1. Build it")
    with patch("nerve.agent.engine.broadcaster") as bc:
        bc.broadcast_plan_update = AsyncMock()
        bc.broadcast_file_changed = AsyncMock()
        await _sub_tool(engine, "s-plan", "Write", {"file_path": str(plan), "content": "x"})
        await asyncio.sleep(0)
    bc.broadcast_plan_update.assert_awaited_once_with("s-plan", "# The plan\n1. Build it")


@pytest.mark.asyncio
async def test_sidechain_mcp_tool_result_records_usage(tmp_path, db):
    engine = _sidechain_engine(tmp_path, db)
    await db.create_session("s-mcp", source="web", actor=None)
    await _sub_tool(engine, "s-mcp", "mcp__extsrv__lookup", {"q": "x"}, result="boom", is_error=True)
    async with db.db.execute(
        "SELECT server_name, tool_name, session_id, success, error FROM mcp_tool_usage",
    ) as cur:
        rows = [tuple(r) for r in await cur.fetchall()]
    assert rows == [("extsrv", "lookup", "s-mcp", 0, "boom")]


@pytest.mark.asyncio
async def test_spawn_blocks_carry_agent_id_and_records_settle(tmp_path, db):
    from claude_agent_sdk import ToolResultBlock, ToolUseBlock

    script = [
        AssistantMessage(content=[ToolUseBlock(
            id="toolu_agent", name="Agent",
            input={"description": "build-api", "prompt": "Build it", "run_in_background": False},
        )], model="claude-test"),
        UserMessage(
            content=[ToolResultBlock(tool_use_id="toolu_agent", content="Report: done")],
            tool_use_result={
                "status": "completed", "agentId": "a1b2c3d4e5f6a7b8c",
                "content": [{"type": "text", "text": "Report: done"}],
                "totalTokens": 1200, "totalToolUseCount": 3,
            },
        ),
        AssistantMessage(content=[ToolUseBlock(
            id="toolu_read", name="Read", input={"file_path": "/tmp/x"},
        )], model="claude-test"),
        AssistantMessage(content=[TextBlock(text="Built.")], model="claude-test"),
        ResultMessage(
            subtype="success", duration_ms=1, duration_api_ms=1, is_error=False,
            num_turns=1, session_id="native-0", total_cost_usd=0.01,
            usage={"input_tokens": 1},
        ),
    ]
    engine, _backend = _sdk_script_engine(tmp_path, db, [(script, False)])
    await engine.run("s-stamp", "build it", source="web", channel="web", actor=None)

    agent_id = engine.agents.agent_id_for_spawn("s-stamp", "toolu_agent")
    assert agent_id and agent_id.startswith("ag_")
    rows = await db.get_messages("s-stamp")
    (assistant,) = [r for r in rows if r["role"] == "assistant"]
    calls = [b for b in assistant["blocks"] if b["type"] == "tool_call"]
    assert calls[0]["agent_id"] == agent_id  # the spawn links to its record
    assert "agent_id" not in calls[1]  # an ordinary tool call does not
    rec = engine.agents.get("s-stamp", agent_id)
    assert (rec.status, rec.tokens, rec.tool_uses) == ("completed", 1200, 3)
    assert rec.result_text == "Report: done"
    # The client generation is stamped, so the finished agent is resumable.
    assert engine.agents.to_view(rec)["resumable"] is True


@pytest.mark.asyncio
async def test_agent_snapshot_has_every_contract_key(tmp_path, db):
    engine = _sidechain_engine(tmp_path, db)
    snap = await engine.agent_snapshot("s-fresh")
    assert list(snap) == [
        "session_id", "agents", "summary", "capabilities", "foreground", "queue", "steering",
        "generated_at",
    ]
    assert snap["session_id"] == "s-fresh" and snap["agents"] == [] and snap["queue"] == []
    assert snap["steering"] == [] and snap["foreground"] == []
    assert snap["summary"] == {
        "total": 0, "live": 0, "starting": 0, "running": 0, "stopping": 0,
        "completed": 0, "failed": 0, "stopped": 0, "interrupted": 0, "lost": 0,
        "attention": 0, "shells_live": 0, "tokens": 0, "cost_usd": 0.0,
        "oldest_live_started_at": None,
    }
    assert set(snap["capabilities"]) == {
        "stop_task", "transcript", "output", "interrupt_spares_background",
        "steer", "background_task", "quiet_after_minutes",
    }
    assert snap["capabilities"]["quiet_after_minutes"] == 10
    assert snap["generated_at"].endswith("Z")


def test_subagents_config_defaults_and_parsing():
    defaults = AgentConfig().subagents
    assert (
        defaults.per_task_stop_affordance, defaults.progress_summaries,
        defaults.forward_subagent_text, defaults.quiet_after_minutes,
        defaults.lost_grace_seconds, defaults.stop_confirm_seconds,
        defaults.transcript_item_max_bytes,
    ) == (True, True, True, 10, 30, 10, 16384)
    parsed = AgentConfig.from_dict({"subagents": {
        "per_task_stop_affordance": "false", "quiet_after_minutes": "20",
        "transcript_item_max_bytes": 4096,
    }})
    assert parsed.subagents.per_task_stop_affordance is False
    assert parsed.subagents.quiet_after_minutes == 20
    assert parsed.subagents.transcript_item_max_bytes == 4096
    assert parsed.subagents.progress_summaries is True


def test_build_options_forwards_subagent_text(tmp_path):
    ws = tmp_path / "ws-opts"
    ws.mkdir()
    for flag in (True, False):
        cfg = NerveConfig.from_dict({
            "workspace": str(ws),
            "agent": {"subagents": {"forward_subagent_text": flag}},
        })
        backend = ClaudeBackend(SimpleNamespace(
            config=lambda cfg=cfg: cfg,
            registry=SimpleNamespace(),
            tool_ctx_factory=lambda sid: None,
            external_mcp_servers=lambda: [],
            library=lambda: None,
            claude_plugins=lambda: [],
            managed_mcp=False,
        ))
        backend._build_mcp_servers = lambda sid, excluded=frozenset(): {}
        spec = SessionSpec(
            session_id="s-opts", source="web", model="claude-test", effort="high",
            system_prompt="", cwd=str(ws),
        )
        assert backend._build_options(spec).forward_subagent_text is flag


# ---------------------------------------------------------------------------
# Plan files: where the CLI's plan mode writes them, and the plan_update
# broadcast that streams them into the side panel
# ---------------------------------------------------------------------------


def test_plan_files_live_in_the_clis_plans_directory(tmp_path, monkeypatch):
    from nerve.agent.engine import _is_plan_file

    monkeypatch.delenv("CLAUDE_CONFIG_DIR", raising=False)
    assert _is_plan_file("/home/someone/.claude/plans/quiet-blue-river.md")
    assert not _is_plan_file(str(tmp_path / "plans" / "quiet-blue-river.md"))
    assert not _is_plan_file(str(tmp_path / "notes.md")) and not _is_plan_file("")

    # CLAUDE_CONFIG_DIR moves the CLI's config directory, plans included.
    config_dir = tmp_path / "cli-config"
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(config_dir))
    assert _is_plan_file(str(config_dir / "plans" / "quiet-blue-river.md"))
    assert _is_plan_file(str(config_dir / "plans" / "quiet-blue-river-agent-a1b2.md"))
    assert not _is_plan_file(str(config_dir / "plans-old" / "x.md"))
    assert not _is_plan_file(str(config_dir / "settings.json"))
    assert _is_plan_file("/home/someone/.claude/plans/quiet-blue-river.md")


@pytest.mark.asyncio
async def test_a_plan_written_under_a_moved_config_dir_reaches_the_panel(tmp_path, monkeypatch):
    from nerve.agent import engine as engine_module

    config_dir = tmp_path / "cli-config"
    plan = config_dir / "plans" / "quiet-blue-river.md"
    plan.parent.mkdir(parents=True)
    plan.write_text("# Setup proposal — review PRs in org/repo-a\n", encoding="utf-8")
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(config_dir))
    sent = AsyncMock()
    monkeypatch.setattr(engine_module.broadcaster, "broadcast_plan_update", sent)

    log = [{"tool": "Write", "tool_use_id": "tu-1", "input": {"file_path": str(plan)}}]
    engine_module._maybe_broadcast_plan_update("s-plan", "tu-1", log)
    other = [{"tool": "Write", "tool_use_id": "tu-2", "input": {"file_path": str(tmp_path / "x.md")}}]
    engine_module._maybe_broadcast_plan_update("s-plan", "tu-2", other)
    await asyncio.sleep(0)
    sent.assert_awaited_once_with("s-plan", "# Setup proposal — review PRs in org/repo-a\n")

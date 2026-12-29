"""The Antigravity backend without its SDK: config, policy, translation.

The SDK is an optional extra, so these tests use a small stand-in for the
SDK's types and run without it. tests/test_antigravity_harness.py runs the
real binary when the extra is installed.
"""

from __future__ import annotations

import asyncio
import enum
import os
import signal
import subprocess
import sys
import time
import uuid
from types import SimpleNamespace

import pytest

from nerve import notes
from nerve.agent.backends import events as ev
from nerve.agent.backends.antigravity import backend as backend_mod
from nerve.agent.backends.antigravity import pricing, tools
from nerve.agent.backends.antigravity.backend import AntigravityBackend, AntigravityClient
from nerve.agent.backends.antigravity.runtime import LoopThread
from nerve.agent.backends.base import BackendError, SessionSpec
from nerve.config import ConfigError, NerveConfig

# ------------------------------------------------------------------ #
#  A stand-in for google.antigravity.types                             #
# ------------------------------------------------------------------ #


class _StepType(str, enum.Enum):
    TEXT_RESPONSE = "TEXT_RESPONSE"
    TOOL_CALL = "TOOL_CALL"
    SYSTEM_MESSAGE = "SYSTEM_MESSAGE"
    COMPACTION = "COMPACTION"
    THINKING = "THINKING"


class _StepSource(str, enum.Enum):
    SYSTEM = "SYSTEM"
    USER = "USER"
    MODEL = "MODEL"


class _StepTarget(str, enum.Enum):
    USER = "TARGET_USER"
    ENVIRONMENT = "TARGET_ENVIRONMENT"


class _StepStatus(str, enum.Enum):
    ACTIVE = "ACTIVE"
    DONE = "DONE"
    ERROR = "ERROR"


class _HookResult:
    def __init__(self, allow: bool, message: str | None = None):
        self.allow = allow
        self.message = message


class _Cancelled(asyncio.CancelledError):
    pass


class _ExecutionError(Exception):
    pass


FAKE_SDK = SimpleNamespace(types=SimpleNamespace(
    StepType=_StepType, StepSource=_StepSource, StepTarget=_StepTarget,
    StepStatus=_StepStatus, HookResult=_HookResult,
    AntigravityCancelledError=_Cancelled, AntigravityExecutionError=_ExecutionError,
))


@pytest.fixture
def fake_sdk(monkeypatch):
    monkeypatch.setattr(backend_mod, "_sdk", lambda: FAKE_SDK)
    return FAKE_SDK


def _step(**kw):
    base = dict(
        depth=0, parent_trajectory_id="", type=_StepType.TEXT_RESPONSE,
        source=_StepSource.MODEL, target=_StepTarget.USER, status=_StepStatus.ACTIVE,
        content="", content_delta="", thinking_delta="", tool_calls=[], error="",
    )
    base.update(kw)
    return SimpleNamespace(**base)


def _config(tmp_path, **section) -> NerveConfig:
    return NerveConfig.from_dict({
        "workspace": str(tmp_path / "ws"),
        "antigravity": {"home_dir": str(tmp_path / "ag"), **section},
    })


def _backend(tmp_path, *, gateway: bool = False, **section) -> AntigravityBackend:
    cfg = _config(tmp_path, **section)
    return AntigravityBackend(SimpleNamespace(
        config=lambda: cfg,
        gateway_port=lambda: 4242 if gateway else None,
        mint_session_token=(lambda sid: "tok") if gateway else None,
        external_mcp_servers=lambda: [],
        managed_mcp=False,
        library=lambda: None,
    ))


def _spec(tmp_path, **kw) -> SessionSpec:
    base = dict(
        session_id="sess-1", source="web", model="gemini-4-neon", effort="high",
        system_prompt="prompt", cwd=str(tmp_path),
    )
    base.update(kw)
    return SessionSpec(**base)


async def _client(tmp_path, **section) -> AntigravityClient:
    client = AntigravityClient(_backend(tmp_path, **section), _spec(tmp_path))
    client._main_loop = asyncio.get_running_loop()
    client._events = asyncio.Queue()
    return client


async def _drain(client: AntigravityClient) -> list:
    await asyncio.sleep(0)
    out = []
    while not client._events.empty():
        out.append(client._events.get_nowait())
    return out


# ------------------------------------------------------------------ #
#  Config                                                              #
# ------------------------------------------------------------------ #


class TestConfig:
    def test_defaults(self, tmp_path):
        ag = _config(tmp_path).antigravity
        assert ag.model == "gemini-4-neon"
        assert ag.models == ["gemini-4-carbon", "gemini-4-neon", "gemini-4-hydrogen", "gemini-3.8-flash"]
        assert ag.base_url == ""
        # The Gemini API accepts thinking levels up to high.
        assert ag.effort_map["max"] == "high" and ag.effort_map["xhigh"] == "high"
        assert ag.pricing["gemini-4-neon"] == {"input": 3.0, "cached_input": 0.15, "output": 15.0}

    def test_base_url_is_checked_and_trimmed(self, tmp_path):
        ag = _config(tmp_path, base_url="http://127.0.0.1:3128/gemini/").antigravity
        assert ag.base_url == "http://127.0.0.1:3128/gemini"
        with pytest.raises(ConfigError):
            _config(tmp_path, base_url="ftp://example.invalid")

    def test_pricing_and_effort_overrides(self, tmp_path):
        ag = _config(
            tmp_path,
            pricing={"gemini-9": {"input": 1, "cached_input": 0.1, "output": 2}},
            effort_map={"max": "XHIGH"},
            models=[],
        ).antigravity
        assert ag.pricing["gemini-9"] == {"input": 1.0, "cached_input": 0.1, "output": 2.0}
        assert "gemini-4-carbon" in ag.pricing
        assert ag.effort_map["max"] == "xhigh"
        assert ag.models == []

    def test_known_backend(self, tmp_path):
        cfg = NerveConfig.from_dict({"workspace": str(tmp_path), "agent": {"backend": "antigravity"}})
        assert cfg.agent.backend == "antigravity"

    def test_bad_section_fails_only_when_selected(self, tmp_path):
        section = {"effort_map": {"max": "ultra"}}
        NerveConfig.from_dict({"workspace": str(tmp_path), "antigravity": section})
        with pytest.raises(ValueError, match="antigravity.effort_map.max"):
            NerveConfig.from_dict({
                "workspace": str(tmp_path),
                "agent": {"backend": "antigravity"},
                "antigravity": section,
            })

    def test_credentials(self, tmp_path, monkeypatch):
        monkeypatch.delenv("GEMINI_API_KEY", raising=False)
        assert "antigravity.base_url" in _config(tmp_path).antigravity.credentials_problem()
        assert _config(tmp_path, base_url="http://127.0.0.1:1/gemini").antigravity.credentials_problem() is None
        assert _config(tmp_path, api_key="k").antigravity.credentials_problem() is None
        monkeypatch.setenv("GEMINI_API_KEY", "from-env")
        assert _config(tmp_path).antigravity.resolve_api_key() == "from-env"
        vertex = _config(tmp_path, vertex=True).antigravity
        monkeypatch.delenv("GEMINI_API_KEY")
        assert "project" in vertex.credentials_problem()
        assert _config(tmp_path, vertex=True, project="p", location="l").antigravity.credentials_problem() is None


# ------------------------------------------------------------------ #
#  Backend policy                                                      #
# ------------------------------------------------------------------ #


class TestBackend:
    def test_construction_does_not_import_the_sdk(self, tmp_path):
        code = (
            "import sys\n"
            "from types import SimpleNamespace\n"
            "from nerve.agent.backends import build_backends\n"
            "from nerve.config import NerveConfig\n"
            f"cfg = NerveConfig.from_dict({{'workspace': {str(tmp_path)!r}, "
            f"'codex': {{'home_dir': {str(tmp_path / 'codex')!r}}}}})\n"
            "deps = SimpleNamespace(config=lambda: cfg, db=None, registry=None, "
            "tool_ctx_factory=None, external_mcp_servers=lambda: [])\n"
            "backends = build_backends(deps)\n"
            "assert 'antigravity' in backends\n"
            "print('google.antigravity' in sys.modules)\n"
        )
        env = {k: v for k, v in os.environ.items() if not k.startswith("NERVE_")}
        env["HOME"] = str(tmp_path)
        out = subprocess.run(
            [sys.executable, "-c", code], capture_output=True, text=True, env=env, check=True,
        )
        assert out.stdout.strip().splitlines()[-1] == "False"

    def test_capabilities(self):
        from nerve.agent.backends.claude import ClaudeBackend
        from nerve.agent.backends.codex import CodexBackend

        caps = AntigravityBackend.capabilities
        assert caps.supports_fork is False and caps.cost_is_cumulative is False
        assert caps.supports_idle_stream is False and caps.supports_compact is False
        assert ClaudeBackend.capabilities.supports_fork is True
        assert CodexBackend.capabilities.supports_fork is True

    def test_default_model(self, tmp_path):
        backend = _backend(tmp_path, cron_model="gemini-4-hydrogen")
        assert backend.default_model("web") == "gemini-4-neon"
        assert backend.default_model("cron") == "gemini-4-hydrogen"

    def test_builtin_tools_leave_search_out_behind_an_endpoint(self, tmp_path):
        assert "search_web" in _backend(tmp_path, api_key="k").builtin_tools()
        endpoint = _backend(tmp_path, base_url="http://127.0.0.1:1/gemini").builtin_tools()
        assert "search_web" not in endpoint
        assert {"run_command", "view_file", "create_file", "edit_file"} <= set(endpoint)

    def test_builtin_tools_leave_search_out_of_workflow_runs(self, tmp_path):
        backend = _backend(tmp_path, api_key="k")
        run_tools = backend.builtin_tools(_spec(tmp_path, source="workflow"))
        assert "search_web" not in run_tools
        assert {"run_command", "view_file", "create_file", "edit_file", "read_url_content"} <= set(run_tools)
        assert "search_web" in backend.builtin_tools(_spec(tmp_path, source="web"))
        assert "search_web" in backend.builtin_tools()

    def test_agent_config_of_a_workflow_run_has_no_search(self, tmp_path):
        pytest.importorskip("google.antigravity")
        backend = _backend(tmp_path, api_key="k")

        def enabled(source: str) -> set[str]:
            config = backend.agent_config(
                _spec(tmp_path, source=source), "gemini-4-neon", [], "c" * 32, resume=False,
            )
            return {str(getattr(t, "value", t)) for t in config.capabilities.enabled_tools}

        assert "search_web" not in enabled("workflow")
        assert "search_web" in enabled("web")

    def test_engine_get_live_turn_cost(self):
        from nerve.agent.engine import AgentEngine

        def live(client) -> float:
            engine = SimpleNamespace(sessions=SimpleNamespace(get_client=lambda sid: client))
            return AgentEngine.get_live_turn_cost(engine, "sess-1")

        def raises():
            raise RuntimeError("gone")

        assert live(SimpleNamespace(live_turn_cost=lambda: 0.42)) == pytest.approx(0.42)
        assert live(None) == 0.0
        assert live(SimpleNamespace()) == 0.0  # a Claude or Codex client
        assert live(SimpleNamespace(live_turn_cost=raises)) == 0.0
        for bad in (float("nan"), float("inf"), -1.0):
            assert live(SimpleNamespace(live_turn_cost=lambda bad=bad: bad)) == 0.0

    def test_validate_resume_target(self, tmp_path):
        backend = _backend(tmp_path)
        assert not backend.validate_resume_target("abc123", "")
        backend.save_dir().mkdir(parents=True)
        (backend.save_dir() / "abc123.db").write_bytes(b"")
        assert backend.validate_resume_target("abc123", "")
        assert not backend.validate_resume_target("../abc123", "")
        assert not backend.validate_resume_target("", "")

    def test_excluded_tools_without_nerve_tools(self, tmp_path):
        from nerve.skills.library_proposals import LIBRARY_TOOLS

        from nerve.agent.backends.base import config_excluded_tools

        assert LIBRARY_TOOLS <= _backend(tmp_path).excluded_tools()
        served = _backend(tmp_path, gateway=True)
        assert served.excluded_tools() == config_excluded_tools(served.config, None)

    def test_harness_env_blanks_the_key_variables(self, tmp_path):
        env = _backend(tmp_path, api_key_env="MY_KEY").harness_env()
        assert env == {
            "GEMINI_API_KEY": "", "GOOGLE_API_KEY": "", "GOOGLE_GEMINI_BASE_URL": "", "MY_KEY": "",
        }
        marked = _backend(tmp_path).harness_env("m" * 32)
        assert marked[backend_mod.HARNESS_MARKER_ENV] == "m" * 32

    def test_vertex_with_a_project_ignores_the_key_variable(self, tmp_path, monkeypatch):
        monkeypatch.setattr(backend_mod, "_sdk", lambda: SimpleNamespace(types=SimpleNamespace(
            ThinkingLevel=str, GeminiModelOptions=lambda **kw: kw,
            VertexEndpoint=lambda **kw: ("vertex", kw),
            GeminiAPIEndpoint=lambda **kw: ("gemini", kw),
        )))
        monkeypatch.setenv("GEMINI_API_KEY", "gemini-key")
        spec = _spec(tmp_path)
        kind, kw = _backend(tmp_path, vertex=True, project="p", location="l").endpoint(spec)
        assert kind == "vertex" and (kw["project"], kw["location"]) == ("p", "l")
        assert "api_key" not in kw
        # Without a project and a location, the key selects express mode.
        kind, kw = _backend(tmp_path, vertex=True).endpoint(spec)
        assert kind == "vertex" and kw["api_key"] == "gemini-key"

    @pytest.mark.asyncio
    async def test_preflight_without_the_sdk(self, tmp_path, monkeypatch):
        monkeypatch.setattr(backend_mod, "sdk_installed", lambda: False)
        result = await _backend(tmp_path).preflight(force=True)
        assert result["available"] is False and result["installed"] is False
        assert "uv sync --extra antigravity" in result["reason"]
        assert result["models"][0] == "gemini-4-carbon"

    @pytest.mark.asyncio
    async def test_preflight_offers_only_listed_models(self, tmp_path, monkeypatch):
        harness = tmp_path / "localharness"
        harness.write_bytes(b"")
        monkeypatch.setattr(backend_mod, "sdk_installed", lambda: True)
        monkeypatch.setattr(backend_mod, "_harness_path", lambda: harness)
        backend = _backend(tmp_path, base_url="http://127.0.0.1:1/gemini")
        listed = ["gemini-4-hydrogen", "gemini-9"]

        async def _list():
            return listed, None

        monkeypatch.setattr(backend, "_list_endpoint_models", _list)
        result = await backend.preflight(force=True)
        assert result["available"] is False
        assert "'gemini-4-neon' is not listed" in result["reason"]
        assert result["models"] == ["gemini-4-hydrogen"]
        listed = ["gemini-4-neon", "gemini-9"]
        ok = await backend.preflight(force=True)
        assert ok["available"] is True and ok["models"] == ["gemini-4-neon"]

    @pytest.mark.asyncio
    async def test_preflight_names_a_missing_credential(self, tmp_path, monkeypatch):
        monkeypatch.delenv("GEMINI_API_KEY", raising=False)
        harness = tmp_path / "localharness"
        harness.write_bytes(b"")
        monkeypatch.setattr(backend_mod, "sdk_installed", lambda: True)
        monkeypatch.setattr(backend_mod, "_harness_path", lambda: harness)
        result = await _backend(tmp_path).preflight(force=True)
        assert result["available"] is False
        assert "antigravity.base_url" in result["reason"]
        ok = await _backend(tmp_path, api_key="k").preflight(force=True)
        assert ok["available"] is True and ok["endpoint"] == "gemini_api"

    @pytest.mark.asyncio
    async def test_create_client_without_the_sdk(self, tmp_path, monkeypatch):
        def _missing():
            raise BackendError(backend_mod.INSTALL_HINT)

        monkeypatch.setattr(backend_mod, "_sdk", _missing)
        with pytest.raises(BackendError, match="extra"):
            await _backend(tmp_path, api_key="k").create_client(_spec(tmp_path))

    @pytest.mark.asyncio
    async def test_create_client_refuses_a_fork(self, tmp_path, fake_sdk):
        with pytest.raises(BackendError, match="cannot be forked"):
            await _backend(tmp_path, api_key="k").create_client(
                _spec(tmp_path, resume_native_id="abc", fork=True),
            )

    @pytest.mark.asyncio
    async def test_validate_model(self, tmp_path, monkeypatch):
        backend = _backend(tmp_path, api_key="k")
        await backend.validate_model("gemini-4-hydrogen")

        async def _preflight(force=False):
            return {"available": True, "catalog_models": ["gemini-5-test"]}

        monkeypatch.setattr(backend, "preflight", _preflight)
        await backend.validate_model("gemini-5-test")
        with pytest.raises(BackendError, match="not available"):
            await backend.validate_model("claude-opus-5")


# ------------------------------------------------------------------ #
#  Tool vocabulary                                                     #
# ------------------------------------------------------------------ #


class TestTools:
    def test_builtins_in_both_spellings(self):
        assert tools.nerve_tool("run_command", None, {"CommandLine": "ls", "Cwd": "/w"}) == (
            "Bash", {"command": "ls", "cwd": "/w"},
        )
        assert tools.nerve_tool("run_command", None, {"command_line": "ls"})[1]["command"] == "ls"
        name, inp = tools.nerve_tool("write_to_file", None, {
            "TargetFile": "/a/b.txt", "CodeContent": "x", "Overwrite": True,
        })
        assert name == "Write" and inp["file_path"] == "/a/b.txt" and inp["content"] == "x"
        assert inp["native_Overwrite"] is True
        name, inp = tools.nerve_tool("create_file", None, {"file_path": "file:///a/c.txt"})
        assert name == "Write" and inp["file_path"] == "/a/c.txt"
        name, inp = tools.nerve_tool("replace_file_content", None, {
            "TargetFile": "/a/b.txt", "TargetContent": "old", "ReplacementContent": "new",
        })
        assert (name, inp["file_path"], inp["old_string"], inp["new_string"]) == (
            "Edit", "/a/b.txt", "old", "new",
        )
        name, inp = tools.nerve_tool("view_file", None, {
            "AbsolutePath": "/a/b.txt", "StartLine": 10, "EndLine": 19,
        })
        assert (name, inp["file_path"], inp["offset"], inp["limit"]) == ("Read", "/a/b.txt", 10, 10)
        assert tools.nerve_tool("search_web", None, {"query": "q"}) == ("WebSearch", {"query": "q"})
        assert tools.nerve_tool("read_url_content", None, {"Url": "https://x"}) == (
            "WebFetch", {"url": "https://x"},
        )

    def test_multi_replace_is_an_edit(self):
        chunks = [
            {"TargetContent": "a", "ReplacementContent": "b"},
            {"TargetContent": "c", "ReplacementContent": "d"},
        ]
        name, inp = tools.nerve_tool("multi_replace_file_content", None, {
            "TargetFile": "/a/b.txt", "ReplacementChunks": chunks,
        })
        assert (name, inp["file_path"], inp["old_string"], inp["new_string"]) == (
            "Edit", "/a/b.txt", "a", "b",
        )
        assert inp["native_ReplacementChunks"] == chunks

    def test_written_path_of_an_unmapped_tool(self):
        assert tools.written_path("patch_file", None, {"TargetFile": "file:///ws/x"}) == "/ws/x"
        assert tools.written_path("export", None, {"output_path": "/ws/y"}) == "/ws/y"
        # A mapped tool takes the Write and Edit checks; an MCP tool is not a file write.
        assert tools.written_path("write_to_file", None, {"TargetFile": "/ws/x"}) is None
        assert tools.written_path("save", "nerve", {"TargetFile": "/ws/x"}) is None
        assert tools.written_path("view_file", None, {"AbsolutePath": "/ws/x"}) is None

    def test_mcp_and_unknown_tools(self):
        assert tools.nerve_tool("notify", "nerve", {"text": "hi"}) == ("mcp__nerve__notify", {"text": "hi"})
        assert tools.nerve_tool("manage_task", None, {"Action": "list"}) == (
            "manage_task", {"Action": "list"},
        )

    def test_result_text(self):
        assert tools.result_text(None) == ""
        assert tools.result_text("out") == "out"
        assert tools.result_text({"a": 1}) == '{"a": 1}'

        class _Model:
            def model_dump(self, mode="python"):
                return {"output": "combined"}

        assert tools.result_text(_Model()) == "combined"


# ------------------------------------------------------------------ #
#  Usage and cost                                                      #
# ------------------------------------------------------------------ #


class TestPricing:
    def test_delta_and_normalize(self):
        before = pricing.usage_counts({"prompt_token_count": 100, "total_token_count": 110})
        after = pricing.usage_counts({
            "prompt_token_count": 400, "cached_content_token_count": 120,
            "candidates_token_count": 30, "thoughts_token_count": 20, "total_token_count": 560,
        })
        usage = pricing.normalize(pricing.usage_delta(before, after))
        assert (usage.input_tokens, usage.cache_read_tokens, usage.output_tokens) == (180, 120, 50)
        assert usage.to_anthropic_shape()["input_tokens"] == 180

    def test_no_tokens_no_usage(self):
        zero = pricing.usage_counts(None)
        assert pricing.normalize(pricing.usage_delta(zero, zero)) is None

    def test_a_reset_counts_from_zero(self):
        delta = pricing.usage_delta({"prompt_token_count": 500}, {"prompt_token_count": 40})
        assert delta["prompt_token_count"] == 40

    def test_cost(self, tmp_path):
        table = _config(tmp_path).antigravity.pricing
        usage = ev.NormalizedUsage(input_tokens=1_000_000, output_tokens=1_000_000, cache_read_tokens=1_000_000)
        assert pricing.turn_cost("gemini-4-neon", usage, table) == pytest.approx(3.0 + 15.0 + 0.15)
        assert pricing.turn_cost("gemini-unknown", usage, table) is None


# ------------------------------------------------------------------ #
#  Step and hook translation                                           #
# ------------------------------------------------------------------ #


@pytest.mark.asyncio
class TestTranslation:
    async def test_steps(self, tmp_path, fake_sdk):
        client = await _client(tmp_path)
        client._on_step(_step(source=_StepSource.USER, content_delta="the prompt"))
        client._on_step(_step(type=_StepType.THINKING, thinking_delta="hmm"))
        client._on_step(_step(content_delta="Hello"))
        client._on_step(_step(type=_StepType.TOOL_CALL, content_delta="Tool execution", tool_calls=[
            SimpleNamespace(name="run_command", args={"command_line": "false", "exit_code": 1}),
        ]))
        client._on_step(_step(depth=1, content_delta="sub-agent text"))
        client._on_step(_step(
            source=_StepSource.SYSTEM, status=_StepStatus.ERROR, error="invalid tool call",
        ))
        events = await _drain(client)
        assert [type(e).__name__ for e in events] == ["ThinkingDelta", "TextDelta", "SystemEvent"]
        assert events[1].text == "Hello"
        assert events[2].subtype == "antigravity_error"
        assert client._exit_codes == {"false": 1}
        assert client._last_error == "invalid tool call"

    async def test_tool_hooks_pair_by_call_id(self, tmp_path, fake_sdk, monkeypatch):
        client = await _client(tmp_path)
        call = SimpleNamespace(id="call-1", step_id="t:2", name="run_command", server_name=None,
                               args={"CommandLine": "false"})
        decision = await client._pre_tool(call)
        assert decision.allow is True
        client._exit_codes["false"] = 1
        await client._post_tool(SimpleNamespace(id="call-1", step_id="t:2", result="", error=None))
        await client._post_tool(SimpleNamespace(id="call-1", step_id="t:2", result="again", error=None))
        events = await _drain(client)
        assert [type(e).__name__ for e in events] == ["ToolUse", "ToolResult"]
        assert events[0].tool_use_id == events[1].tool_use_id == "call-1"
        assert events[1].is_error and events[1].content == "(exit code 1)"

    async def test_command_result_waits_for_its_exit_code(self, tmp_path, fake_sdk):
        """The post-tool hook can come before the step with the exit code."""
        client = await _client(tmp_path)
        await client._pre_tool(SimpleNamespace(id="c5", step_id=None, name="run_command", server_name=None,
                                               args={"CommandLine": "exit 3"}))
        late_step = _step(type=_StepType.TOOL_CALL, status=_StepStatus.DONE, tool_calls=[
            SimpleNamespace(name="run_command", args={"command_line": "exit 3", "exit_code": 3}),
        ])
        asyncio.get_running_loop().call_later(0.05, client._on_step, late_step)
        await client._post_tool(SimpleNamespace(id="c5", step_id=None, result="", error=None))
        result = (await _drain(client))[-1]
        assert result.is_error and result.content == "(exit code 3)"

    async def test_command_without_a_step_keeps_its_output(self, tmp_path, fake_sdk, monkeypatch):
        monkeypatch.setattr(backend_mod, "_EXIT_CODE_WAIT_SECONDS", 0.05)
        client = await _client(tmp_path)
        await client._pre_tool(SimpleNamespace(id="c6", step_id=None, name="run_command", server_name=None,
                                               args={"CommandLine": "true"}))
        await client._post_tool(SimpleNamespace(id="c6", step_id=None, result="out", error=None))
        result = (await _drain(client))[-1]
        assert result.content == "out" and not result.is_error

    async def test_tool_error_hook(self, tmp_path, fake_sdk):
        client = await _client(tmp_path)
        await client._pre_tool(SimpleNamespace(id="c2", step_id=None, name="notify", server_name="nerve", args={}))
        client._tool_error(SimpleNamespace(call_id="c2", step_id=None, __str__=None))
        events = await _drain(client)
        assert events[0].name == "mcp__nerve__notify"
        assert events[1].is_error

    async def test_lockdown_denies_a_write(self, tmp_path, fake_sdk, monkeypatch):
        import nerve.agent.backends.claude as claude_mod

        seen = []
        monkeypatch.setattr(
            claude_mod, "lockdown_denial",
            lambda name, inp: seen.append((name, inp["file_path"])) or "refused: reviewed config",
        )
        client = await _client(tmp_path)
        decision = await client._pre_tool(SimpleNamespace(
            id="c3", step_id=None, name="write_to_file", server_name=None,
            args={"TargetFile": "/ws/config/x.yaml", "CodeContent": "x"},
        ))
        assert decision.allow is False and decision.message == "refused: reviewed config"
        assert seen == [("Write", "/ws/config/x.yaml")]
        events = await _drain(client)
        assert [type(e).__name__ for e in events] == ["ToolUse", "ToolResult"]
        assert events[1].is_error
        # A late post hook of the denied call adds nothing.
        await client._post_tool(SimpleNamespace(id="c3", step_id=None, result="x", error=None))
        assert await _drain(client) == []

    async def test_lockdown_sees_a_write_of_an_unmapped_tool(self, tmp_path, fake_sdk, monkeypatch):
        import nerve.agent.backends.claude as claude_mod

        seen = []

        def _denial(name, inp):
            seen.append((name, inp.get("file_path")))
            return "refused: reviewed config" if name == "Write" else None

        monkeypatch.setattr(claude_mod, "lockdown_denial", _denial)
        client = await _client(tmp_path)
        decision = await client._pre_tool(SimpleNamespace(
            id="c7", step_id=None, name="patch_file", server_name=None,
            args={"TargetFile": "/ws/config/x.yaml"},
        ))
        assert decision.allow is False
        assert seen == [("patch_file", None), ("Write", "/ws/config/x.yaml")]

    async def test_open_calls_get_a_result_at_turn_end(self, tmp_path, fake_sdk):
        client = await _client(tmp_path)
        await client._pre_tool(SimpleNamespace(id="c4", step_id=None, name="run_command", server_name=None,
                                               args={"CommandLine": "sleep 100"}))
        now = time.monotonic()
        assert client._tools_running(now) is True
        # Past antigravity.tool_timeout_sec the call no longer holds the turn.
        assert client._tools_running(now + 3601) is False
        client._close_open_calls("interrupted")
        events = await _drain(client)
        assert events[-1].content == "(interrupted)" and events[-1].is_error
        assert client._tools_running(now) is False

    async def test_turn_completed(self, tmp_path, fake_sdk):
        client = await _client(tmp_path)
        client._native_id = "conv-1"
        client._turn_started = 0.0
        client._usage_before = pricing.usage_counts({"prompt_token_count": 1000, "total_token_count": 1000})
        client._usage_seen = pricing.usage_counts({
            "prompt_token_count": 3000, "cached_content_token_count": 1000,
            "candidates_token_count": 100, "total_token_count": 3100,
        })
        client._model_calls = 2
        client._context_tokens = 1200
        done = client._turn_completed("completed", None)
        assert done.native_session_id == "conv-1" and done.num_turns == 2 and done.context_tokens == 1200
        assert (done.usage.input_tokens, done.usage.cache_read_tokens, done.usage.output_tokens) == (1000, 1000, 100)
        assert done.total_cost_usd == pytest.approx((1000 * 3.0 + 1000 * 0.15 + 100 * 15.0) / 1e6)
        assert done.cost_basis == "api_billed"
        client._last_error = "quota"
        assert client._turn_completed("failed", None).error == "quota"
        client.model = "gemini-unknown"
        unpriced = client._turn_completed("completed", None)
        assert unpriced.total_cost_usd is None and unpriced.cost_basis == "unknown"

    async def test_live_turn_cost(self, tmp_path, fake_sdk):
        client = await _client(tmp_path)
        usage = {"prompt_token_count": 1000, "total_token_count": 1000}
        client._agent = SimpleNamespace(conversation=SimpleNamespace(total_usage=usage))
        client._usage_before = pricing.usage_counts(usage)
        client._usage_seen = dict(client._usage_before)
        assert client.live_turn_cost() == 0.0

        def grow(**counts) -> float:
            client._agent.conversation.total_usage = counts
            client._sample_usage()
            delta = pricing.usage_delta(client._usage_before, pricing.usage_counts(counts))
            return pricing.turn_cost(client.model, pricing.normalize(delta), client._backend.ag.pricing)

        first = grow(prompt_token_count=3000, cached_content_token_count=1000,
                     candidates_token_count=100, total_token_count=3100)
        assert first == pytest.approx((1000 * 3.0 + 1000 * 0.15 + 100 * 15.0) / 1e6)
        assert client.live_turn_cost() == pytest.approx(first)
        # The figure covers the whole open turn, not the last model call.
        second = grow(prompt_token_count=6000, cached_content_token_count=2000,
                      candidates_token_count=300, thoughts_token_count=50, total_token_count=6350)
        assert second > first
        assert client.live_turn_cost() == pytest.approx(second)

        done = client._turn_completed("completed", None)
        assert done.total_cost_usd == pytest.approx(second)
        assert client.live_turn_cost() == 0.0

        client.model = "gemini-unknown"
        grow(prompt_token_count=9000, total_token_count=9000)
        assert client.live_turn_cost() == 0.0

    async def test_content_with_attachments(self, tmp_path, monkeypatch):
        made = []

        class _Media:
            def __init__(self, kind, data, mime_type):
                made.append((kind, data, mime_type))

        monkeypatch.setattr(backend_mod, "_sdk", lambda: SimpleNamespace(types=SimpleNamespace(
            Image=lambda data, mime_type: _Media("image", data, mime_type),
            Document=lambda data, mime_type: _Media("document", data, mime_type),
        )))
        pdf = tmp_path / "a.pdf"
        pdf.write_bytes(b"%PDF-1.4")
        png = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg=="
        client = await _client(tmp_path)
        content = client._content(SimpleNamespace(
            text="look",
            images=[{"media_type": "image/png", "data": png}],
            documents=[{"path": str(pdf)}, {"type": "text_file", "filename": "n.txt", "content": "notes"}],
        ))
        assert isinstance(content, list) and len(content) == 3
        assert content[0].startswith("look") and "--- Attached: n.txt ---\nnotes" in content[0]
        assert [m[0] for m in made] == ["image", "document"]
        assert made[1] == ("document", b"%PDF-1.4", "application/pdf")
        assert client._content(SimpleNamespace(text="plain", images=None, documents=None)) == "plain"


# ------------------------------------------------------------------ #
#  A harness that a failed start or teardown leaves behind             #
# ------------------------------------------------------------------ #


class TestReaper:
    @pytest.mark.skipif(not os.path.isdir("/proc/self"), reason="needs /proc")
    def test_kill_marked_processes(self):
        marker = uuid.uuid4().hex
        sleeper = [sys.executable, "-c", "import time; time.sleep(60)"]
        marked = subprocess.Popen(sleeper, env={**os.environ, backend_mod.HARNESS_MARKER_ENV: marker})
        other = subprocess.Popen(sleeper)
        try:
            assert backend_mod._kill_marked_processes(marker) == 1
            assert marked.wait(timeout=10) == -signal.SIGKILL
            assert other.poll() is None
            assert backend_mod._kill_marked_processes("") == 0
        finally:
            for proc in (marked, other):
                proc.kill()
                proc.wait(timeout=10)

    @pytest.fixture
    def reaped(self, monkeypatch):
        markers: list[str] = []
        monkeypatch.setattr(
            backend_mod, "_kill_marked_processes", lambda marker: markers.append(marker) or 1,
        )
        return markers

    @pytest.mark.asyncio
    async def test_a_failed_start_reaps(self, tmp_path, monkeypatch, reaped):
        client = AntigravityClient(_backend(tmp_path, api_key="k"), _spec(tmp_path))

        async def _timed_out(resume_id, conversation_id):
            raise TimeoutError

        monkeypatch.setattr(client, "_start_harness", _timed_out)
        with pytest.raises(TimeoutError):
            await client.connect()
        assert reaped == [client._marker]
        # The teardown finishes, so it does not reap again.
        await client.disconnect()
        assert reaped == [client._marker]

    @pytest.mark.asyncio
    async def test_a_teardown_that_does_not_finish_reaps(self, tmp_path, monkeypatch, reaped):
        monkeypatch.setattr(backend_mod, "_DISCONNECT_TIMEOUT_SECONDS", 0.05)
        client = AntigravityClient(_backend(tmp_path, api_key="k"), _spec(tmp_path))
        client._thread = LoopThread("antigravity-test")

        async def _hangs():
            await asyncio.sleep(30)

        monkeypatch.setattr(client, "_stop", _hangs)
        await client.disconnect()
        assert reaped == [client._marker]
        assert not client._thread.is_alive()


# ------------------------------------------------------------------ #
#  Engine                                                              #
# ------------------------------------------------------------------ #


@pytest.mark.asyncio
async def test_engine_refuses_to_fork_an_antigravity_chat(tmp_path, db):
    from nerve.agent.engine import AgentEngine

    cfg = NerveConfig.from_dict({
        "workspace": str(tmp_path / "ws"),
        "codex": {"home_dir": str(tmp_path / "codex")},
        "antigravity": {"home_dir": str(tmp_path / "ag")},
    })
    engine = AgentEngine(cfg, db)
    assert engine.sessions.backend_models["antigravity"] == "gemini-4-neon"
    await db.create_session("ag-chat", title="t", source="web", backend="antigravity", actor=None)
    with pytest.raises(ValueError, match="cannot be forked"):
        await engine.fork_session("ag-chat", actor=None)


def test_the_retry_note_counts_the_servers_that_it_cannot_name():
    assert backend_mod._continue_note(set()) == notes.note("retry")
    assert backend_mod._continue_note({"b", "a/x"}) == notes.note(
        "retry", "servers not loaded: a x, b",
    )
    names = {f"server-{n:02}-{'x' * 30}" for n in range(12)}
    line = backend_mod._continue_note(names)
    assert notes.is_note(line)
    first, second, third, *_ = sorted(names)
    assert line == notes.note(
        "retry", f"servers not loaded: {first}, {second}, {third}, 9 more",
    )

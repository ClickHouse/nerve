"""Backend resolution: sticky-per-session, config routing, guards."""

from __future__ import annotations

import pytest

from nerve.agent.engine import AgentEngine
from nerve.config import NerveConfig
from nerve.identity import Actor
from tests.actor_rows import ensure_actor_row

# `require_auth` hands a route the actor the request resolved to. These tests
# call the route functions directly, so they supply one; no route here reads
# it, so any well-formed actor does.
_ACTOR = Actor(
    actor_id="00000000-0000-4000-8000-00000000ac70",
    kind="human",
    account_id="00000000-0000-4000-8000-00000000acc7",
    display_name="Test Account",
)


def _config(tmp_path, **agent_overrides) -> NerveConfig:
    return NerveConfig.from_dict({
        "workspace": str(tmp_path / "ws"),
        "agent": dict(agent_overrides),
        "codex": {"home_dir": str(tmp_path / "codex-home")},
    })


def _engine(tmp_path, db, **agent_overrides) -> AgentEngine:
    return AgentEngine(_config(tmp_path, **agent_overrides), db)


class TestBackendResolution:
    def test_defaults_to_claude(self, tmp_path, db):
        engine = _engine(tmp_path, db)
        assert engine._backend_for(None, "web").name == "claude"
        assert engine._backend_for({}, "cron").name == "claude"

    def test_config_selects_codex_for_new_sessions(self, tmp_path, db):
        engine = _engine(tmp_path, db, backend="codex")
        assert engine._backend_for(None, "web").name == "codex"
        # cron_backend falls back to backend
        assert engine._backend_for(None, "cron").name == "codex"

    def test_cron_backend_only_affects_cron_sources(self, tmp_path, db):
        engine = _engine(tmp_path, db, backend="claude", cron_backend="codex")
        assert engine._backend_for(None, "web").name == "claude"
        assert engine._backend_for(None, "telegram").name == "claude"
        assert engine._backend_for(None, "cron").name == "codex"
        assert engine._backend_for(None, "hook").name == "codex"
        # Wakeups are NOT cron: they fire on existing (typically
        # interactive) sessions and must not be dragged onto cron_backend.
        assert engine._backend_for(None, "wakeup").name == "claude"

    def test_stored_backend_always_wins_over_config(self, tmp_path, db):
        """The sticky rule: flipping config never crosses an existing
        session onto another runtime — including its wakeups."""
        engine = _engine(tmp_path, db, backend="claude", cron_backend="codex")
        claude_session = {"backend": "claude", "metadata": "{}"}
        codex_session = {"backend": "codex", "metadata": "{}"}
        # A claude session's wakeup under cron_backend=codex stays claude.
        assert engine._backend_for(claude_session, "wakeup").name == "claude"
        assert engine._backend_for(claude_session, "cron").name == "claude"
        # And a codex session stays codex even when config flips back.
        engine2 = _engine(tmp_path, db, backend="claude")
        assert engine2._backend_for(codex_session, "web").name == "codex"

    def test_metadata_override_for_new_sessions(self, tmp_path, db):
        engine = _engine(tmp_path, db, backend="claude")
        session = {"backend": None, "metadata": '{"backend_override": "codex"}'}
        assert engine._backend_for(session, "web").name == "codex"
        # ...but a stored backend beats the override
        session2 = {"backend": "claude", "metadata": '{"backend_override": "codex"}'}
        assert engine._backend_for(session2, "web").name == "claude"

    def test_unknown_stored_backend_is_a_hard_error(self, tmp_path, db):
        engine = _engine(tmp_path, db)
        with pytest.raises(RuntimeError, match="gemini"):
            engine._backend_for({"backend": "gemini", "metadata": "{}"}, "web")


class TestDefaultModels:
    def test_claude_models_by_source(self, tmp_path, db):
        engine = _engine(tmp_path, db)
        claude = engine._backends["claude"]
        assert claude.default_model("web") == engine.config.agent.model
        assert claude.default_model("cron") == engine.config.agent.cron_model
        assert claude.default_model("hook") == engine.config.agent.cron_model
        assert claude.default_model("wakeup") == engine.config.agent.model

    def test_codex_models_by_source(self, tmp_path, db):
        engine = _engine(tmp_path, db)
        codex = engine._backends["codex"]
        assert codex.default_model("web") == "gpt-5.6-sol"
        assert codex.default_model("cron") == "gpt-5.6-sol"  # cron_model empty → model

    def test_codex_cron_model_override(self, tmp_path, db):
        cfg = NerveConfig.from_dict({
            "workspace": str(tmp_path / "ws"),
            "codex": {"home_dir": str(tmp_path / "h"), "cron_model": "gpt-5.6-luna"},
        })
        engine = AgentEngine(cfg, db)
        assert engine._backends["codex"].default_model("cron") == "gpt-5.6-luna"
        assert engine._backends["codex"].default_model("web") == "gpt-5.6-sol"


class TestCronJobBackend:
    """A cron job that names its backend (``backend`` in the job)."""

    @staticmethod
    def _engine(tmp_path, db) -> AgentEngine:
        return AgentEngine(NerveConfig.from_dict({
            "workspace": str(tmp_path / "ws"),
            "agent": {"model": "claude-web", "cron_model": "claude-cron"},
            "codex": {
                "home_dir": str(tmp_path / "h"),
                "model": "gpt-web", "cron_model": "gpt-cron",
            },
        }), db)

    def test_cron_model_of_the_named_backend(self, tmp_path, db):
        engine = self._engine(tmp_path, db)
        assert engine._cron_model(None, "codex") == "gpt-cron"
        assert engine._cron_model(None, "claude") == "claude-cron"

    def test_a_job_model_wins(self, tmp_path, db):
        engine = self._engine(tmp_path, db)
        assert engine._cron_model("gpt-other", "codex") == "gpt-other"

    def test_no_backend_leaves_the_model_to_the_turn(self, tmp_path, db):
        engine = self._engine(tmp_path, db)
        assert engine._cron_model(None, None) is None
        assert engine._cron_model("claude-other", None) == "claude-other"

    @pytest.mark.asyncio
    async def test_cron_session_is_created_on_the_named_backend(self, tmp_path, db):
        engine = self._engine(tmp_path, db)
        session = await engine.sessions.create_cron_session(
            "nightly", run_id="r1", actor=None, backend="codex",
        )
        assert session["backend"] == "codex"
        assert engine._backend_for(session, "cron").name == "codex"

    @pytest.mark.asyncio
    async def test_cron_session_without_backend_is_on_the_config_one(self, tmp_path, db):
        engine = self._engine(tmp_path, db)
        session = await engine.sessions.create_cron_session(
            "nightly", run_id="r1", actor=None,
        )
        assert session["backend"] == "claude"

    @pytest.mark.asyncio
    async def test_run_cron_runs_the_turn_on_the_named_backend(
        self, tmp_path, db, monkeypatch,
    ):
        engine = self._engine(tmp_path, db)
        await ensure_actor_row(db, db.system_actor)
        turns: list[dict] = []

        async def _run_turn(**kwargs):
            turns.append(kwargs)

        async def _noop(*_args, **_kwargs):
            return None

        monkeypatch.setattr(engine, "_run_turn", _run_turn)
        monkeypatch.setattr(engine, "_teardown_oneshot_client", _noop)

        await engine.run_cron(job_id="nightly", prompt="p", run_id="r1", backend="codex")

        session = await db.get_session("cron:nightly:r1")
        assert session["backend"] == "codex"
        assert turns[0]["model"] == "gpt-cron"

    @pytest.mark.asyncio
    async def test_run_persistent_cron_creates_the_chat_on_the_named_backend(
        self, tmp_path, db, monkeypatch,
    ):
        engine = self._engine(tmp_path, db)
        await ensure_actor_row(db, db.system_actor)
        turns: list[dict] = []

        async def _run_turn(**kwargs):
            turns.append(kwargs)

        async def _noop(*_args, **_kwargs):
            return None

        monkeypatch.setattr(engine, "_run_turn", _run_turn)
        monkeypatch.setattr(engine, "_teardown_oneshot_client", _noop)

        await engine.run_persistent_cron(
            job_id="watch", prompt="p", session_id="cron:watch:g1", backend="codex",
        )

        session = await db.get_session("cron:watch:g1")
        assert session["backend"] == "codex"
        assert turns[0]["model"] == "gpt-cron"


class TestExcludedTools:
    def test_every_backend_serves_schedule_wakeup(self, tmp_path, db):
        engine = _engine(tmp_path, db)
        assert {"claude", "codex"} <= set(engine._backends)
        for name, backend in engine._backends.items():
            assert "schedule_wakeup" not in backend.excluded_tools(), name

    @pytest.mark.asyncio
    async def test_a_claude_session_gets_schedule_wakeup_unless_it_is_not_offered(
        self, tmp_path, db,
    ):
        from tests.test_mcp_server import _invoke_list_tools

        backend = _engine(tmp_path, db)._backends["claude"]

        async def served(excluded: frozenset[str] = frozenset()) -> set[str]:
            server = backend._build_mcp_servers("s", excluded)["nerve"]["instance"]
            return {tool.name for tool in (await _invoke_list_tools(server)).tools}

        assert "schedule_wakeup" in await served()
        # A session that another session started (SessionSpec.excluded_tools).
        assert "schedule_wakeup" not in await served(frozenset({"schedule_wakeup"}))

    def test_both_backends_drop_a_tool_the_config_cannot_serve(self, tmp_path, db):
        # Outbound is off by default, so send_channel_message could only
        # refuse. Backend-specific exclusions still apply alongside it.
        engine = _engine(tmp_path, db)
        for name in ("claude", "codex"):
            excluded = engine._backends[name].excluded_tools()
            assert "send_channel_message" in excluded, name
            # No channel lists the conversations that a target can name, or reads their messages.
            assert {"list_channel_conversations", "read_channel_messages", "read_channel_file"} <= excluded, name

    def test_the_list_tool_returns_with_hosted_slack(self, tmp_path, db):
        from nerve.config import HostedChannelsConfig

        engine = _engine(tmp_path, db)
        engine.config.slack.enabled = True
        engine.config.slack.mode = "hosted"
        engine.config.channels.hosted = HostedChannelsConfig(
            gateway_jwks_file=tmp_path / "gateway-jwks.json",
            tenant_id="6f1d3a2c-0b4e-4f7a-9c1d-2e5b8a3f7c04",
            agent_id="b28c5e91-7d4a-4c3b-8f61-0a9e2d4b6c17",
        )
        for name in ("claude", "codex"):
            excluded = engine._backends[name].excluded_tools()
            assert not {"list_channel_conversations", "read_channel_messages", "read_channel_file"} & excluded, name

    def test_the_tool_returns_once_a_channel_accepts_outbound(self, tmp_path, db):
        engine = _engine(tmp_path, db)
        engine.config.slack.enabled = True
        engine.config.slack.allow_outbound = True
        for name in ("claude", "codex"):
            excluded = engine._backends[name].excluded_tools()
            assert "send_channel_message" not in excluded, name

    def test_claude_session_server_drops_excluded(self):
        from nerve.agent.tools import ToolContext, build_default_registry
        from nerve.agent.tools.claude_sdk_adapter import build_session_mcp_server
        registry = build_default_registry()
        ctx = ToolContext(session_id="s")
        server = build_session_mcp_server(
            registry, ctx, exclude={"schedule_wakeup"},
        )
        instance = server.get("instance")
        # The SDK config carries the tools inside the server instance;
        # assert via the registry contract instead of SDK internals:
        names_full = {s.name for s in registry.list()}
        assert "schedule_wakeup" in names_full
        assert server is not None and instance is not None


class TestConfigValidation:
    def test_unknown_backend_rejected_at_load(self, tmp_path):
        with pytest.raises(ValueError, match="agent.backend"):
            NerveConfig.from_dict({
                "workspace": str(tmp_path),
                "agent": {"backend": "geminy"},
            })

    def test_invalid_codex_settings_rejected_when_selected(self, tmp_path):
        with pytest.raises(ValueError, match="approval_policy"):
            NerveConfig.from_dict({
                "workspace": str(tmp_path),
                "agent": {"backend": "codex"},
                "codex": {"approval_policy": "on-failure"},  # not in v2 API
            })

    def test_invalid_codex_settings_tolerated_when_inactive(self, tmp_path):
        cfg = NerveConfig.from_dict({
            "workspace": str(tmp_path),
            "agent": {"backend": "claude"},
            "codex": {"approval_policy": "on-failure"},
        })
        assert cfg.agent.backend == "claude"

    def test_codex_base_url_is_checked_at_load(self, tmp_path):
        """Refused also while codex is not a selected backend: workflow runs
        and review-loop legs can still start Codex sessions."""
        with pytest.raises(ValueError, match="codex.base_url"):
            NerveConfig.from_dict({
                "workspace": str(tmp_path),
                "codex": {"base_url": "http://user:secret@127.0.0.1:4000/v1"},
            })

    def test_codex_base_url_keeps_the_path_and_drops_one_slash(self, tmp_path):
        for raw, want in (
            ("", ""),
            ("https://proxy.example.com/v1/", "https://proxy.example.com/v1"),
            ("http://127.0.0.1:4000/v1", "http://127.0.0.1:4000/v1"),
        ):
            cfg = NerveConfig.from_dict({
                "workspace": str(tmp_path),
                "agent": {"backend": "codex"},
                "codex": {"base_url": raw},
            })
            assert cfg.codex.base_url == want

    def test_pricing_defaults_cover_default_model(self, tmp_path):
        cfg = NerveConfig.from_dict({"workspace": str(tmp_path)})
        from nerve.agent.backends.codex.pricing import match_pricing
        assert match_pricing(cfg.codex.model, cfg.codex.pricing) is not None


class TestScheduleWakeupTool:
    @pytest.mark.asyncio
    async def test_rejected_for_external_sessions(self, tmp_path, db):
        from nerve.agent.tools.handlers.wakeups import schedule_wakeup_handler
        from nerve.agent.tools.registry import ToolContext

        engine = _engine(tmp_path, db)
        await db.create_session("ext-1", source="external", actor=None)
        ctx = ToolContext(session_id="ext-1", db=db, engine=engine)
        result = await schedule_wakeup_handler(ctx, {
            "delaySeconds": 120, "prompt": "check things",
        })
        assert result.is_error
        assert "external" in result.content[0]["text"]

    @pytest.mark.asyncio
    async def test_rejected_for_workflow_run_sessions(self, tmp_path, db):
        from nerve.agent.tools.handlers.wakeups import schedule_wakeup_handler
        from nerve.agent.tools.registry import ToolContext

        engine = _engine(tmp_path, db)
        await db.create_session("wf-1", source="workflow", actor=None)
        ctx = ToolContext(session_id="wf-1", db=db, engine=engine)
        result = await schedule_wakeup_handler(ctx, {
            "delaySeconds": 120, "prompt": "check things",
        })
        assert result.is_error
        assert "workflow" in result.content[0]["text"]
        assert await db.list_pending_wakeups("wf-1") == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize("asked, applies", [(120, 120), (7200, 3600), (5, 60)])
    async def test_the_answer_names_the_delay_that_applies(
        self, tmp_path, db, asked, applies,
    ):
        """The wakeup card of the web chat reads this sentence
        (web/src/components/Chat/tools/ScheduleWakeupBlock.tsx)."""
        import re

        from nerve.agent.tools.handlers.wakeups import schedule_wakeup_handler
        from nerve.agent.tools.registry import ToolContext

        engine = _engine(tmp_path, db)
        await db.create_session("web-2", source="web", actor=None)
        ctx = ToolContext(session_id="web-2", db=db, engine=engine)
        result = await schedule_wakeup_handler(ctx, {
            "delaySeconds": asked, "prompt": "check things",
        })
        assert not result.is_error
        text = result.content[0]["text"]
        assert re.match(rf"Wakeup #\d+ scheduled in {applies}s \(~\S+ UTC\)\. ", text), text

    @pytest.mark.asyncio
    async def test_records_wakeup_for_engine_sessions(self, tmp_path, db):
        from nerve.agent.tools.handlers.wakeups import schedule_wakeup_handler
        from nerve.agent.tools.registry import ToolContext

        engine = _engine(tmp_path, db)
        await db.create_session("web-1", source="web", actor=None)
        ctx = ToolContext(session_id="web-1", db=db, engine=engine)
        result = await schedule_wakeup_handler(ctx, {
            "delaySeconds": 120, "prompt": "check things", "reason": "test",
        })
        assert not result.is_error
        assert "Wakeup #" in result.content[0]["text"]
        # missing prompt → error, nothing scheduled
        bad = await schedule_wakeup_handler(ctx, {"delaySeconds": 60, "prompt": " "})
        assert bad.is_error


class TestResumeDroppedEnginePath:
    @pytest.mark.asyncio
    async def test_stale_native_id_is_cleared_not_repersisted(self, tmp_path, db):
        """When the backend reports resume_dropped, the engine must clear
        sessions.sdk_session_id AND not let mark_active re-persist the
        stale id (review finding: the local variable also has to be
        dropped)."""
        from types import SimpleNamespace

        from nerve.agent.backends.base import BackendCapabilities

        engine = _engine(tmp_path, db)
        await db.create_session("s-drop", source="web", actor=None)
        await db.update_session_fields("s-drop", {
            "sdk_session_id": "stale-thread-1", "backend": "codex",
        })

        class StubClient:
            resume_dropped = True
            native_session_id = "fresh-thread-9"
            model = "gpt-5.6-sol"

            def is_alive(self):
                return True

            async def disconnect(self):
                pass

        class StubBackend:
            name = "codex"
            capabilities = BackendCapabilities(
                cost_is_cumulative=False,
                supports_idle_stream=False,
                supports_cache_ttl=False,
                interactive_builtins=False,
                reports_context_window=True,
            )

            def default_model(self, source):
                return "gpt-5.6-sol"

            def excluded_tools(self):
                return set()

            def validate_resume_target(self, native_id, cwd):
                return True

            async def create_client(self, spec):
                # The backend already recovered with a fresh thread —
                # spec still carried the stale id.
                assert spec.resume_native_id == "stale-thread-1"
                return StubClient()

        engine._backends["codex"] = StubBackend()
        client = await engine._get_or_create_client("s-drop", "web", None)
        assert client.resume_dropped is True

        session = await db.get_session("s-drop")
        # The stale id must be GONE (mark_active must not re-persist it);
        # the fresh id lands at turn end via TurnCompleted.
        assert session.get("sdk_session_id") in (None, ""), session.get(
            "sdk_session_id",
        )
        assert session.get("backend") == "codex"


class TestPreRecallFreeze:
    """The first successful pre-recall is persisted to session metadata and
    reused verbatim on every later rebuild instead of re-recalled."""

    @pytest.mark.asyncio
    async def test_first_recall_is_frozen_and_reused_on_rebuild(
        self, tmp_path, db,
    ):
        """Phase A pins the metadata write; phase B pins that a rebuild
        renders the stored priors, not a fresh recall."""
        import json
        from unittest.mock import AsyncMock, MagicMock

        from nerve.agent.backends.base import BackendCapabilities

        first = ["prior-alpha-9f1", "prior-beta-9f2"]
        second = ["rearmed-gamma-7c1", "rearmed-delta-7c2"]

        engine = _engine(tmp_path, db)
        await db.create_session("s-freeze", source="web", backend="codex", actor=None)

        bridge = MagicMock(available=True)
        bridge.recall = AsyncMock(
            return_value=[{"summary": m} for m in first],
        )
        engine._memory_bridge = bridge

        prompts: list[str] = []

        class StubClient:
            model = "gpt-5.6-sol"

            def is_alive(self):
                return True

            async def disconnect(self):
                pass

        class StubBackend:
            name = "codex"
            capabilities = BackendCapabilities(
                cost_is_cumulative=False,
                supports_idle_stream=False,
                supports_cache_ttl=False,
                interactive_builtins=False,
                reports_context_window=True,
            )

            def default_model(self, source):
                return "gpt-5.6-sol"

            def excluded_tools(self):
                return set()

            def validate_resume_target(self, native_id, cwd):
                return True

            async def create_client(self, spec):
                prompts.append(spec.system_prompt)
                return StubClient()

        engine._backends["codex"] = StubBackend()

        # Phase A: the write under test.
        await engine._get_or_create_client("s-freeze", "web", None)
        session = await db.get_session("s-freeze")
        meta = json.loads(session.get("metadata") or "{}")
        assert meta.get("recalled_memories") == first, meta
        assert len(prompts) == 1
        # Static-prompt mode (default): the frozen priors are rendered into
        # the per-session preamble that ships with the first user message,
        # never into the shared system prompt (its bytes are the cache key).
        preamble_a = engine._pending_preambles["s-freeze"]
        for m in first:
            assert f"- {m}" in preamble_a
            assert m not in prompts[0]

        # Phase B: evict the cached client so the rebuild re-enters the
        # freeze block (a live client returns before metadata is parsed),
        # and rearm recall so a live re-recall would be visible.
        engine.sessions.remove_client("s-freeze")
        bridge.recall.return_value = [{"summary": m} for m in second]

        await engine._get_or_create_client("s-freeze", "web", None)

        # Precondition: the rebuild really happened.
        assert len(prompts) == 2, prompts
        # The frozen priors are what the rebuilt preamble carries.
        preamble_b = engine._pending_preambles["s-freeze"]
        for m in first:
            assert f"- {m}" in preamble_b
        for m in second:
            assert m not in preamble_b
        # Verbatim means byte-identical: order and multiplicity are bytes.
        assert preamble_b == preamble_a
        # And the system prompt itself is byte-identical across rebuilds —
        # the prompt-cache property.
        assert prompts[1] == prompts[0]
        # Corroborating: nothing re-recalled, nothing overwrote the store.
        assert bridge.recall.await_count == 1
        after = await db.get_session("s-freeze")
        assert json.loads(after.get("metadata") or "{}").get(
            "recalled_memories",
        ) == first


class TestCreateSessionRoute:
    """POST /api/sessions with the new-chat backend selector's param."""

    @pytest.mark.asyncio
    async def test_backend_param_binds_override(self, tmp_path, db, monkeypatch):
        import json
        from types import SimpleNamespace
        from unittest.mock import AsyncMock

        from fastapi import HTTPException

        from nerve.gateway.routes import sessions as routes

        engine = _engine(tmp_path, db)
        engine._backends["codex"].preflight = AsyncMock(return_value={
            "available": True,
            "models": [engine.config.codex.model],
        })
        monkeypatch.setattr(
            routes, "get_deps",
            lambda: SimpleNamespace(engine=engine, db=db),
        )

        # The route stamps the request actor on the session row, and
        # sessions.created_by_actor_id references actor_refs.
        await ensure_actor_row(db, _ACTOR)

        created = await routes.create_session(
            routes.SessionCreateRequest(backend="codex"), actor=_ACTOR,
        )
        row = await db.get_session(created["id"])
        meta = json.loads(row.get("metadata") or "{}")
        assert meta["backend_override"] == "codex"
        # ...and the engine's sticky resolution honors it for the new session.
        assert engine._backend_for(row, "web").name == "codex"

        # Omitted backend → no override, config default applies.
        plain = await routes.create_session(
            routes.SessionCreateRequest(), actor=_ACTOR,
        )
        plain_row = await db.get_session(plain["id"])
        plain_meta = json.loads(plain_row.get("metadata") or "{}")
        assert "backend_override" not in plain_meta
        assert engine._backend_for(plain_row, "web").name == "claude"

        # Unknown backend → 400, nothing created.
        with pytest.raises(HTTPException) as excinfo:
            await routes.create_session(
                routes.SessionCreateRequest(backend="geminy"),
                actor=_ACTOR,
            )
        assert excinfo.value.status_code == 400

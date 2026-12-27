"""HTTP route tests for ``GET /api/models`` (gateway/routes/models.py).

Pattern mirrors test_workflow_routes.py: a minimal FastAPI app with the
real router, auth disabled via an empty jwt_secret, and a fake engine
carrying stub backends. The route must advertise the full selectable
Claude model list, not just the configured default, so the composer's
model menu renders for Claude sessions the same way it does for Codex. By
default that list is the built-in one; with ``agent.model_discovery`` on it
is whatever the Anthropic Models API reports for the configured credentials
(nerve/models_catalog.py).
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest


class FakeCodexBackend:
    def __init__(self, preflight: dict[str, Any], *, supports_fork: bool = True):
        from nerve.agent.backends.base import BackendCapabilities

        self._preflight = preflight
        self.capabilities = BackendCapabilities(supports_fork=supports_fork)

    async def preflight(self) -> dict[str, Any]:
        return self._preflight


@pytest.fixture(autouse=True)
def _clean_catalog_cache():
    """Keep the process-wide discovery cache out of the route tests."""
    from nerve import models_catalog

    models_catalog.reset_cache()
    yield
    models_catalog.reset_cache()


@pytest.fixture
def stub_discovery(monkeypatch):
    """Make the Anthropic Models API return a fixed catalog (no network)."""
    from nerve import models_catalog

    def _stub(models: list[str]):
        async def _get_models(config):
            return list(models)

        monkeypatch.setattr(models_catalog, "get_models", _get_models)

    return _stub


@pytest.fixture
def make_client(bypass_auth):
    """Factory: build a TestClient around a config + codex preflight stub.
    Auth is overridden on the app; these routes are not about it."""
    import nerve.config as cfg_mod

    created: list[Any] = []

    def _make(
        cfg=None,
        codex_preflight: dict[str, Any] | None = None,
        antigravity_preflight: dict[str, Any] | None = None,
    ):
        from fastapi import FastAPI
        from fastapi.testclient import TestClient

        from nerve.config import NerveConfig
        from nerve.gateway.routes._deps import init_deps
        from nerve.gateway.routes.models import router as models_router

        cfg = cfg or NerveConfig()
        cfg_mod._config = cfg

        backends: dict[str, Any] = {}
        if codex_preflight is not None:
            backends["codex"] = FakeCodexBackend(codex_preflight)
        if antigravity_preflight is not None:
            backends["antigravity"] = FakeCodexBackend(antigravity_preflight, supports_fork=False)
        engine = SimpleNamespace(_backends=backends)
        init_deps(engine=engine, db=None)  # type: ignore[arg-type]

        app = FastAPI()
        app.include_router(models_router)
        bypass_auth(app)
        client = TestClient(app)
        created.append(client)
        return client

    yield _make

    cfg_mod._config = None  # leave global state clean for other tests


class TestListModels:
    def test_claude_advertises_full_selectable_list(self, make_client):
        """The picker needs >1 Claude entry — not just the default model."""
        from nerve.config import get_config

        client = make_client()
        data = client.get("/api/models").json()

        claude_models = [m for m in data["models"] if m["backend"] == "claude"]
        assert [m["id"] for m in claude_models] == get_config().claude_models
        assert len(claude_models) > 1
        assert all(m["provider"] == "anthropic" for m in claude_models)
        # The list names the advertised default.
        assert data["defaults"]["claude"] in [m["id"] for m in claude_models]

    def test_claude_backend_option_lists_models(self, make_client):
        from nerve.config import get_config

        client = make_client()
        data = client.get("/api/models").json()

        claude_opt = next(
            o for o in data["backends"]["options"] if o["id"] == "claude"
        )
        assert claude_opt["models"] == get_config().claude_models
        assert claude_opt["available"] is True

    def test_configured_models_reach_the_response(self, make_client):
        from nerve.config import AgentConfig, NerveConfig

        cfg = NerveConfig(agent=AgentConfig.from_dict({
            "model": "claude-fable-5",
            "models": ["claude-opus-5", "claude-haiku-4-5-20251001"],
        }))
        client = make_client(cfg=cfg)
        data = client.get("/api/models").json()

        claude_ids = [
            m["id"] for m in data["models"] if m["backend"] == "claude"
        ]
        assert claude_ids == [
            "claude-fable-5", "claude-opus-5", "claude-haiku-4-5-20251001",
        ]

    def test_discovered_models_reach_the_picker(self, make_client, stub_discovery):
        """With discovery on, the menu lists the whole catalog."""
        from nerve.config import AgentConfig, NerveConfig

        stub_discovery([
            "claude-opus-5", "claude-fable-5", "claude-sonnet-4-6",
        ])
        cfg = NerveConfig(agent=AgentConfig.from_dict({
            "model": "claude-opus-5", "model_discovery": True,
        }))
        data = make_client(cfg=cfg).get("/api/models").json()

        claude_ids = [
            m["id"] for m in data["models"] if m["backend"] == "claude"
        ]
        assert claude_ids == [
            "claude-opus-5", "claude-fable-5", "claude-sonnet-4-6",
        ]

    def test_configured_default_missing_from_the_catalog_leads(
        self, make_client, stub_discovery,
    ):
        """agent.model is always offered: first when the catalog lacks it."""
        from nerve.config import AgentConfig, NerveConfig

        stub_discovery(["claude-opus-5", "claude-sonnet-4-6"])
        cfg = NerveConfig(agent=AgentConfig.from_dict({
            "model": "claude-fable-5", "model_discovery": True,
        }))
        data = make_client(cfg=cfg).get("/api/models").json()

        claude_ids = [
            m["id"] for m in data["models"] if m["backend"] == "claude"
        ]
        assert claude_ids == ["claude-fable-5", "claude-opus-5", "claude-sonnet-4-6"]
        assert data["defaults"]["claude"] == "claude-fable-5"

    def test_discovery_is_off_by_default(self, make_client, stub_discovery):
        """Without agent.model_discovery the catalog never reaches the menu."""
        from nerve.config import DEFAULT_CLAUDE_MODELS

        stub_discovery(["claude-opus-4-6", "claude-sonnet-4-5-20250929"])
        data = make_client().get("/api/models").json()

        claude_ids = [
            m["id"] for m in data["models"] if m["backend"] == "claude"
        ]
        assert claude_ids == list(DEFAULT_CLAUDE_MODELS)

    def test_explicit_models_win_over_discovery(self, make_client, stub_discovery):
        from nerve.config import AgentConfig, NerveConfig

        stub_discovery(["claude-opus-5", "claude-fable-5", "claude-sonnet-4-6"])
        cfg = NerveConfig(agent=AgentConfig.from_dict({
            "model": "claude-opus-5",
            "models": ["claude-sonnet-4-6"],
        }))
        data = make_client(cfg=cfg).get("/api/models").json()

        claude_ids = [
            m["id"] for m in data["models"] if m["backend"] == "claude"
        ]
        assert claude_ids == ["claude-opus-5", "claude-sonnet-4-6"]

    def test_discovery_disabled_falls_back_to_builtin(
        self, make_client, stub_discovery,
    ):
        from nerve.config import DEFAULT_CLAUDE_MODELS, AgentConfig, NerveConfig

        stub_discovery(["claude-fable-5"])  # must be ignored
        cfg = NerveConfig(agent=AgentConfig.from_dict({
            "model": "claude-opus-5", "model_discovery": False,
        }))
        data = make_client(cfg=cfg).get("/api/models").json()

        claude_ids = [
            m["id"] for m in data["models"] if m["backend"] == "claude"
        ]
        assert claude_ids[0] == "claude-opus-5"
        assert "claude-fable-5" not in claude_ids
        assert set(DEFAULT_CLAUDE_MODELS) <= set(claude_ids)

    def test_discovery_failure_falls_back_to_builtin(self, make_client, monkeypatch):
        """An unreachable Models API must not empty the picker."""
        from nerve import models_catalog
        from nerve.config import DEFAULT_CLAUDE_MODELS, AgentConfig, NerveConfig

        async def _boom(config):
            return []

        monkeypatch.setattr(models_catalog, "get_models", _boom)
        cfg = NerveConfig(agent=AgentConfig.from_dict({"model_discovery": True}))
        data = make_client(cfg=cfg).get("/api/models").json()

        claude_ids = [
            m["id"] for m in data["models"] if m["backend"] == "claude"
        ]
        assert set(DEFAULT_CLAUDE_MODELS) <= set(claude_ids)

    def test_codex_models_from_preflight(self, make_client):
        client = make_client(codex_preflight={
            "available": True, "models": ["gpt-5.6-sol", "gpt-5.6-mini"],
        })
        data = client.get("/api/models").json()

        codex_models = [m for m in data["models"] if m["backend"] == "codex"]
        assert [m["id"] for m in codex_models] == ["gpt-5.6-sol", "gpt-5.6-mini"]
        assert all(m["provider"] == "openai" for m in codex_models)

    def test_codex_unavailable_lists_no_codex_models(self, make_client):
        client = make_client(codex_preflight={
            "available": False, "reason": "codex binary not found",
        })
        data = client.get("/api/models").json()

        assert [m for m in data["models"] if m["backend"] == "codex"] == []
        codex_opt = next(
            o for o in data["backends"]["options"] if o["id"] == "codex"
        )
        assert codex_opt["available"] is False
        assert codex_opt["reason"] == "codex binary not found"

    def test_antigravity_models_from_preflight(self, make_client):
        client = make_client(antigravity_preflight={
            "available": True, "models": ["gemini-4-neon", "gemini-4-hydrogen"],
        })
        data = client.get("/api/models").json()

        models = [m for m in data["models"] if m["backend"] == "antigravity"]
        assert [m["id"] for m in models] == ["gemini-4-neon", "gemini-4-hydrogen"]
        assert all(m["provider"] == "google" for m in models)
        option = next(o for o in data["backends"]["options"] if o["id"] == "antigravity")
        assert option["available"] is True
        assert option["label"] == "Antigravity"
        assert option["model"] == "gemini-4-neon"
        assert data["defaults"]["antigravity"] == "gemini-4-neon"
        assert data["backends"]["diagnostics"]["antigravity"]["available"] is True

    def test_antigravity_unavailable_is_a_disabled_option(self, make_client):
        client = make_client(antigravity_preflight={
            "available": False, "reason": "needs the optional extra",
        })
        data = client.get("/api/models").json()

        assert [m for m in data["models"] if m["backend"] == "antigravity"] == []
        option = next(o for o in data["backends"]["options"] if o["id"] == "antigravity")
        assert option["available"] is False
        assert option["reason"] == "needs the optional extra"

    def test_antigravity_not_registered_is_not_listed(self, make_client):
        data = make_client().get("/api/models").json()

        assert "antigravity" not in [o["id"] for o in data["backends"]["options"]]
        assert data["backends"]["default"] == "claude"

    def test_antigravity_without_its_sdk_is_not_listed(self, make_client):
        client = make_client(antigravity_preflight={
            "available": False, "installed": False, "reason": "needs the optional extra",
        })
        data = client.get("/api/models").json()

        assert "antigravity" not in [o["id"] for o in data["backends"]["options"]]
        assert [m for m in data["models"] if m["backend"] == "antigravity"] == []

    @pytest.mark.parametrize("key", ["backend", "cron_backend"])
    def test_antigravity_without_its_sdk_is_listed_when_selected(self, make_client, key):
        from nerve.config import NerveConfig

        cfg = NerveConfig.from_dict({"agent": {key: "antigravity"}})
        client = make_client(cfg=cfg, antigravity_preflight={
            "available": False, "installed": False, "reason": "needs the optional extra",
        })
        data = client.get("/api/models").json()

        option = next(o for o in data["backends"]["options"] if o["id"] == "antigravity")
        assert option["available"] is False
        assert option["reason"] == "needs the optional extra"
        assert data["backends"]["default"] == "claude"

    def test_options_say_whether_a_backend_can_compact_and_take_a_side_question(self, make_client):
        client = make_client(
            codex_preflight={"available": True}, antigravity_preflight={"available": True},
        )
        options = {o["id"]: o for o in client.get("/api/models").json()["backends"]["options"]}
        # The stub backends cannot, and a backend that is not registered cannot.
        assert {i: o["compact"] for i, o in options.items()} == {
            "claude": False, "codex": False, "antigravity": False,
        }

        from nerve.agent.backends.base import BackendCapabilities
        from nerve.gateway.routes._deps import get_deps

        get_deps().engine._backends["claude"] = SimpleNamespace(
            capabilities=BackendCapabilities(supports_compact=True, supports_side_question=True),
        )
        options = {o["id"]: o for o in client.get("/api/models").json()["backends"]["options"]}
        assert (options["claude"]["compact"], options["claude"]["side_question"]) == (True, True)
        assert (options["codex"]["compact"], options["codex"]["side_question"]) == (False, False)

    def test_options_say_whether_a_backend_can_fork(self, make_client):
        client = make_client(
            codex_preflight={"available": True, "models": ["gpt-5.6-sol"]},
            antigravity_preflight={"available": True, "models": ["gemini-4-neon"]},
        )
        data = client.get("/api/models").json()

        forks = {o["id"]: o["fork"] for o in data["backends"]["options"]}
        assert forks == {"claude": True, "codex": True, "antigravity": False}

    def test_options_say_whether_a_chat_can_get_its_own_context_window(self, make_client):
        """The composer offers the size only on a backend that takes one, and
        names the configured default."""
        from nerve.agent.backends.base import BackendCapabilities
        from nerve.config import NerveConfig
        from nerve.gateway.routes._deps import get_deps

        client = make_client(
            cfg=NerveConfig.from_dict({"agent": {"context_window": "800k"}}),
            codex_preflight={"available": True, "models": ["gpt-5.6-sol"]},
            antigravity_preflight={"available": True, "models": ["gemini-4-neon"]},
        )
        get_deps().engine._backends["claude"] = SimpleNamespace(
            capabilities=BackendCapabilities(supports_context_window=True),
        )
        data = client.get("/api/models").json()

        takes = {o["id"]: o["context_window"] for o in data["backends"]["options"]}
        assert takes == {"claude": True, "codex": False, "antigravity": False}
        assert data["context_window_default"] == 800_000

    def test_no_configured_context_window_is_null(self, make_client):
        data = make_client().get("/api/models").json()
        assert data["context_window_default"] is None

    def test_codex_option_carries_the_daybreak_programs(self, make_client):
        """The composer's Daybreak switch reads which Codex models the
        signed-in account may run with Daybreak. Claude gets nothing new."""
        client = make_client(codex_preflight={
            "available": True, "models": ["gpt-6-astra", "gpt-6-sol"],
            "daybreak_programs": {"gpt-6-sol": "daybreakBlue"},
        })
        data = client.get("/api/models").json()

        options = {o["id"]: o for o in data["backends"]["options"]}
        assert options["codex"]["daybreak_programs"] == {"gpt-6-sol": "daybreakBlue"}
        assert set(options["claude"]) == {
            "id", "label", "model", "models", "available", "fork", "compact", "side_question",
            "context_window",
        }
        assert all(set(m) == {"id", "provider", "backend"} for m in data["models"])

    def test_daybreak_programs_name_only_offered_models(self, make_client):
        """A hidden catalog entry that the picker does not offer is left out:
        the composer could not select it."""
        client = make_client(codex_preflight={
            "available": True, "models": ["gpt-6-sol"],
            "daybreak_programs": {
                "gpt-6-sol": "daybreakBlue", "internal-preview": "daybreakRed",
            },
        })
        data = client.get("/api/models").json()
        codex_opt = next(o for o in data["backends"]["options"] if o["id"] == "codex")
        assert codex_opt["daybreak_programs"] == {"gpt-6-sol": "daybreakBlue"}

    def test_no_daybreak_programs_without_catalog_metadata(self, make_client):
        """An older Codex, an account without Daybreak, a failed preflight."""
        for preflight in (
            {"available": True, "models": ["gpt-5.6-sol"]},
            {"available": True, "models": ["gpt-5.6-sol"], "daybreak_programs": {}},
            {"available": False, "reason": "codex binary not found"},
        ):
            data = make_client(codex_preflight=preflight).get("/api/models").json()
            codex_opt = next(
                o for o in data["backends"]["options"] if o["id"] == "codex"
            )
            assert codex_opt["daybreak_programs"] == {}

    def test_excluded_discovered_models_are_pruned_from_the_picker(
        self, make_client, stub_discovery,
    ):
        """A stale ID discovery advertises but serving 404s is kept out."""
        from nerve.config import AgentConfig, NerveConfig

        stub_discovery([
            "claude-opus-5", "claude-3-5-haiku-20241022", "claude-sonnet-4-6",
        ])
        cfg = NerveConfig(agent=AgentConfig.from_dict({
            "model": "claude-opus-5", "model_discovery": True,
            "model_discovery_excluded_models": ["claude-3-5-haiku"],
        }))
        data = make_client(cfg=cfg).get("/api/models").json()

        claude_ids = [
            m["id"] for m in data["models"] if m["backend"] == "claude"
        ]
        assert claude_ids == ["claude-opus-5", "claude-sonnet-4-6"]

    def test_reloaded_exclusion_refilters_warm_cache_without_refetch(
        self, make_client, monkeypatch,
    ):
        """A hot-reloaded exclusion re-filters the cached raw catalog in place:
        no second discovery fetch, and the shared cache is left intact."""
        import nerve.config as cfg_mod
        from nerve import models_catalog
        from nerve.config import AgentConfig, NerveConfig

        calls = {"n": 0}

        def _fetch(config, timeout=models_catalog._DISCOVERY_TIMEOUT):
            calls["n"] += 1
            return [
                "claude-opus-5",
                "claude-3-5-haiku-20241022",
                "claude-sonnet-4-6",
            ]

        monkeypatch.setattr(models_catalog, "fetch_models", _fetch)

        # First render, no exclusions → the retired ID is visible; one fetch.
        client = make_client(cfg=NerveConfig(
            agent=AgentConfig.from_dict({
                "model": "claude-opus-5", "model_discovery": True,
            }),
        ))
        ids = [
            m["id"] for m in client.get("/api/models").json()["models"]
            if m["backend"] == "claude"
        ]
        assert "claude-3-5-haiku-20241022" in ids
        assert calls["n"] == 1

        # Hot reload swaps in a config that excludes the retired ID. Same
        # credentials fingerprint → the discovery cache stays warm.
        cfg_mod._config = NerveConfig(agent=AgentConfig.from_dict({
            "model": "claude-opus-5", "model_discovery": True,
            "model_discovery_excluded_models": ["claude-3-5-haiku"],
        }))
        ids2 = [
            m["id"] for m in client.get("/api/models").json()["models"]
            if m["backend"] == "claude"
        ]
        assert ids2 == ["claude-opus-5", "claude-sonnet-4-6"]
        # No refetch, and the raw catalog is untouched — only the picker view
        # is filtered, so flipping the exclusion back would restore the entry.
        assert calls["n"] == 1
        assert "claude-3-5-haiku-20241022" in models_catalog._cache["models"]

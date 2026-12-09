"""Catalog entries for the models that only a Codex endpoint serves."""

from __future__ import annotations

import json
from pathlib import Path

import httpx
import pytest

from nerve.agent.backends import BackendDeps, SessionSpec
from nerve.agent.backends.codex import CodexBackend, gateway_models
from nerve.agent.backends.codex.gateway_models import (
    GATEWAY_MODELS,
    extend_catalog,
    fetch_endpoint_models,
    read_bundled_catalog,
    served_model_ids,
    write_catalog,
)
from nerve.agent.interactive import InteractiveToolHandler
from nerve.config import NerveConfig
from nerve.inference_principal import INFERENCE_TRIGGER_HEADER

FAKE_BIN = str(Path(__file__).parent / "fixtures" / "fake_codex_appserver.py")
_ENDPOINT = "http://127.0.0.1:4000/v1"
_SOL = "gpt-daybreak-blue-6-sol"
_LUNA = "gpt-daybreak-blue-6-luna"
_OLD_SOL = "gpt-daybreak-blue-5.6-sol"


def _levels(*names):
    return [{"effort": n, "description": n} for n in names]


def _bundled() -> list[dict]:
    return [
        {"slug": "gpt-6-sol", "display_name": "GPT-6-Sol", "visibility": "list",
         "priority": 6, "default_reasoning_level": "medium",
         "supported_reasoning_levels": _levels("low", "medium", "high", "max", "ultra"),
         "upgrade": None, "default_service_tier": "priority",
         "service_tiers": [{"id": "priority"}], "additional_speed_tiers": ["fast"],
         "available_access_programs": {"cyber": ["standard"]},
         "base_instructions": "six sol"},
        {"slug": "gpt-5.6-sol", "display_name": "GPT-5.6-Sol", "visibility": "list",
         "priority": 8, "default_reasoning_level": "ultra",
         "supported_reasoning_levels": _levels("low", "high", "ultra"),
         "upgrade": {"model": "gpt-6-sol"}, "base_instructions": "five six sol"},
        {"slug": "codex-auto-review", "visibility": "hide", "priority": 30},
    ]


# --------------------------------------------------------------------------- #
# Catalog building                                                             #
# --------------------------------------------------------------------------- #


def test_served_model_ids_reads_an_openai_model_list():
    payload = {"object": "list", "data": [
        {"id": _SOL}, {"id": "gpt-6-sol"}, {"id": ""}, {"name": "x"}, "junk",
    ]}
    assert served_model_ids(payload) == {_SOL, "gpt-6-sol"}
    assert served_model_ids({"data": "nope"}) == set()
    assert served_model_ids(["not", "a", "mapping"]) == set()


def test_extend_catalog_copies_the_base_entry():
    bundled = _bundled()
    before = json.dumps(bundled, sort_keys=True)
    models = extend_catalog(bundled, {_SOL, _OLD_SOL, "gpt-6-sol"})
    assert json.dumps(bundled, sort_keys=True) == before  # input unchanged
    assert [m["slug"] for m in models] == [
        "gpt-6-sol", "gpt-5.6-sol", "codex-auto-review", _SOL, _OLD_SOL,
    ]
    sol = models[3]
    assert sol["display_name"] == GATEWAY_MODELS[_SOL].display_name
    assert sol["description"] == GATEWAY_MODELS[_SOL].description
    assert sol["visibility"] == "list"
    # After every bundled entry, in table order.
    assert sol["priority"] == 31 and models[4]["priority"] == 32
    # The base model's instructions and tools come along.
    assert sol["base_instructions"] == "six sol"
    # The endpoint refuses "ultra".
    assert [lvl["effort"] for lvl in sol["supported_reasoning_levels"]] == [
        "low", "medium", "high", "max",
    ]
    assert sol["default_reasoning_level"] == "medium"
    # No access program, upgrade or priority tier of the base model.
    assert sol["available_access_programs"] is None
    assert sol["upgrade"] is None
    assert sol["default_service_tier"] is None
    assert sol["service_tiers"] == [] and sol["additional_speed_tiers"] == []

    old = models[4]
    assert old["upgrade"] is None
    # A field that the base entry does not have is not added.
    assert "default_service_tier" not in old
    # A default effort that the endpoint refuses moves to an accepted one.
    assert [lvl["effort"] for lvl in old["supported_reasoning_levels"]] == ["low", "high"]
    assert old["default_reasoning_level"] == "low"


def test_extend_catalog_adds_only_what_it_can_and_must():
    bundled = _bundled()
    # Nothing that the table names is served.
    assert extend_catalog(bundled, {"gpt-6-sol", "kimi-k3"}) is None
    # Luna is served, but the bundled catalog has no GPT-6 Luna to copy.
    assert extend_catalog(bundled, {_LUNA}) is None
    # A bundled catalog that already lists the model keeps its own entry.
    own = [*bundled, {"slug": _SOL, "visibility": "list", "priority": 3}]
    assert extend_catalog(own, {_SOL}) is None
    assert extend_catalog([], {_SOL}) is None


def test_write_catalog_is_atomic_and_skips_unchanged_content(tmp_path, monkeypatch):
    path = tmp_path / "nerve-managed" / "catalog.json"
    write_catalog(path, [{"slug": "a"}])
    assert json.loads(path.read_text()) == {"models": [{"slug": "a"}]}

    def no_replace(src, dst):
        raise AssertionError("unchanged content must not be written again")

    monkeypatch.setattr(gateway_models.os, "replace", no_replace)
    write_catalog(path, [{"slug": "a"}])
    monkeypatch.undo()
    write_catalog(path, [{"slug": "b"}])
    assert json.loads(path.read_text()) == {"models": [{"slug": "b"}]}
    assert sorted(p.name for p in path.parent.iterdir()) == ["catalog.json"]


def test_read_bundled_catalog(tmp_path, monkeypatch):
    models = read_bundled_catalog(FAKE_BIN)
    assert [m["slug"] for m in models] == ["gpt-5.6-sol", "gpt-6-sol", "codex-auto-review"]
    monkeypatch.setenv("FAKE_CODEX_NO_BUNDLED", "1")
    assert read_bundled_catalog(FAKE_BIN) is None
    assert read_bundled_catalog(str(tmp_path / "missing-codex")) is None


# --------------------------------------------------------------------------- #
# Endpoint listing                                                             #
# --------------------------------------------------------------------------- #


@pytest.mark.asyncio
async def test_fetch_endpoint_models_sends_key_and_headers():
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json={"data": [{"id": _SOL}, {"id": "gpt-6-sol"}]})

    served = await fetch_endpoint_models(
        _ENDPOINT, api_key="sk-test", headers={"X-Nerve-Inference-Trigger": "system"},
        transport=httpx.MockTransport(handler),
    )
    assert served == {_SOL, "gpt-6-sol"}
    assert str(seen[0].url) == _ENDPOINT + "/models"
    assert seen[0].headers["authorization"] == "Bearer sk-test"
    assert seen[0].headers["x-nerve-inference-trigger"] == "system"

    seen.clear()
    await fetch_endpoint_models(_ENDPOINT, transport=httpx.MockTransport(handler))
    assert "authorization" not in seen[0].headers


@pytest.mark.asyncio
@pytest.mark.parametrize("answer", [
    lambda r: httpx.Response(503, json={"data": [{"id": _SOL}]}),
    lambda r: httpx.Response(200, content=b"<html>"),
    lambda r: (_ for _ in ()).throw(httpx.ConnectError("refused", request=r)),
])
async def test_fetch_endpoint_models_failure_is_none(answer):
    assert await fetch_endpoint_models(
        _ENDPOINT, transport=httpx.MockTransport(answer),
    ) is None


# --------------------------------------------------------------------------- #
# Backend: preflight, sessions and the catalog file                            #
# --------------------------------------------------------------------------- #


def _config(tmp_path: Path, **codex_overrides) -> NerveConfig:
    cfg = NerveConfig.from_dict({
        "workspace": str(tmp_path / "ws"),
        "codex": {
            "bin_path": FAKE_BIN,
            "home_dir": str(tmp_path / "codex-home"),
            "model": "gpt-5.6-sol",
            **codex_overrides,
        },
    })
    (tmp_path / "ws").mkdir(parents=True, exist_ok=True)
    return cfg


def _deps(cfg: NerveConfig) -> BackendDeps:
    return BackendDeps(
        config=lambda: cfg, db=None, registry=None,
        tool_ctx_factory=lambda sid: None, external_mcp_servers=lambda: [],
        library=lambda: None, gateway_port=lambda: 8900,
        mint_session_token=lambda sid: f"tok-{sid}",
    )


async def _no_broadcast(session_id: str, message: dict) -> None:
    return None


def _spec(cfg: NerveConfig, **kw) -> SessionSpec:
    hub = InteractiveToolHandler(
        session_id="s1", broadcast_fn=_no_broadcast, interactive_capable=True,
    )
    defaults = dict(
        session_id="s1", source="web", model=None, effort="high",
        system_prompt="You are Nerve.", cwd=str(cfg.workspace),
        resume_native_id=None, fork=False, interactive=hub,
        snapshot=None, record_wakeup=None, idle_timeout=15.0,
    )
    defaults.update(kw)
    return SessionSpec(**defaults)


class _Listing:
    """A stand-in for ``fetch_endpoint_models`` that counts its calls."""

    def __init__(self, served: set[str] | None):
        self.served = served
        self.calls: list[dict] = []

    async def __call__(self, base_url, *, api_key=None, headers=None, **kw):
        self.calls.append({"base_url": base_url, "api_key": api_key, "headers": headers})
        return None if self.served is None else set(self.served)


def _catalog_override(overrides: list[str]) -> str | None:
    found = [v for v in overrides if v.startswith("model_catalog_json=")]
    assert len(found) <= 1
    return json.loads(found[0].split("=", 1)[1]) if found else None


@pytest.mark.asyncio
async def test_endpoint_models_reach_the_menu_and_sessions(tmp_path, monkeypatch):
    monkeypatch.setenv("FAKE_CODEX_MODE", "basic")
    listing = _Listing({_SOL, _LUNA, "gpt-6-sol"})
    monkeypatch.setattr(gateway_models, "fetch_endpoint_models", listing)
    # External mode: Nerve's own requests name the trigger "system".
    monkeypatch.setattr(
        "nerve.agent.backends.codex.backend.system_inference_headers",
        lambda: {INFERENCE_TRIGGER_HEADER: "system"},
    )
    cfg = _config(tmp_path, base_url=_ENDPOINT, api_key="sk-endpoint-test")
    backend = CodexBackend(_deps(cfg))

    status = await backend.preflight(force=True)
    assert status["available"] is True, status
    # Default menu: GPT-6 Sol Daybreak Blue is served and copied. Luna is
    # served, but the fake's bundled catalog has no GPT-6 Luna to copy.
    assert _SOL in status["models"] and _LUNA not in status["models"]
    assert _SOL in status["catalog_models"]
    assert listing.calls[0]["base_url"] == _ENDPOINT
    assert listing.calls[0]["api_key"] == "sk-endpoint-test"
    assert listing.calls[0]["headers"] == {INFERENCE_TRIGGER_HEADER: "system"}

    path = tmp_path / "codex-home" / "nerve-managed" / "gateway-model-catalog.json"
    slugs = [m["slug"] for m in json.loads(path.read_text())["models"]]
    assert slugs == ["gpt-5.6-sol", "gpt-6-sol", "codex-auto-review", _SOL]
    assert _catalog_override(backend.endpoint_overrides()) == str(path)

    # A "max" turn maps to "ultra", which the copy does not list.
    client = await backend.create_client(_spec(cfg, model=_SOL, effort="max"))
    try:
        assert _catalog_override(client._transport._config_overrides) == str(path)
        assert client.turn_effort() == "max"
    finally:
        await client.disconnect()
    # Both the preflight and the session ran within one listing period.
    assert len(listing.calls) == 1


@pytest.mark.asyncio
async def test_a_session_before_any_preflight_gets_the_catalog(tmp_path, monkeypatch):
    """A cron session can start before the menu ran a preflight."""
    monkeypatch.setenv("FAKE_CODEX_MODE", "basic")
    listing = _Listing({_SOL})
    monkeypatch.setattr(gateway_models, "fetch_endpoint_models", listing)
    cfg = _config(tmp_path, base_url=_ENDPOINT)
    backend = CodexBackend(_deps(cfg))
    client = await backend.create_client(_spec(cfg, model=_SOL, source="cron", effort="max"))
    try:
        assert _catalog_override(client._transport._config_overrides) is not None
        assert client.turn_effort() == "max"
    finally:
        await client.disconnect()
    assert len(listing.calls) == 1


@pytest.mark.asyncio
async def test_no_catalog_file_without_an_endpoint_model(tmp_path, monkeypatch):
    monkeypatch.setenv("FAKE_CODEX_MODE", "basic")
    listing = _Listing({"gpt-6-sol"})
    monkeypatch.setattr(gateway_models, "fetch_endpoint_models", listing)
    cfg = _config(tmp_path, base_url=_ENDPOINT)
    backend = CodexBackend(_deps(cfg))
    status = await backend.preflight(force=True)
    assert status["available"] is True, status
    assert _SOL not in status["models"]
    assert _catalog_override(backend.endpoint_overrides()) is None

    # Without an endpoint, Nerve does not list anything.
    cfg.codex.base_url = ""
    backend = CodexBackend(_deps(cfg))
    await backend.preflight(force=True)
    assert len(listing.calls) == 1
    assert _catalog_override(backend.build_config_overrides(_spec(cfg))) is None


@pytest.mark.asyncio
async def test_catalog_file_survives_a_failed_listing(tmp_path, monkeypatch):
    listing = _Listing({_SOL})
    monkeypatch.setattr(gateway_models, "fetch_endpoint_models", listing)
    cfg = _config(tmp_path, base_url=_ENDPOINT)
    backend = CodexBackend(_deps(cfg))
    await backend.refresh_model_catalog()
    path = _catalog_override(backend.endpoint_overrides())
    assert path is not None

    # Within the listing period, no new listing.
    await backend.refresh_model_catalog()
    assert len(listing.calls) == 1

    # After it, a failed listing keeps the file of the same endpoint.
    backend._catalog_checked = (0.0, backend._catalog_checked[1])
    listing.served = None
    await backend.refresh_model_catalog()
    assert len(listing.calls) == 2
    assert _catalog_override(backend.endpoint_overrides()) == path

    # The file of one endpoint is never used for another.
    cfg.codex.base_url = "http://127.0.0.1:4001/v1"
    assert _catalog_override(backend.endpoint_overrides()) is None
    await backend.refresh_model_catalog()
    assert _catalog_override(backend.endpoint_overrides()) is None

    # When the endpoint stops serving the model, the file goes out of use.
    cfg.codex.base_url = _ENDPOINT
    listing.served = {"gpt-6-sol"}
    await backend.refresh_model_catalog()
    assert _catalog_override(backend.endpoint_overrides()) is None


@pytest.mark.asyncio
async def test_catalog_errors_never_fail_the_preflight(tmp_path, monkeypatch):
    monkeypatch.setenv("FAKE_CODEX_MODE", "basic")
    monkeypatch.setattr(gateway_models, "fetch_endpoint_models", _Listing({_SOL}))

    def broken(path, models):
        raise OSError("read-only file system")

    monkeypatch.setattr(gateway_models, "write_catalog", broken)
    cfg = _config(tmp_path, base_url=_ENDPOINT)
    backend = CodexBackend(_deps(cfg))
    status = await backend.preflight(force=True)
    assert status["available"] is True, status
    assert _SOL not in status["models"]
    assert _catalog_override(backend.endpoint_overrides()) is None

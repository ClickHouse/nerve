"""Catalog entries for the models of a Codex endpoint that Codex does not bundle."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from nerve.agent.backends import BackendDeps, SessionSpec
from nerve.agent.backends.codex import CodexBackend, gateway_models
from nerve.agent.backends.codex.gateway_models import (
    extend_catalog,
    read_bundled_catalog,
    write_catalog,
)
from nerve.agent.interactive import InteractiveToolHandler
from nerve.config import NerveConfig

FAKE_BIN = str(Path(__file__).parent / "fixtures" / "fake_codex_appserver.py")
_ENDPOINT = "http://127.0.0.1:4000/v1"
_SOL = "gpt-daybreak-blue-6-sol"
_LUNA = "gpt-daybreak-blue-6-luna"
_OLD_SOL = "gpt-daybreak-blue-5.6-sol"
_RED = "gpt-daybreak-red-5.6-cyber"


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
        {"slug": "gpt-daybreak-red-latest", "display_name": "Daybreak Red",
         "visibility": "hide", "priority": 12, "default_reasoning_level": "medium",
         "supported_reasoning_levels": _levels("low", "medium", "high", "max", "ultra"),
         "context_window": 372000, "max_context_window": 372000,
         "model_specialty": "cyber", "base_instructions": "red"},
        {"slug": "codex-auto-review", "visibility": "hide", "priority": 30},
    ]


# --------------------------------------------------------------------------- #
# Catalog building                                                             #
# --------------------------------------------------------------------------- #


def test_extend_catalog_copies_the_base_entry():
    bundled = _bundled()
    before = json.dumps(bundled, sort_keys=True)
    models = extend_catalog(bundled)
    assert json.dumps(bundled, sort_keys=True) == before  # input unchanged
    # No copy of GPT-6 Luna: the catalog has no base entry for it.
    assert [m["slug"] for m in models] == [
        "gpt-6-sol", "gpt-5.6-sol", "gpt-daybreak-red-latest", "codex-auto-review",
        _SOL, _OLD_SOL, _RED,
    ]
    sol, old, red = models[4:]
    assert sol["display_name"] == "GPT-6 Sol Daybreak Blue"
    assert sol["description"] == "GPT-6 Sol for defensive cybersecurity work."
    assert sol["visibility"] == "list"
    # After every bundled entry, in table order.
    assert [m["priority"] for m in models[4:]] == [31, 32, 33]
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

    assert old["upgrade"] is None
    # A field that the base entry does not have is not added.
    assert "default_service_tier" not in old
    # A default effort that the endpoint refuses moves to an accepted one.
    assert [lvl["effort"] for lvl in old["supported_reasoning_levels"]] == ["low", "high"]
    assert old["default_reasoning_level"] == "low"

    # Daybreak Red: a copy of Codex's own hidden Red entry, with the
    # context window of the endpoint.
    assert red["display_name"] == "GPT-5.6 Cyber Daybreak Red"
    assert red["description"] == "GPT-5.6 Cyber for authorized cybersecurity research."
    assert red["visibility"] == "list"
    assert red["base_instructions"] == "red" and red["model_specialty"] == "cyber"
    assert red["context_window"] == red["max_context_window"] == 272_000
    assert [lvl["effort"] for lvl in red["supported_reasoning_levels"]] == [
        "low", "medium", "high", "max",
    ]
    assert red["default_reasoning_level"] == "medium"
    # A copy without a context window of its own keeps the base entry's, and a
    # field that the base entry does not have is not added.
    assert "context_window" not in sol


def test_extend_catalog_without_a_copy_to_add():
    # A catalog that lists the model keeps its own entry.
    own = [
        *_bundled(), {"slug": _SOL, "priority": 3}, {"slug": _OLD_SOL, "priority": 4},
        {"slug": _RED, "priority": 5},
    ]
    assert extend_catalog(own) is None
    # No base entry to copy.
    assert extend_catalog([{"slug": "gpt-5.5", "priority": 1}]) is None
    assert extend_catalog([]) is None


def test_extend_catalog_adds_gpt_6_3_astra_to_an_older_codex():
    astra = {
        "slug": "gpt-6.2-astra", "display_name": "GPT-6.2-Astra", "visibility": "list",
        "priority": 2, "default_reasoning_level": "medium",
        "supported_reasoning_levels": _levels("low", "medium", "high", "xhigh", "max", "ultra"),
        "context_window": 272000, "base_instructions": "six two astra",
    }
    models = extend_catalog([astra])
    assert [m["slug"] for m in models] == ["gpt-6.2-astra", "gpt-6.3-astra"]
    new = models[1]
    assert new["display_name"] == "GPT-6.3 Astra"
    assert new["base_instructions"] == "six two astra"
    assert new["context_window"] == 272000
    assert [lvl["effort"] for lvl in new["supported_reasoning_levels"]] == [
        "low", "medium", "high", "xhigh", "max",
    ]
    # A Codex that bundles GPT-6.3 Astra keeps its own entry.
    own = {**astra, "slug": "gpt-6.3-astra", "base_instructions": "six three astra"}
    assert extend_catalog([own, astra]) is None


def test_write_catalog_replaces_the_file(tmp_path):
    path = tmp_path / "nerve-managed" / "catalog.json"
    write_catalog(path, [{"slug": "a"}])
    assert json.loads(path.read_text()) == {"models": [{"slug": "a"}]}
    write_catalog(path, [{"slug": "b"}])
    assert json.loads(path.read_text()) == {"models": [{"slug": "b"}]}
    assert [p.name for p in path.parent.iterdir()] == ["catalog.json"]


def test_read_bundled_catalog(tmp_path, monkeypatch):
    models = read_bundled_catalog(FAKE_BIN)
    assert [m["slug"] for m in models] == [
        "gpt-5.6-sol", "gpt-6-sol", "gpt-daybreak-red-latest", "codex-auto-review",
    ]
    monkeypatch.setenv("FAKE_CODEX_NO_BUNDLED", "1")
    assert read_bundled_catalog(FAKE_BIN) is None
    assert read_bundled_catalog(str(tmp_path / "missing-codex")) is None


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


def _catalog_override(overrides: list[str]) -> str | None:
    found = [v for v in overrides if v.startswith("model_catalog_json=")]
    assert len(found) <= 1
    return json.loads(found[0].split("=", 1)[1]) if found else None


@pytest.fixture
def reads(monkeypatch) -> list[str]:
    """The Codex binaries whose bundled catalog was read."""
    calls: list[str] = []
    real = gateway_models.read_bundled_catalog

    def counting(bin_path, **kw):
        calls.append(bin_path)
        return real(bin_path, **kw)

    monkeypatch.setattr(gateway_models, "read_bundled_catalog", counting)
    monkeypatch.setenv("FAKE_CODEX_MODE", "basic")
    return calls


@pytest.mark.asyncio
async def test_daybreak_models_reach_the_menu_and_sessions(tmp_path, monkeypatch, reads):
    cfg = _config(tmp_path, base_url=_ENDPOINT)
    backend = CodexBackend(_deps(cfg))

    status = await backend.preflight(force=True)
    assert status["available"] is True, status
    # Default menu: GPT-6 Sol Daybreak Blue and Daybreak Red are copied. The
    # fake's bundled catalog has no GPT-6 Luna to copy.
    assert _SOL in status["models"] and _RED in status["models"]
    assert _LUNA not in status["models"]
    assert _SOL in status["catalog_models"] and _RED in status["catalog_models"]
    path = tmp_path / "codex-home" / "nerve-managed" / "gateway-model-catalog.json"
    slugs = [m["slug"] for m in json.loads(path.read_text())["models"]]
    assert slugs == [
        "gpt-5.6-sol", "gpt-6-sol", "gpt-daybreak-red-latest", "codex-auto-review",
        _SOL, _OLD_SOL, _RED,
    ]
    assert _catalog_override(backend.endpoint_overrides()) == str(path)

    # A "max" turn maps to "ultra", which the copy does not list.
    client = await backend.create_client(_spec(cfg, model=_SOL, effort="max"))
    try:
        assert _catalog_override(client._transport._config_overrides) == str(path)
        assert client.turn_effort() == "max"
    finally:
        await client.disconnect()
    # Once for each Codex version.
    assert len(reads) == 1
    monkeypatch.setenv("FAKE_CODEX_VERSION", "0.172.0")
    await backend.preflight(force=True)
    assert len(reads) == 2


@pytest.mark.asyncio
async def test_a_session_before_any_preflight_gets_the_catalog(tmp_path, reads):
    """A cron session can start before the menu ran a preflight."""
    cfg = _config(tmp_path, base_url=_ENDPOINT)
    backend = CodexBackend(_deps(cfg))
    client = await backend.create_client(_spec(cfg, model=_SOL, source="cron", effort="max"))
    try:
        assert _catalog_override(client._transport._config_overrides) is not None
        assert client.turn_effort() == "max"
    finally:
        await client.disconnect()


@pytest.mark.asyncio
async def test_no_catalog_file_without_an_endpoint(tmp_path, reads):
    cfg = _config(tmp_path)
    backend = CodexBackend(_deps(cfg))
    status = await backend.preflight(force=True)
    assert status["available"] is True, status
    assert _SOL not in status["models"]
    assert reads == []
    assert _catalog_override(backend.build_config_overrides(_spec(cfg))) is None


@pytest.mark.asyncio
async def test_a_failed_build_changes_nothing_and_is_tried_again(tmp_path, monkeypatch, reads):
    real_write = gateway_models.write_catalog

    def broken(path, models):
        raise OSError("read-only file system")

    monkeypatch.setattr(gateway_models, "write_catalog", broken)
    cfg = _config(tmp_path, base_url=_ENDPOINT)
    backend = CodexBackend(_deps(cfg))
    status = await backend.preflight(force=True)
    assert status["available"] is True, status
    assert _SOL not in status["models"]
    assert _catalog_override(backend.endpoint_overrides()) is None

    # The next preflight builds again.
    monkeypatch.setattr(gateway_models, "write_catalog", real_write)
    status = await backend.preflight(force=True)
    assert _SOL in status["models"]
    path = _catalog_override(backend.endpoint_overrides())
    assert path is not None
    assert len(reads) == 2

    # A failed build (here, a Codex without ``debug models``) keeps the file.
    monkeypatch.setenv("FAKE_CODEX_NO_BUNDLED", "1")
    await backend.build_model_catalog("codex-cli 0.172.0")
    assert _catalog_override(backend.endpoint_overrides()) == path
    monkeypatch.delenv("FAKE_CODEX_NO_BUNDLED")
    await backend.build_model_catalog("codex-cli 0.172.0")
    assert len(reads) == 4
    assert backend._catalog == ((FAKE_BIN, "codex-cli 0.172.0"), path)

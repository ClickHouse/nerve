"""Model discovery routes — which chat models the UI can offer.

Exposes the selectable Claude models (``agent.models``, or the live Anthropic
catalog when ``agent.model_discovery`` is on, or the built-in list of the
newest model of each tier; see :meth:`NerveConfig.selectable_claude_models`),
the Codex models (``codex.models`` that the app-server's catalog serves), the
Gemini models of the Antigravity backend (``antigravity.models``, narrowed to
what its endpoint lists), and any locally-installed Ollama models (auto-discovered from the running Ollama
server). The web composer's model menu calls GET /api/models to populate its
options. Each list keeps its configured order.

With ``agent.model_discovery`` on, the Claude catalog comes from
:mod:`nerve.models_catalog`, which asks the Anthropic Models API which models
the configured credentials' catalog endpoint advertises. Catalog membership is
not a serving guarantee (an advertised ID can still 404 on send);
``agent.model_discovery_excluded_models`` prunes such entries. It is cached
(primed at startup) and falls back to the built-in list when unavailable.

Ollama models are only listed when they are actually routable
(``config.ollama_routable`` — Ollama enabled *and* the proxy running),
so the picker never offers a model that would fail on send.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any, Literal

from fastapi import APIRouter, Depends
from pydantic import BaseModel, Field

from nerve import models_catalog
from nerve.agent.backends.claude import ClaudeBackend
from nerve.agent.context_window import takes_context_window
from nerve.config import get_config
from nerve.gateway.auth import require_auth
from nerve.gateway.routes._deps import get_deps
from nerve.ollama import discover_models

logger = logging.getLogger(__name__)

router = APIRouter(dependencies=[Depends(require_auth)])


# The answer. The route names it with ``responses``, as in tasks.py.


class ModelEntry(BaseModel):
    id: str
    provider: Literal["anthropic", "openai", "google", "ollama"]
    backend: Literal["claude", "codex", "antigravity"]


class ModelDefaults(BaseModel):
    claude: str
    codex: str
    antigravity: str


class ModelBackend(BaseModel):
    id: Literal["claude", "codex", "antigravity"]
    label: str
    model: str
    models: list[str]
    available: bool
    reason: str | None = Field(None, description="Not with claude")
    fork: bool
    context_window: bool
    compact: bool
    side_question: bool
    daybreak_programs: dict[str, str] | None = Field(None, description="Only with codex")
    persistent_models: list[str] | None = Field(None, description="Only with codex")


class ModelBackends(BaseModel):
    default: Literal["claude", "codex", "antigravity"]
    options: list[ModelBackend]
    diagnostics: dict[str, dict[str, Any]]


class ModelOllama(BaseModel):
    enabled: bool
    routable: bool
    available: bool


class ModelList(BaseModel):
    default: str
    defaults: ModelDefaults
    models: list[ModelEntry]
    backends: ModelBackends
    effort_default: str
    effort_levels: dict[str, list[Literal["low", "medium", "high", "xhigh", "max"]]]
    context_window_default: int | None
    ollama: ModelOllama


def _can_fork(deps, backend: str) -> bool:
    """Whether a chat on *backend* can be forked (its ``supports_fork``)."""
    caps = getattr(deps.engine._backends.get(backend), "capabilities", None)
    return bool(getattr(caps, "supports_fork", True))


def _supports(deps, backend: str, capability: str) -> bool:
    """Whether *backend* is there and has ``capability``."""
    caps = getattr(deps.engine._backends.get(backend), "capabilities", None)
    return bool(getattr(caps, capability, False))


def _takes_window(deps, backend: str) -> bool:
    """Whether a chat on *backend* can get its own context window."""
    return takes_context_window(deps.engine._backends.get(backend))


@router.get("/api/models", responses={200: {"model": ModelList}})
async def list_models():
    """List selectable chat models for the composer's model picker.

    Returns:
        {
          "default": "<anthropic model id>",
          "models": [{"id", "provider"}...],
          "ollama": {"enabled", "routable", "available"},
          "effort_default": "<agent.effort>",
          "effort_levels": {"<model id>": ["low", ...]},
          "context_window_default": <agent.context_window in tokens> | null
        }

    ``effort_levels`` feeds the composer's effort picker: the levels each
    Claude model accepts, weakest first, and ``[]`` for an Ollama model
    (effort doesn't apply to it). A model it doesn't list (Codex) takes every
    level. ``effort_default`` is what a chat left on Default runs at. The
    Codex option of ``backends`` lists in ``persistent_models`` the models
    that also take the effort ``persistent`` (Persistent mode).

    ``compact`` of a ``backends`` option says whether a chat on that backend
    can be compacted on request: the composer offers ``/compact`` only there.
    ``side_question`` says the same of a side question (``/btw``).

    ``context_window`` of a ``backends`` option says whether a chat on that
    backend can get its own context window: the composer offers the choice
    only there. ``context_window_default`` is what a chat left on Default
    gets, in tokens; ``null`` leaves the size to the runtime.

    ``provider`` is ``"anthropic"``, ``"openai"``, ``"google"`` or ``"ollama"``; the
    frontend formats display labels. Discovery is best-effort — if the
    Ollama server is unreachable the list simply contains no Ollama entries.
    """
    config = get_config()
    deps = get_deps()
    default_model = config.agent.model
    # Live catalog first (cached; empty when discovery is off/unavailable),
    # then whatever config names — the fallback chain lives in the config.
    discovered = (
        await models_catalog.get_models(config)
        if config.agent.model_discovery
        else []
    )
    claude_models = config.selectable_claude_models(discovered)

    codex_backend = deps.engine._backends.get("codex")
    codex_preflight = (
        await codex_backend.preflight() if codex_backend is not None
        else {"available": False, "reason": "Codex backend is not registered"}
    )

    # Advertise unavailable backends as disabled options with diagnostics, so
    # configuration problems are visible before the user's first turn.
    # ``fork`` says whether a chat on the backend can be forked.
    options = [
        {
            "id": "claude", "label": "Claude", "model": config.agent.model,
            "models": claude_models, "available": True,
            "fork": _can_fork(deps, "claude"),
            "context_window": _takes_window(deps, "claude"),
            "compact": _supports(deps, "claude", "supports_compact"),
            "side_question": _supports(deps, "claude", "supports_side_question"),
        },
    ]
    codex_models = codex_preflight.get("models") or [config.codex.model]
    options.append({
        "id": "codex",
        "label": "Codex",
        "model": config.codex.model,
        "models": codex_models,
        "available": bool(codex_preflight.get("available")),
        "reason": codex_preflight.get("reason"),
        "fork": _can_fork(deps, "codex"),
        "context_window": _takes_window(deps, "codex"),
        "compact": _supports(deps, "codex", "supports_compact"),
        "side_question": _supports(deps, "codex", "supports_side_question"),
        # Model id → Daybreak program, for the offered models that the
        # signed-in Codex account may run with it. The composer shows its
        # Daybreak switch only when there is one.
        "daybreak_programs": {
            model: program
            for model, program in (codex_preflight.get("daybreak_programs") or {}).items()
            if model in codex_models
        },
        # The models that the signed-in Codex account may run in Persistent
        # mode. The composer's effort picker offers the mode on these.
        "persistent_models": list(codex_preflight.get("persistent_models") or []),
    })
    antigravity_backend = deps.engine._backends.get("antigravity")
    antigravity_preflight = (
        await antigravity_backend.preflight() if antigravity_backend is not None
        else {"available": False, "reason": "Antigravity backend is not registered"}
    )
    antigravity_models = antigravity_preflight.get("models") or [config.antigravity.model]
    # The SDK is an optional extra. Without it the backend is not listed,
    # unless the config selects it: then the option shows the reason.
    antigravity_listed = antigravity_backend is not None and (
        antigravity_preflight.get("installed") is not False
        or "antigravity" in (config.agent.backend, config.agent.resolved_cron_backend)
    )
    if antigravity_listed:
        options.append({
            "id": "antigravity",
            "label": "Antigravity",
            "model": config.antigravity.model,
            "models": antigravity_models,
            "available": bool(antigravity_preflight.get("available")),
            "reason": antigravity_preflight.get("reason"),
            "fork": _can_fork(deps, "antigravity"),
            "context_window": _takes_window(deps, "antigravity"),
            "compact": _supports(deps, "antigravity", "supports_compact"),
            "side_question": _supports(deps, "antigravity", "supports_side_question"),
        })
    backends = {
        "default": (
            config.agent.backend
            if any(
                item["id"] == config.agent.backend and item.get("available")
                for item in options
            )
            else "claude"
        ),
        "options": options,
        "diagnostics": {"codex": codex_preflight, "antigravity": antigravity_preflight},
    }

    models: list[dict[str, str]] = [
        {"id": model_id, "provider": "anthropic", "backend": "claude"}
        for model_id in claude_models
    ]
    if codex_preflight.get("available"):
        models.extend({
            "id": model_id, "provider": "openai", "backend": "codex",
        } for model_id in codex_preflight.get("models") or [config.codex.model])

    if antigravity_listed and antigravity_preflight.get("available"):
        models.extend({
            "id": model_id, "provider": "google", "backend": "antigravity",
        } for model_id in antigravity_models)

    ollama_available = False
    if config.ollama_routable:
        # Discovery does blocking I/O (stdlib urllib) — keep the event loop free.
        names = await asyncio.to_thread(discover_models, config.ollama.base_url)
        ollama_available = bool(names)
        models.extend({
            "id": name, "provider": "ollama", "backend": "claude",
        } for name in names)

    effort_levels: dict[str, list[str]] = {}
    for item in models:
        if item["provider"] == "anthropic":
            effort_levels[item["id"]] = list(
                ClaudeBackend.supported_efforts(item["id"]),
            )
        elif item["provider"] == "ollama":
            effort_levels[item["id"]] = []

    return {
        "default": default_model,
        "effort_default": config.agent.effort,
        "effort_levels": effort_levels,
        "context_window_default": config.agent.context_window_tokens(),
        "defaults": {
            "claude": default_model,
            "codex": config.codex.model,
            "antigravity": config.antigravity.model,
        },
        "backends": backends,
        "models": models,
        "ollama": {
            "enabled": config.ollama.enabled,
            "routable": config.ollama_routable,
            "available": ollama_available,
        },
    }

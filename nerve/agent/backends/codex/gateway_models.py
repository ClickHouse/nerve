"""Codex catalog entries for models that only an inference endpoint serves.

Codex knows a model through its catalog entry: base instructions, tools,
reasoning levels and context window. With ``codex.base_url``, Codex uses the
catalog that its binary bundles. That catalog does not list a model that only
the endpoint serves, for example the Daybreak Blue models of an inference
gateway that serves Amazon Bedrock. Codex then runs such a model on generic
fallback metadata, without the ``apply_patch`` tool and without reasoning
levels, and Nerve's model menu does not offer it.

:data:`GATEWAY_MODELS` names each such model and the bundled model that it is
an edition of. For each one that the endpoint lists in ``GET <base_url>/models``,
:func:`extend_catalog` adds a copy of the bundled entry of its base model.
Nerve gives Codex the result with ``model_catalog_json``: the file replaces
the bundled catalog, so it holds the bundled entries too.
"""

from __future__ import annotations

import copy
import json
import logging
import os
import subprocess
import tempfile
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class GatewayModel:
    """A model that an endpoint serves and the bundled catalog does not list."""

    # The slug of the bundled entry that the catalog entry is copied from.
    base: str
    display_name: str
    description: str
    # The reasoning efforts that the endpoint accepts for the model. The copy
    # keeps the levels of its base model that are in this set.
    efforts: frozenset[str]


# Verified on 2026-12-09 through an inference gateway: each model accepts
# the efforts none to max and refuses "ultra" with HTTP 400.
_DAYBREAK_EFFORTS = frozenset({"none", "low", "medium", "high", "xhigh", "max"})

GATEWAY_MODELS: dict[str, GatewayModel] = {
    "gpt-daybreak-blue-6-sol": GatewayModel(
        base="gpt-6-sol",
        display_name="GPT-6 Sol Daybreak Blue",
        description="GPT-6 Sol for defensive cybersecurity work.",
        efforts=_DAYBREAK_EFFORTS,
    ),
    "gpt-daybreak-blue-6-luna": GatewayModel(
        base="gpt-6-luna",
        display_name="GPT-6 Luna Daybreak Blue",
        description="GPT-6 Luna for defensive cybersecurity work.",
        efforts=_DAYBREAK_EFFORTS,
    ),
    "gpt-daybreak-blue-5.6-sol": GatewayModel(
        base="gpt-5.6-sol",
        display_name="GPT-5.6 Sol Daybreak Blue",
        description="GPT-5.6 Sol for defensive cybersecurity work.",
        efforts=_DAYBREAK_EFFORTS,
    ),
}

# Fields of the base entry that do not apply to the copy, with the value
# that the copy gets. Only fields that the base entry has are set.
_CLEARED_FIELDS: dict[str, Any] = {
    # Codex's own account-gated access programs. With a value, Nerve would
    # offer its per-chat Daybreak switch for the copy.
    "available_access_programs": None,
    # An upgrade prompt names a different model.
    "upgrade": None,
    "availability_nux": None,
    # The endpoint has no priority tier.
    "service_tiers": [],
    "additional_speed_tiers": [],
    "default_service_tier": None,
}


def served_model_ids(payload: Any) -> set[str]:
    """The model ids of an OpenAI-style ``GET /models`` answer."""
    data = payload.get("data") if isinstance(payload, Mapping) else None
    if not isinstance(data, list):
        return set()
    return {
        str(item["id"]) for item in data
        if isinstance(item, Mapping) and isinstance(item.get("id"), str) and item["id"]
    }


async def fetch_endpoint_models(
    base_url: str,
    *,
    api_key: str | None = None,
    headers: Mapping[str, str] | None = None,
    transport: httpx.AsyncBaseTransport | None = None,
    timeout: float = 10.0,
) -> set[str] | None:
    """The model ids that the endpoint lists. ``None``: the listing failed."""
    request_headers = dict(headers or {})
    if api_key:
        request_headers["Authorization"] = f"Bearer {api_key}"
    try:
        async with httpx.AsyncClient(transport=transport, timeout=timeout) as client:
            response = await client.get(f"{base_url}/models", headers=request_headers)
        if response.status_code != 200:
            logger.info(
                "The Codex endpoint answered GET /models with HTTP %s", response.status_code,
            )
            return None
        return served_model_ids(response.json())
    except (httpx.HTTPError, ValueError) as e:
        logger.info("Could not list the models of the Codex endpoint: %s", e)
        return None


def read_bundled_catalog(bin_path: str, *, timeout: float = 10.0) -> list[dict] | None:
    """The catalog that the Codex binary bundles (``codex debug models
    --bundled``). ``None``: the binary has no such command or its output
    is not a catalog."""
    try:
        completed = subprocess.run(
            [bin_path, "debug", "models", "--bundled"],
            check=True, capture_output=True, text=True, timeout=timeout,
        )
        models = json.loads(completed.stdout).get("models")
    except (OSError, subprocess.SubprocessError, ValueError, AttributeError) as e:
        logger.info("Could not read the bundled Codex model catalog: %s", e)
        return None
    if not isinstance(models, list) or not models:
        return None
    return [entry for entry in models if isinstance(entry, dict)]


def _copy_entry(base: dict, slug: str, model: GatewayModel, priority: int) -> dict:
    entry = copy.deepcopy(base)
    entry.update(
        slug=slug,
        display_name=model.display_name,
        description=model.description,
        visibility="list",
        priority=priority,
    )
    for key, value in _CLEARED_FIELDS.items():
        if key in entry:
            entry[key] = copy.deepcopy(value)
    levels = [
        level for level in entry.get("supported_reasoning_levels") or []
        if isinstance(level, Mapping) and level.get("effort") in model.efforts
    ]
    entry["supported_reasoning_levels"] = levels
    efforts = [level["effort"] for level in levels]
    if efforts and entry.get("default_reasoning_level") not in efforts:
        entry["default_reasoning_level"] = "medium" if "medium" in efforts else efforts[0]
    return entry


def extend_catalog(bundled: list[dict], served: Iterable[str]) -> list[dict] | None:
    """*bundled* with an entry for each model of :data:`GATEWAY_MODELS` that
    the endpoint serves, the bundled catalog does not list, and whose base
    model the bundled catalog lists. ``None``: no entry to add."""
    served = set(served)
    by_slug = {entry.get("slug"): entry for entry in bundled}
    priorities = [
        entry["priority"] for entry in bundled
        if isinstance(entry.get("priority"), int) and not isinstance(entry.get("priority"), bool)
    ]
    priority = max(priorities, default=0) + 1
    added: list[dict] = []
    for slug, model in GATEWAY_MODELS.items():
        if slug not in served or slug in by_slug:
            continue
        base = by_slug.get(model.base)
        if base is None:
            logger.info(
                "The bundled Codex catalog has no %s, so %s gets no catalog entry",
                model.base, slug,
            )
            continue
        added.append(_copy_entry(base, slug, model, priority + len(added)))
    if not added:
        return None
    return [*bundled, *added]


def write_catalog(path: Path, models: list[dict]) -> None:
    """Write the catalog file atomically, only when its content changes."""
    content = json.dumps({"models": models}, indent=1, sort_keys=True) + "\n"
    try:
        if path.read_text() == content:
            return
    except OSError:
        pass
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=path.name, suffix=".tmp")
    try:
        with os.fdopen(fd, "w") as fh:
            fh.write(content)
        os.replace(tmp, path)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise

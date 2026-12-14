"""Codex catalog entries for the models of an inference endpoint that Codex
does not bundle.

Codex knows a model through its catalog entry: base instructions, tools,
reasoning levels and context window. With ``codex.base_url``, Codex uses the
catalog that its binary bundles. That catalog does not list the Daybreak Blue
and Daybreak Red models that an inference gateway serves from Amazon Bedrock,
and the catalog of an older binary does not list a newer model such as
GPT-6.3 Astra. Codex then runs such a model on generic fallback metadata,
without the ``apply_patch`` tool and without reasoning levels, and Nerve's
model menu does not offer it.

:func:`extend_catalog` adds a copy of the bundled entry of the closest model
that the catalog lists. Nerve gives Codex the result with
``model_catalog_json``: the file replaces the bundled catalog, so it holds the
bundled entries too.
"""

from __future__ import annotations

import copy
import json
import logging
import os
import subprocess
import tempfile
from pathlib import Path
from typing import Any, NamedTuple

logger = logging.getLogger(__name__)


class GatewayModel(NamedTuple):
    """A model that the endpoint serves and the bundled catalog does not list."""

    base: str                         # slug of the bundled entry to copy
    display_name: str
    description: str
    context_window: int | None = None  # None: the context window of the base entry


GATEWAY_MODELS: dict[str, GatewayModel] = {
    # Codex bundles GPT-6.3 Astra from 0.177.3. For an older Codex, the copy
    # of GPT-6.2 Astra has the base instructions of GPT-6.2 Astra.
    "gpt-6.3-astra": GatewayModel(
        "gpt-6.2-astra", "GPT-6.3 Astra",
        "GPT-6.3 Astra for complex coding and professional work.",
    ),
    "gpt-daybreak-blue-6-sol": GatewayModel(
        "gpt-6-sol", "GPT-6 Sol Daybreak Blue",
        "GPT-6 Sol for defensive cybersecurity work.",
    ),
    "gpt-daybreak-blue-6-luna": GatewayModel(
        "gpt-6-luna", "GPT-6 Luna Daybreak Blue",
        "GPT-6 Luna for defensive cybersecurity work.",
    ),
    "gpt-daybreak-blue-5.6-sol": GatewayModel(
        "gpt-5.6-sol", "GPT-5.6 Sol Daybreak Blue",
        "GPT-5.6 Sol for defensive cybersecurity work.",
    ),
    # Codex's own Daybreak Red entry has a 372K context window. The gateway
    # sets 272K for GPT-5.6 Cyber (OpenAI's input limit, and the end of its
    # only price band), so that Codex compacts before that.
    "gpt-daybreak-red-5.6-cyber": GatewayModel(
        "gpt-daybreak-red-latest", "GPT-5.6 Cyber Daybreak Red",
        "GPT-5.6 Cyber for authorized cybersecurity research.",
        context_window=272_000,
    ),
}

# The efforts that the endpoint accepts (verified 2026-12-09: "ultra" gets
# HTTP 400). A copy keeps the levels of its base entry that are in this set.
_EFFORTS = frozenset({"none", "low", "medium", "high", "xhigh", "max"})

# Fields of the base entry that do not apply to a copy, and the value that the
# copy gets. Only fields that the base entry has are set.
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
    if model.context_window is not None:
        for key in ("context_window", "max_context_window"):
            if key in entry:
                entry[key] = model.context_window
    for key, value in _CLEARED_FIELDS.items():
        if key in entry:
            entry[key] = copy.deepcopy(value)
    levels = [
        level for level in entry.get("supported_reasoning_levels") or []
        if isinstance(level, dict) and level.get("effort") in _EFFORTS
    ]
    entry["supported_reasoning_levels"] = levels
    efforts = [level["effort"] for level in levels]
    if efforts and entry.get("default_reasoning_level") not in efforts:
        entry["default_reasoning_level"] = "medium" if "medium" in efforts else efforts[0]
    return entry


def extend_catalog(bundled: list[dict]) -> list[dict] | None:
    """*bundled* with an entry for each model of :data:`GATEWAY_MODELS` that
    it does not list and whose base entry it lists, after all of its own
    entries. ``None``: no entry to add."""
    by_slug = {entry.get("slug"): entry for entry in bundled}
    priority = 1 + max(
        (e["priority"] for e in bundled if isinstance(e.get("priority"), int)), default=0,
    )
    added: list[dict] = []
    for slug, model in GATEWAY_MODELS.items():
        if slug not in by_slug and model.base in by_slug:
            added.append(_copy_entry(by_slug[model.base], slug, model, priority + len(added)))
    return [*bundled, *added] if added else None


def write_catalog(path: Path, models: list[dict]) -> None:
    """Write the catalog file atomically: a Codex process can read it now."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=path.name, suffix=".tmp")
    try:
        with os.fdopen(fd, "w") as fh:
            json.dump({"models": models}, fh, indent=1)
        os.replace(tmp, path)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise

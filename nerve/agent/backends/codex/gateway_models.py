"""Codex catalog entries for the Daybreak Blue models of an inference endpoint.

Codex knows a model through its catalog entry: base instructions, tools,
reasoning levels and context window. With ``codex.base_url``, Codex uses the
catalog that its binary bundles. That catalog does not list the Daybreak Blue
models that an inference gateway serves from Amazon Bedrock. Codex then runs
such a model on generic fallback metadata, without the ``apply_patch`` tool
and without reasoning levels, and Nerve's model menu does not offer it.

:func:`extend_catalog` adds a copy of the bundled entry of the model that each
one is an edition of. Nerve gives Codex the result with ``model_catalog_json``:
the file replaces the bundled catalog, so it holds the bundled entries too.
"""

from __future__ import annotations

import copy
import json
import logging
import os
import subprocess
import tempfile
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

# Model id -> (slug of the bundled entry to copy, its display name).
GATEWAY_MODELS: dict[str, tuple[str, str]] = {
    "gpt-daybreak-blue-6-sol": ("gpt-6-sol", "GPT-6 Sol"),
    "gpt-daybreak-blue-6-luna": ("gpt-6-luna", "GPT-6 Luna"),
    "gpt-daybreak-blue-5.6-sol": ("gpt-5.6-sol", "GPT-5.6 Sol"),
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


def _copy_entry(base: dict, slug: str, name: str, priority: int) -> dict:
    entry = copy.deepcopy(base)
    entry.update(
        slug=slug,
        display_name=f"{name} Daybreak Blue",
        description=f"{name} for defensive cybersecurity work.",
        visibility="list",
        priority=priority,
    )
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
    for slug, (base, name) in GATEWAY_MODELS.items():
        if slug not in by_slug and base in by_slug:
            added.append(_copy_entry(by_slug[base], slug, name, priority + len(added)))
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

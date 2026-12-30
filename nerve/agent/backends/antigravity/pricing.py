"""Gemini token usage and turn cost for the Antigravity backend.

The harness reports CUMULATIVE usage for the conversation (``UsageMetadata``,
also across a resume), never a cost. The usage of a turn is the difference of
two snapshots. Gemini's ``prompt_token_count`` INCLUDES the cached subset, and
``thoughts_token_count`` is separate from ``candidates_token_count`` and bills
as output. Nerve's accounting keeps input and cache reads disjoint, so:

    input_tokens      = prompt - cached
    cache_read_tokens = cached
    output_tokens     = candidates + thoughts

The cost comes from the config price table (``antigravity.pricing``,
$/1M tokens, longest-substring match on the model name). An unknown model
has no cost, never an estimate.
"""

from __future__ import annotations

from typing import Any

from nerve.agent.backends.codex.pricing import compute_cost
from nerve.agent.backends.events import NormalizedUsage

_FIELDS = (
    "prompt_token_count",
    "cached_content_token_count",
    "candidates_token_count",
    "thoughts_token_count",
    "total_token_count",
)


def usage_counts(usage: Any) -> dict[str, int]:
    """The token counters of a ``UsageMetadata`` (or a dict), ``None`` -> 0."""
    out: dict[str, int] = {}
    for name in _FIELDS:
        value = usage.get(name) if isinstance(usage, dict) else getattr(usage, name, None)
        try:
            out[name] = max(0, int(value or 0))
        except (TypeError, ValueError):
            out[name] = 0
    return out


def usage_delta(before: dict[str, int], after: dict[str, int]) -> dict[str, int]:
    """``after - before`` per counter. A counter that went down (a reset)
    counts from zero."""
    delta: dict[str, int] = {}
    for name in _FIELDS:
        b, a = before.get(name, 0), after.get(name, 0)
        delta[name] = a - b if a >= b else a
    return delta


def normalize(delta: dict[str, int]) -> NormalizedUsage | None:
    """Nerve's usage of one turn, or ``None`` when the turn used no tokens."""
    if not any(delta.values()):
        return None
    prompt = delta.get("prompt_token_count", 0)
    cached = min(delta.get("cached_content_token_count", 0), prompt)
    return NormalizedUsage(
        input_tokens=prompt - cached,
        output_tokens=delta.get("candidates_token_count", 0) + delta.get("thoughts_token_count", 0),
        cache_read_tokens=cached,
        cache_creation_tokens=0,
        raw={"gemini": dict(delta)},
    )


def turn_cost(
    model: str | None, usage: NormalizedUsage | None, table: dict[str, dict[str, float]],
) -> float | None:
    """The USD cost of a turn, or ``None`` for a model without a price."""
    return compute_cost(model, usage, table)

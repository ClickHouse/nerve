"""The context window of a Claude session.

The Claude CLI compacts a conversation when its context gets as full as the
CLI's auto-compact window. Left alone, the CLI picks that window for the
model; on a model with a 1M context it can be well under 1M. Nerve can set it
in these places, the first that names a size wins:

* a cron job's ``context_window`` (``jobs.yaml``), for the job's sessions;
* a session's own pick (``POST`` and ``PATCH /api/sessions``, the web chat's
  composer and context popover), kept in the session's metadata under
  :data:`METADATA_KEY`;
* ``agent.context_window`` in the config, for every session.

With none of them the CLI decides, as before. A size is a number of tokens,
at least :data:`MIN_TOKENS`; the CLI caps it at the model's own window. It
reaches the CLI as ``CLAUDE_CODE_AUTO_COMPACT_WINDOW`` when the session's
runtime is built, so a change applies from the next build. Other backends
have no such setting.

A new session can be created with its pick. After that, only
:meth:`nerve.db.sessions.SessionStore.set_session_context_window` writes it,
so a metadata write from a stale copy cannot undo a change (see
``update_session_metadata``).
"""

from __future__ import annotations

import json
import re
from decimal import Decimal
from typing import Any

# The smallest window the CLI takes: it reads a smaller number as this one.
MIN_TOKENS = 100_000

# Where a session keeps its pick in ``sessions.metadata``.
METADATA_KEY = "context_window"

# Where a cron session keeps the size its job names (written at each run).
JOB_METADATA_KEY = "context_window_job"

# The environment variable of the Claude CLI that sets the window.
CLI_ENV = "CLAUDE_CODE_AUTO_COMPACT_WINDOW"

# The spellings of "leave it to the CLI".
_UNSET = frozenset({"", "auto", "default"})

_SIZE = re.compile(r"([0-9]+(?:\.[0-9]+)?)\s*([kKmM]?)")
_MULTIPLIER = {"": 1, "k": 1_000, "m": 1_000_000}


def parse_context_window(value: Any) -> int | None:
    """Read a context window as a number of tokens.

    ``None``, an empty string, ``auto`` and ``default`` mean that the CLI
    decides, and return ``None``. A size is a whole number of tokens
    (``600000``) or a number with ``k`` or ``M`` (``400k``, ``1M``,
    ``1.5m``). Anything else, and a size under :data:`MIN_TOKENS`, raises
    :class:`ValueError` with a message fit for an HTTP 400.
    """
    if value is None:
        return None
    # ``True`` is an int in Python, and ``context_window: yes`` is a typo.
    if isinstance(value, bool):
        raise ValueError(_problem(value))
    if isinstance(value, int):
        tokens = value
    elif isinstance(value, str):
        text = value.strip()
        if text.lower() in _UNSET:
            return None
        match = _SIZE.fullmatch(text)
        if match is None:
            raise ValueError(_problem(value))
        number, suffix = match.group(1), match.group(2).lower()
        # Decimal: 1.1 times a million is a whole number, which a float misses.
        scaled = Decimal(number) * _MULTIPLIER[suffix]
        if scaled != scaled.to_integral_value():
            raise ValueError(_problem(value))
        tokens = int(scaled)
    else:
        raise ValueError(_problem(value))
    if tokens < MIN_TOKENS:
        hint = (
            f" (for {tokens:,} thousand tokens write {tokens}k)"
            if 100 <= tokens <= 1000 else ""
        )
        raise ValueError(
            f"A context window is at least {MIN_TOKENS:,} tokens, got "
            f"{value!r}{hint}",
        )
    return tokens


def _problem(value: Any) -> str:
    return (
        f"Unknown context window {value!r}: use a number of tokens of at "
        f"least {MIN_TOKENS:,} (400k, 1M, 600000), or null for the default"
    )


def format_context_window(tokens: int | None) -> str:
    """A size as people write it: ``1M``, ``400k``; ``default`` for none."""
    if not tokens:
        return "default"
    if tokens >= 1_000_000 and tokens % 100_000 == 0:
        return f"{tokens / 1_000_000:g}M"
    if tokens % 1_000 == 0:
        return f"{tokens // 1_000}k"
    return str(tokens)


def _stored(metadata: Any, key: str) -> int | None:
    """The size under ``key`` in a session's metadata (a dict or its JSON
    text). ``None`` for no key, unreadable metadata or a value that is not a
    size."""
    if isinstance(metadata, str):
        try:
            metadata = json.loads(metadata or "{}")
        except (TypeError, ValueError):
            return None
    if not isinstance(metadata, dict):
        return None
    value = metadata.get(key)
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value if value >= MIN_TOKENS else None


def context_window_from_metadata(metadata: Any) -> int | None:
    """The session's own pick, or ``None`` for the default."""
    return _stored(metadata, METADATA_KEY)


def session_context_window(session: dict | None) -> int | None:
    """The pick a session row carries, or ``None`` for the default."""
    if not session:
        return None
    return context_window_from_metadata(session.get("metadata"))


def job_context_window(metadata: Any) -> int | None:
    """The size the session's cron job names, or ``None``."""
    return _stored(metadata, JOB_METADATA_KEY)


def requested_context_window(metadata: Any) -> int | None:
    """The size the session asks for: its cron job's, else its own pick.
    ``None`` leaves it to the configured default."""
    return job_context_window(metadata) or context_window_from_metadata(metadata)


def takes_context_window(backend: Any) -> bool:
    """Whether a backend's runtime takes a context window."""
    return bool(getattr(
        getattr(backend, "capabilities", None), "supports_context_window", False,
    ))


def lenient_context_window(value: Any, where: str, logger: Any) -> int | None:
    """:func:`parse_context_window` for a value of a config file: a value
    that is not a size is logged with ``where`` and read as none, so a typo
    never stops a start or a job."""
    try:
        return parse_context_window(value)
    except ValueError as e:
        logger.warning("%s: %s. The value is ignored.", where, e)
        return None

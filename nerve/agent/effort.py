"""Per-session reasoning effort.

A session can carry its own effort level, picked when the chat is created or
changed later (``POST``/``PATCH /api/sessions``). It lives in the session's
metadata under :data:`METADATA_KEY`; no key means Default, which is the
source default the engine has always used (``agent.effort``, or
``agent.cron_effort`` for cron and hook turns).

The engine passes the level to the runtime when it builds the session's
client. For Claude that is the CLI's ``--effort``, and sub-agents the CLI
starts inherit it unless a call or an agent definition asks for its own
level. Only :meth:`nerve.db.sessions.SessionStore.set_session_effort` writes
the key, so a metadata write from a stale copy cannot undo a change (see
``update_session_metadata``).

A session can also ask for :data:`PERSISTENT`, which is not a level but a
mode of the runtime: one turn stays open for hours, and the model waits and
reports inside it (Codex's Persistent mode). It is never a default: only a
session's own pick names it, and only for a backend and a model that offer it
(:func:`nerve.agent.session_options.check_persistent`).
"""

from __future__ import annotations

import json
from typing import Any

# The levels a session can pick, weakest first. The same vocabulary as
# ``agent.effort``; the Codex backend maps it through ``codex.effort_map``.
EFFORT_LEVELS: tuple[str, ...] = ("low", "medium", "high", "xhigh", "max")

# A session's pick that is a mode of the runtime instead of a level: see the
# module docstring. No configured default can name it (``agent.effort`` and
# ``agent.cron_effort`` take the levels above).
PERSISTENT = "persistent"

# Every value a session's pick can hold.
SESSION_EFFORTS: tuple[str, ...] = (*EFFORT_LEVELS, PERSISTENT)

# Where a session keeps its pick in ``sessions.metadata``.
METADATA_KEY = "effort"


def normalize_effort(value: Any) -> str | None:
    """Validate a requested effort.

    ``None`` and an empty string mean Default and return ``None``. A level is
    accepted in any case and with surrounding spaces, and so is
    :data:`PERSISTENT`: the caller then checks that the session can run it
    (:func:`nerve.agent.session_options.check_persistent`). Anything else
    raises :class:`ValueError` with a message fit for an HTTP 400.
    """
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError(
            f"effort must be one of {', '.join(EFFORT_LEVELS)}, or null for "
            "the default",
        )
    level = value.strip().lower()
    if not level:
        return None
    if level not in SESSION_EFFORTS:
        raise ValueError(
            f"Unknown effort {value!r}: use one of {', '.join(EFFORT_LEVELS)}, "
            "or null for the default",
        )
    return level


def effort_from_metadata(metadata: Any) -> str | None:
    """The effort stored in a session's metadata (a dict or its JSON text).

    Returns ``None`` (Default) for no key, unreadable metadata or a value
    that a session cannot pick.
    """
    if isinstance(metadata, str):
        try:
            metadata = json.loads(metadata or "{}")
        except (TypeError, ValueError):
            return None
    if not isinstance(metadata, dict):
        return None
    value = metadata.get(METADATA_KEY)
    return value if isinstance(value, str) and value in SESSION_EFFORTS else None


def session_effort(session: dict | None) -> str | None:
    """The effort a session row carries, or ``None`` for Default."""
    if not session:
        return None
    return effort_from_metadata(session.get("metadata"))

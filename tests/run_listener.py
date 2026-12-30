"""The listener of a fake ``engine.run``, as ``AgentEngine.run`` handles it."""

from __future__ import annotations

import contextlib
from collections.abc import Iterator
from typing import Any

from nerve.agent.streaming import broadcaster


@contextlib.contextmanager
def run_listener(kwargs: dict[str, Any]) -> Iterator[None]:
    """Put the run's ``listener`` on the session's channel for the block.

    ``AgentEngine.run`` does this while the run holds the session's run lock.
    A fake ``engine.run`` that broadcasts a turn streams it in the block, so
    that the channel's stream adapter gets the turn.
    """
    listener = kwargs.get("listener")
    if listener is None:
        yield
        return
    broadcaster.add_listener(kwargs["session_id"], listener)
    try:
        yield
    finally:
        broadcaster.remove_listener(kwargs["session_id"], listener)

"""Which MCP servers a session gets.

A session gets every enabled MCP server, unless its cron job says otherwise
(``jobs.yaml``): ``mcp_only`` names the servers it gets, ``mcp_exclude`` the
ones it does not. The choice is stamped into the session's metadata at each
run, so every client of the session follows it, also when a person continues
the run's chat. A session that the run starts (``session_create``) takes it
over.

Nerve's own server, ``nerve``, is no part of the choice: every session has it.
"""

from __future__ import annotations

import json
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

#: The key in a session's metadata: ``{"only": [...]}`` or ``{"exclude": [...]}``.
METADATA_KEY = "mcp_selection"

#: Nerve's own server, which every session has.
NERVE_SERVER = "nerve"


@dataclass(frozen=True)
class McpSelection:
    """``only``: the servers the session gets; ``None`` is no such limit, and
    an empty set is no server. ``exclude``: the servers it does not get."""

    only: frozenset[str] | None = None
    exclude: frozenset[str] = frozenset()

    def __bool__(self) -> bool:
        """Whether the selection limits anything."""
        return self.only is not None or bool(self.exclude)

    def allows(self, server: str) -> bool:
        if server == NERVE_SERVER:
            return True
        return server not in self.exclude and (self.only is None or server in self.only)

    def servers(self, servers: Iterable[Any]) -> list[Any]:
        """The server configs of *servers* that the session gets."""
        return [srv for srv in servers if self.allows(str(srv.name))]

    def allows_tool(self, tool_name: str) -> bool:
        """Whether the session can call *tool_name*. Only the tools of an MCP
        server (``mcp__<server>__<tool>``) are limited."""
        parts = tool_name.split("__", 2)
        if parts[0] != "mcp" or len(parts) < 3:
            return True
        return self.allows(parts[1])

    def to_metadata(self) -> dict[str, list[str]]:
        """The value for :data:`METADATA_KEY`; empty when nothing is limited."""
        if self.only is not None:
            return {"only": sorted(self.only)}
        return {"exclude": sorted(self.exclude)} if self.exclude else {}

    def describe(self) -> str:
        if self.only is not None:
            return f"only {', '.join(sorted(self.only)) or 'none'}"
        return f"all except {', '.join(sorted(self.exclude))}" if self.exclude else "all"


#: Every server: what a session without a choice gets.
ALL_SERVERS = McpSelection()


def parse_selection(only: Any, exclude: Any) -> McpSelection:
    """The selection that ``mcp_only`` and ``mcp_exclude`` of a job make.

    ``None`` is a key that is not there. Raises ValueError for a value that
    is not a list of names, for both keys together and for an ``exclude``
    that names Nerve's own server.
    """
    if only is not None and exclude is not None:
        raise ValueError("'mcp_only' and 'mcp_exclude' cannot be used together")
    names = {}
    for key, value in (("mcp_only", only), ("mcp_exclude", exclude)):
        if value is None:
            continue
        if not isinstance(value, (list, tuple)) or not all(
            isinstance(name, str) and name.strip() for name in value
        ):
            raise ValueError(f"{key!r} must be a list of MCP server names, got {value!r}")
        names[key] = frozenset(name.strip() for name in value)
    if NERVE_SERVER in names.get("mcp_exclude", ()):
        raise ValueError(
            "'mcp_exclude' cannot name 'nerve': every session has Nerve's own server"
        )
    return McpSelection(only=names.get("mcp_only"), exclude=names.get("mcp_exclude", frozenset()))


def selection_from_metadata(metadata: Any) -> McpSelection:
    """The selection in a session's metadata (a dict or its JSON text).

    A stored value that cannot be read gives no server: a limit is never
    dropped because its record is damaged.
    """
    if isinstance(metadata, str):
        try:
            metadata = json.loads(metadata or "{}")
        except (TypeError, ValueError):
            return ALL_SERVERS
    if not isinstance(metadata, dict) or METADATA_KEY not in metadata:
        return ALL_SERVERS
    stored = metadata[METADATA_KEY]
    try:
        selection = parse_selection(stored.get("only"), stored.get("exclude"))
    except (AttributeError, ValueError):
        selection = ALL_SERVERS
    return selection or McpSelection(only=frozenset())

"""Which MCP servers, and which other tools, a session gets.

A session gets every enabled MCP server, unless its cron job (``jobs.yaml``) or
the person in the chat (``tool_access`` of the session) says otherwise: ``mcp_only`` names the servers it gets, ``mcp_exclude`` the
ones it does not. A job's choice is stamped into the session's metadata at each
run, so every client of the session follows it, also when a person continues
the run's chat. A fork, and a session that the agent starts
(``session_create``), take the choice over.

Nerve's own server, ``nerve``, is no part of that choice: every session has it.

``tools_only`` limits everything else: the runtime's built-in tools
(``Bash``, ``Read``, ...) and Nerve's own (``notify``, ...). It names the ones
the session gets, by the names that the Claude backend uses. It does not limit
the external servers. Only a backend with ``supports_tool_limit`` can keep to
it, and no other runs such a session.
"""

from __future__ import annotations

import json
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

#: The key in a session's metadata: ``{"only": [...]}`` or ``{"exclude": [...]}``,
#: and ``"tools": [...]`` for a limit on the other tools.
METADATA_KEY = "mcp_selection"

#: Nerve's own server, which every session has.
NERVE_SERVER = "nerve"


@dataclass(frozen=True)
class McpSelection:
    """``only``: the servers the session gets; ``None`` is no such limit, and
    an empty set is no server. ``exclude``: the servers it does not get.
    ``tools``: the built-in tools and the tools of Nerve that the session
    gets; ``None`` is no such limit."""

    only: frozenset[str] | None = None
    exclude: frozenset[str] = frozenset()
    tools: frozenset[str] | None = None

    def __bool__(self) -> bool:
        """Whether the selection limits anything."""
        return self.only is not None or bool(self.exclude) or self.tools is not None

    def allows(self, server: str) -> bool:
        if server == NERVE_SERVER:
            return True
        return server not in self.exclude and (self.only is None or server in self.only)

    def servers(self, servers: Iterable[Any]) -> list[Any]:
        """The server configs of *servers* that the session gets."""
        return [srv for srv in servers if self.allows(str(srv.name))]

    def allows_tool(self, tool_name: str) -> bool:
        """Whether the session can call *tool_name*, as the runtime names it:
        ``mcp__<server>__<tool>`` for the tools of an MCP server."""
        parts = tool_name.split("__", 2)
        if parts[0] != "mcp" or len(parts) < 3:
            return self.tools is None or tool_name in self.tools
        if parts[1] == NERVE_SERVER:
            return self.tools is None or parts[2] in self.tools
        return self.allows(parts[1])

    def refused(self, nerve_tools: Iterable[str]) -> set[str]:
        """The names among *nerve_tools*, tools of Nerve, that the session
        does not get."""
        return set() if self.tools is None else set(nerve_tools) - self.tools

    def to_metadata(self) -> dict[str, list[str]]:
        """The value for :data:`METADATA_KEY`; empty when nothing is limited."""
        stored = {}
        if self.only is not None:
            stored["only"] = sorted(self.only)
        elif self.exclude:
            stored["exclude"] = sorted(self.exclude)
        if self.tools is not None:
            stored["tools"] = sorted(self.tools)
        return stored

    def to_access(self) -> dict[str, list[str]] | None:
        """The selection under the keys of a job, as the API shows it;
        ``None`` when nothing is limited."""
        stored = self.to_metadata()
        return {
            key: stored[name] for key, name in (
                ("mcp_only", "only"), ("mcp_exclude", "exclude"), ("tools_only", "tools"),
            ) if name in stored
        } or None

    def describe(self) -> str:
        """The servers, and the other tools when they are limited, in words."""
        if self.tools is None:
            return self._servers_in_words()
        return f"{self._servers_in_words()}; other tools: {', '.join(sorted(self.tools)) or 'none'}"

    def _servers_in_words(self) -> str:
        if self.only is not None:
            return f"only {', '.join(sorted(self.only)) or 'none'}"
        return f"all except {', '.join(sorted(self.exclude))}" if self.exclude else "all"


#: Every server: what a session without a choice gets.
ALL_SERVERS = McpSelection()

#: No server and no tool but Nerve's own server, which offers no tool then:
#: what a session whose stored choice cannot be read gets.
NOTHING = McpSelection(only=frozenset(), tools=frozenset())


def parse_selection(only: Any, exclude: Any, tools: Any = None) -> McpSelection:
    """The selection that ``mcp_only``, ``mcp_exclude`` and ``tools_only`` of
    a job make.

    ``None`` is a key that is not there. Raises ValueError for a value that
    is not a list of names, for both keys together and for an ``exclude``
    that names Nerve's own server.
    """
    if only is not None and exclude is not None:
        raise ValueError("'mcp_only' and 'mcp_exclude' cannot be used together")
    names = {}
    for key, value in (("mcp_only", only), ("mcp_exclude", exclude), ("tools_only", tools)):
        if value is None:
            continue
        if not isinstance(value, (list, tuple)) or not all(
            isinstance(name, str) and name.strip() for name in value
        ):
            raise ValueError(f"{key!r} must be a list of names, got {value!r}")
        names[key] = frozenset(name.strip() for name in value)
    if NERVE_SERVER in names.get("mcp_exclude", ()):
        raise ValueError(
            "'mcp_exclude' cannot name 'nerve': every session has Nerve's own server"
        )
    return McpSelection(
        only=names.get("mcp_only"), exclude=names.get("mcp_exclude", frozenset()),
        tools=names.get("tools_only"),
    )


def parse_access(value: Any) -> McpSelection:
    """The selection of a ``tool_access`` value of the API: an object with the
    keys of a job, or ``None`` for no limit. Raises ValueError for anything
    else, so a misspelled key never leaves a session without its limit."""
    if value is None:
        return ALL_SERVERS
    if not isinstance(value, dict):
        raise ValueError("'tool_access' must be an object or null")
    unknown = sorted(set(value) - {"mcp_only", "mcp_exclude", "tools_only"})
    if unknown:
        raise ValueError(f"Unknown key of 'tool_access': {', '.join(map(str, unknown))}")
    return parse_selection(
        value.get("mcp_only"), value.get("mcp_exclude"), value.get("tools_only"),
    )


def takes_tool_limit(backend: Any) -> bool:
    """Whether a backend can keep to :attr:`McpSelection.tools`."""
    return bool(getattr(
        getattr(backend, "capabilities", None), "supports_tool_limit", False,
    ))


def selection_from_metadata(metadata: Any) -> McpSelection:
    """The selection in a session's metadata (a dict or its JSON text).

    A stored value that cannot be read gives no server and no tool: a limit is
    never dropped because its record is damaged. So does metadata that cannot
    be read as a whole, which may hold a limit too. No metadata (``None`` or
    empty text) is no limit.
    """
    if isinstance(metadata, str):
        try:
            metadata = json.loads(metadata or "{}")
        except (TypeError, ValueError):
            return NOTHING
    if metadata is None:
        return ALL_SERVERS
    if not isinstance(metadata, dict):
        return NOTHING
    if METADATA_KEY not in metadata:
        return ALL_SERVERS
    stored = metadata[METADATA_KEY]
    try:
        selection = parse_selection(
            stored.get("only"), stored.get("exclude"), stored.get("tools"),
        )
    except (AttributeError, ValueError):
        selection = ALL_SERVERS
    return selection or NOTHING

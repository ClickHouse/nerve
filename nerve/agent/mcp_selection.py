"""Which MCP servers, and which other tools, a session gets.

A session gets every enabled MCP server, unless its cron job (``jobs.yaml``) or
the person in the chat (``tool_access`` of the session) says otherwise: ``mcp_only`` names the servers it gets, ``mcp_exclude`` the
ones it does not. A job's choice is stamped into the session's metadata at each
run, so every client of the session follows it, also when a person continues
the run's chat. A fork, and a session that the agent starts
(``session_create``), take the choice over.

Nerve's own server, ``nerve``, is no part of that choice: every session has it.

``mcp_tools_exclude`` turns off single tools of the servers the session gets,
by server: ``{"chrome": ["browser_run_code_unsafe"]}``. The names are the
server's own. It cannot name ``nerve``: ``tools_only`` limits Nerve's tools.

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
#: ``"tools": [...]`` for a limit on the other tools, and
#: ``"tool_exclude": {server: [...]}`` for the tools of servers turned off.
METADATA_KEY = "mcp_selection"

#: The keys of a job, and of a chat's ``tool_access``, in this order.
ACCESS_KEYS = ("mcp_only", "mcp_exclude", "tools_only", "mcp_tools_exclude")

#: Nerve's own server, which every session has.
NERVE_SERVER = "nerve"


@dataclass(frozen=True)
class McpSelection:
    """``only``: the servers the session gets; ``None`` is no such limit, and
    an empty set is no server. ``exclude``: the servers it does not get.
    ``tools``: the built-in tools and the tools of Nerve that the session
    gets; ``None`` is no such limit. ``tool_exclude``: the tools of servers
    that the session does not get, as ``(server, tools)`` pairs sorted by
    server, each with at least one tool."""

    only: frozenset[str] | None = None
    exclude: frozenset[str] = frozenset()
    tools: frozenset[str] | None = None
    tool_exclude: tuple[tuple[str, frozenset[str]], ...] = ()

    def __bool__(self) -> bool:
        """Whether the selection limits anything."""
        return (
            self.only is not None or bool(self.exclude) or self.tools is not None
            or bool(self.tool_exclude)
        )

    def allows(self, server: str) -> bool:
        if server == NERVE_SERVER:
            return True
        return server not in self.exclude and (self.only is None or server in self.only)

    def servers(self, servers: Iterable[Any]) -> list[Any]:
        """The server configs of *servers* that the session gets."""
        return [srv for srv in servers if self.allows(str(srv.name))]

    def excluded_tools(self, server: str) -> frozenset[str]:
        """The tools of *server* that the session does not get."""
        return dict(self.tool_exclude).get(server, frozenset())

    def disallowed(self) -> list[str]:
        """The tools turned off of the servers that the session gets, as the
        runtime names them (``mcp__<server>__<tool>``), sorted."""
        return sorted(
            f"mcp__{server}__{tool}"
            for server, tools in self.tool_exclude if self.allows(server)
            for tool in tools
        )

    def allows_tool(self, tool_name: str) -> bool:
        """Whether the session can call *tool_name*, as the runtime names it:
        ``mcp__<server>__<tool>`` for the tools of an MCP server."""
        parts = tool_name.split("__", 2)
        if parts[0] != "mcp" or len(parts) < 3:
            return self.tools is None or tool_name in self.tools
        if parts[1] == NERVE_SERVER:
            return self.tools is None or parts[2] in self.tools
        return self.allows(parts[1]) and parts[2] not in self.excluded_tools(parts[1])

    def refused(self, nerve_tools: Iterable[str]) -> set[str]:
        """The names among *nerve_tools*, tools of Nerve, that the session
        does not get."""
        return set() if self.tools is None else set(nerve_tools) - self.tools

    def tool_exclude_map(self) -> dict[str, list[str]]:
        """:attr:`tool_exclude` as ``{server: [tool, ...]}``, sorted."""
        return {server: sorted(tools) for server, tools in self.tool_exclude}

    def to_metadata(self) -> dict[str, Any]:
        """The value for :data:`METADATA_KEY`; empty when nothing is limited."""
        stored: dict[str, Any] = {}
        if self.only is not None:
            stored["only"] = sorted(self.only)
        elif self.exclude:
            stored["exclude"] = sorted(self.exclude)
        if self.tools is not None:
            stored["tools"] = sorted(self.tools)
        if self.tool_exclude:
            stored["tool_exclude"] = self.tool_exclude_map()
        return stored

    def to_access(self) -> dict[str, Any] | None:
        """The selection under the keys of a job, as the API shows it;
        ``None`` when nothing is limited."""
        stored = self.to_metadata()
        return {
            key: stored[name] for key, name in zip(
                ACCESS_KEYS, ("only", "exclude", "tools", "tool_exclude"), strict=True,
            ) if name in stored
        } or None

    def describe(self) -> str:
        """The servers, the tools of servers turned off, and the other tools
        when they are limited, in words."""
        words = self._servers_in_words()
        for server, tools in self.tool_exclude:
            words += f"; without {', '.join(sorted(tools))} of {server}"
        if self.tools is None:
            return words
        return f"{words}; other tools: {', '.join(sorted(self.tools)) or 'none'}"

    def _servers_in_words(self) -> str:
        if self.only is not None:
            return f"only {', '.join(sorted(self.only)) or 'none'}"
        return f"all except {', '.join(sorted(self.exclude))}" if self.exclude else "all"


#: Every server: what a session without a choice gets.
ALL_SERVERS = McpSelection()

#: No server and no tool but Nerve's own server, which offers no tool then:
#: what a session whose stored choice cannot be read gets.
NOTHING = McpSelection(only=frozenset(), tools=frozenset())


def _is_names(value: Any) -> bool:
    return isinstance(value, (list, tuple)) and all(
        isinstance(name, str) and name.strip() for name in value
    )


def parse_tool_exclude(value: Any) -> tuple[tuple[str, frozenset[str]], ...]:
    """The :attr:`McpSelection.tool_exclude` of a ``mcp_tools_exclude`` value:
    a map from server names to lists of tool names. ``None`` is a key that is
    not there; a server with an empty list is left out. Raises ValueError for
    any other shape and for Nerve's own server."""
    if value is None:
        return ()
    if not isinstance(value, dict) or not all(
        isinstance(server, str) and server.strip() for server in value
    ):
        raise ValueError(
            f"'mcp_tools_exclude' must map server names to lists of tool names, got {value!r}"
        )
    pairs: dict[str, frozenset[str]] = {}
    for server, tools in value.items():
        if not _is_names(tools):
            raise ValueError(
                f"'mcp_tools_exclude' of {server!r} must be a list of tool names, got {tools!r}"
            )
        name = server.strip()
        if name == NERVE_SERVER:
            raise ValueError(
                "'mcp_tools_exclude' cannot name 'nerve': 'tools_only' limits Nerve's tools"
            )
        names = pairs.get(name, frozenset()) | {tool.strip() for tool in tools}
        if names:
            pairs[name] = names
    return tuple(sorted(pairs.items()))


def parse_selection(
    only: Any, exclude: Any, tools: Any = None, tool_exclude: Any = None,
) -> McpSelection:
    """The selection that ``mcp_only``, ``mcp_exclude``, ``tools_only`` and
    ``mcp_tools_exclude`` of a job make.

    ``None`` is a key that is not there. Raises ValueError for a value that
    is not a list of names (a map of them for ``mcp_tools_exclude``), for
    both server keys together and for a key that names Nerve's own server
    where it cannot.
    """
    if only is not None and exclude is not None:
        raise ValueError("'mcp_only' and 'mcp_exclude' cannot be used together")
    names = {}
    for key, value in (("mcp_only", only), ("mcp_exclude", exclude), ("tools_only", tools)):
        if value is None:
            continue
        if not _is_names(value):
            raise ValueError(f"{key!r} must be a list of names, got {value!r}")
        names[key] = frozenset(name.strip() for name in value)
    if NERVE_SERVER in names.get("mcp_exclude", ()):
        raise ValueError(
            "'mcp_exclude' cannot name 'nerve': every session has Nerve's own server"
        )
    return McpSelection(
        only=names.get("mcp_only"), exclude=names.get("mcp_exclude", frozenset()),
        tools=names.get("tools_only"), tool_exclude=parse_tool_exclude(tool_exclude),
    )


def parse_access(value: Any) -> McpSelection:
    """The selection of a ``tool_access`` value of the API: an object with the
    keys of a job, or ``None`` for no limit. Raises ValueError for anything
    else, so a misspelled key never leaves a session without its limit."""
    if value is None:
        return ALL_SERVERS
    if not isinstance(value, dict):
        raise ValueError("'tool_access' must be an object or null")
    unknown = sorted(set(value) - set(ACCESS_KEYS))
    if unknown:
        raise ValueError(f"Unknown key of 'tool_access': {', '.join(map(str, unknown))}")
    return parse_selection(*(value.get(key) for key in ACCESS_KEYS))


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
            stored.get("tool_exclude"),
        )
    except (AttributeError, ValueError):
        selection = ALL_SERVERS
    return selection or NOTHING

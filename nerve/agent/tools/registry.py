"""Runtime-agnostic tool registry — core types.

This module defines the data structures every tool handler operates on,
independent of any specific runtime (Claude Agent SDK, external MCP server,
JSON-RPC, etc.). Handlers receive a :class:`ToolContext` (carrying the
session and all collaborator references) and return a :class:`ToolResult`.

The previous design relied on module-level globals in ``nerve/agent/tools.py``
to pass workspace/db/engine references to handlers, which was unsafe under
concurrent sessions (notably the ``_current_session_id`` race). Routing all
state through ``ToolContext`` makes handlers pure functions of their inputs
and lets the same set of tools be served by multiple runtimes side-by-side.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, Awaitable, Callable, TYPE_CHECKING

from nerve import notes
from nerve.identity import Actor, ActorOrId, Attribution, actor_id_of

if TYPE_CHECKING:
    from nerve.agent.engine import AgentEngine
    from nerve.config import NerveConfig
    from nerve.db import Database
    from nerve.memory.memu_bridge import MemUBridge
    from nerve.memory.xmemory_bridge import XmemoryBridge
    from nerve.notifications.service import NotificationService
    from nerve.skills.manager import SessionSkillSet, SkillManager


@dataclass
class ToolContext:
    """Per-invocation context passed to every tool handler.

    Constructed once per session inside ``engine.run()`` (or once per MCP
    connection for the future external server) and threaded through every
    handler call. Handlers MUST NOT read state from anywhere else.

    Fields are concrete types rather than Protocols to keep call sites
    readable; tests construct ``ToolContext`` with mocks/None for fields a
    given handler doesn't need.

    ``actor`` performs the tool call: the system actor when the agent calls a
    tool, the person when an HTTP route invokes a handler. ``cause`` is the
    principal on whose behalf the call happens: for an agent tool call, the
    session's stored cause (``sessions.caused_by_actor_id``); for a route, the
    person. It is a fixed value, or a callable that returns the cause when a
    handler reads it. Read it through :attr:`cause_id` or :attr:`attribution`,
    never directly.

    ``skill_set`` is the session's read-only skills, taken when the engine
    built the session's system prompt; ``library_offer_install`` adds the
    skills that the person installs. ``None`` for a context that no session
    prompt made (an HTTP route, an external MCP client): the skill tools then
    read every skill live.

    ``is_session`` is ``False`` for an HTTP route. ``session_id`` is then only
    the name of the origin, also when a session has this ID.
    """

    session_id: str
    workspace: "Path | None" = None
    db: "Database | None" = None
    memory_bridge: "MemUBridge | None" = None
    xmemory_bridge: "XmemoryBridge | None" = None
    config: "NerveConfig | None" = None
    skill_manager: "SkillManager | None" = None
    skill_set: "SessionSkillSet | None" = None
    engine: "AgentEngine | None" = None
    notification_service: "NotificationService | None" = None
    runtime_metadata: dict[str, Any] = field(default_factory=dict)
    actor: Actor | None = None
    cause: "ActorOrId | Callable[[], ActorOrId | None] | None" = None
    is_session: bool = True

    @property
    def cause_id(self) -> str | None:
        """The cause actor ID at the time of the read, or ``None`` if unknown."""
        cause = self.cause() if callable(self.cause) else self.cause
        return actor_id_of(cause)

    @property
    def attribution(self) -> Attribution:
        """The pair that a write made by this tool call records."""
        return Attribution(
            actor_id=actor_id_of(self.actor), caused_by_actor_id=self.cause_id,
        )


@dataclass
class ToolResult:
    """Normalized return value from any handler.

    Adapters translate this to whichever wire format the runtime expects:
    the Claude Agent SDK takes ``{"content": [...], "is_error": bool}``,
    a future stdio MCP server emits ``CallToolResult``, and so on.

    ``content`` is a list of MCP content blocks — typically
    ``[{"type": "text", "text": "..."}]``.

    ``structured`` carries the same outcome as data, for in-process callers
    that need to branch on it — an HTTP route invoking a handler through
    the registry can read a task id or a duplicate list from here instead
    of parsing it back out of the prose. The tool adapters ignore it, so an
    agent sees identical behavior whether a handler sets it or not; text
    remains the contract for anything crossing the tool boundary.
    """

    content: list[dict]
    is_error: bool = False
    structured: dict | None = None

    @classmethod
    def text(
        cls,
        message: str,
        *,
        is_error: bool = False,
        structured: dict | None = None,
    ) -> "ToolResult":
        """Convenience: build a ToolResult wrapping a single text block."""
        return cls(
            content=[{"type": "text", "text": message}],
            is_error=is_error,
            structured=structured,
        )

    @property
    def text_content(self) -> str:
        """Flatten the content blocks back into plain text."""
        return "\n".join(
            block.get("text", "") for block in self.content
            if block.get("type") == "text"
        )

    def to_dict(self) -> dict:
        """Serialize to the dict shape Claude Agent SDK tools return."""
        return {"content": self.content, "is_error": self.is_error}


ToolHandler = Callable[[ToolContext, dict], Awaitable[ToolResult]]


@dataclass(frozen=True)
class ToolSpec:
    """Static metadata for a registered tool.

    A spec is a value object — no runtime state. Adapters consume specs to
    register tools with whichever protocol they speak.

    ``input_schema`` is a JSON Schema object stored at module level (not
    rebuilt per call) so we avoid the closure-allocation overhead the old
    decorator suffered from.

    ``composed`` says who defuses the result (:mod:`nerve.notes`). ``False``:
    the result can hold somebody's words anywhere, and :func:`for_model`
    defuses it before a model reads it. ``True``: the result can hold real
    notes, which a hosting platform wrote, so the handler defuses the rest of
    the text itself.
    """

    name: str
    description: str
    input_schema: dict
    handler: ToolHandler
    composed: bool = False


# A string of a JSON document, with its quotes.
_JSON_STRING = re.compile(r'"[^"\\]*(?:\\.[^"\\]*)*"')


def _defuse_json_string(match: re.Match[str], defuse: Callable[[str], str]) -> str:
    literal = match.group(0)
    value = json.loads(literal)
    safe = defuse(value)
    if safe == value:
        return literal
    # A string that was written in ASCII stays so. One with an escaped
    # surrogate must: alone, it cannot be sent as UTF-8.
    return json.dumps(safe, ensure_ascii=literal.isascii() or "\\ud" in literal.lower())


def defuse_text(text: str, defuse: Callable[[str], str] = notes.defuse) -> str:
    """``text`` of a tool defused (:func:`nerve.notes.defuse`, or ``defuse``
    in its place, such as :func:`nerve.notes.from_platform`). A JSON document
    stays one.

    The backslash of a defused text is no JSON escape, so in a JSON document
    each string (a value or a name) is defused as the text that it stands for.
    Everything else of the document, its layout included, stays as it is.
    """
    safe = defuse(text)
    if safe == text:
        return text
    try:
        json.loads(text)
    except (ValueError, RecursionError):
        return safe
    return _JSON_STRING.sub(lambda match: _defuse_json_string(match, defuse), text)


def for_model(spec: ToolSpec, result: ToolResult) -> ToolResult:
    """``result`` of the tool ``spec`` as a model gets it.

    Each text block is defused, unless the handler did that itself
    (``spec.composed``). A result with nothing to defuse is returned as it is.
    Every adapter that gives a result to a model calls this function.
    :meth:`ToolRegistry.invoke` does not: its callers read a result for people
    or for code.
    """
    if spec.composed:
        return result
    content = [
        {**block, "text": defuse_text(block["text"])}
        if block.get("type") == "text" and isinstance(block.get("text"), str) else block
        for block in result.content
    ]
    return result if content == result.content else replace(result, content=content)


class ToolRegistry:
    """Catalog of registered tool specs.

    The registry is built once at engine startup via :func:`build_default_registry`
    and queried per session when an adapter constructs a runtime-specific
    server. It is intentionally minimal — no lifecycle, no per-call state.
    """

    def __init__(self) -> None:
        self._specs: dict[str, ToolSpec] = {}

    def register(self, spec: ToolSpec) -> None:
        if spec.name in self._specs:
            raise ValueError(f"Tool {spec.name!r} already registered")
        self._specs[spec.name] = spec

    def get(self, name: str) -> ToolSpec | None:
        return self._specs.get(name)

    def list(self, *, include_hoa: bool = False) -> list[ToolSpec]:
        """Return all registered specs, optionally filtering HoA tools.

        HoA tools are only useful when ``config.houseofagents.enabled`` is
        true. The caller decides whether to include them so the SDK adapter
        can drop them from sessions where HoA is off (saves context tokens).
        """
        return [
            spec for spec in self._specs.values()
            if include_hoa or not spec.name.startswith("hoa_")
        ]

    def __contains__(self, name: str) -> bool:
        return name in self._specs

    def __len__(self) -> int:
        return len(self._specs)

    async def invoke(
        self, name: str, ctx: ToolContext, args: dict,
    ) -> ToolResult:
        """Invoke a tool by name. Raises KeyError if not registered.

        This is the canonical entry point for callers outside the agent
        loop — HTTP routes, the future external MCP server, internal
        cross-tool dispatch — so the handler signature stays uniform.
        """
        spec = self._specs.get(name)
        if spec is None:
            raise KeyError(f"Unknown tool: {name!r}")
        return await spec.handler(ctx, args)

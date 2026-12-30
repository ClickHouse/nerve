"""The session search of a person's MCP client: ``session_search``.

``session_search(query?, include_archived, limit)`` finds the sessions of
the agent that the web panel lists, the most recently updated first: the
sessions of each member and of each source (the web chat, channels, plans,
workflow runs, and the system sessions of cron jobs and hooks). An archived
session only with ``include_archived``, also an archived cron or hook
session, which the archived list of the web panel leaves out. With ``query``,
a session matches when its title, or the text of one of its user or
assistant messages, contains the query (see
:meth:`nerve.db.sessions.SessionStore.find_sessions`).
The IDs that it returns work with ``agent_send`` and ``agent_session`` (see
:mod:`nerve.mcp_server.handoff`), which accept each of these sessions.

As the hand-off tools, the tool is not in the default registry: the agent's
own sessions do not get it, and the system prompt does not name it. The MCP
endpoint offers it only to a person's request whose limit names it
(``limited`` of :func:`~nerve.mcp_server.server.build_mcp_server`). A token
client and local mode do not get it.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from nerve.agent.tools.registry import ToolContext, ToolResult, ToolSpec
from nerve.mcp_server.handoff import (
    ONLY_FOR_A_PERSON,
    _json,
    _open_question,
    _person,
    _running,
)
from nerve.session_origin import session_origin

if TYPE_CHECKING:
    from nerve.agent.engine import AgentEngine

SESSION_SEARCH = "session_search"

QUERY_MAX_CHARS = 200
LIMIT_DEFAULT = 20
LIMIT_MAX = 50
EXCERPT_MAX_CHARS = 200

BAD_QUERY = f"The query must be 1 to {QUERY_MAX_CHARS} characters, not only spaces"
# SQLite's LIKE stops a pattern at U+0000.
NUL_IN_QUERY = "The query must not contain the character U+0000"


async def _entry(engine: "AgentEngine", row: dict) -> dict[str, Any]:
    """The result entry of a row of ``find_sessions``. The status fields are
    the ones of agent_session: ``running`` when a turn runs or waits in the
    queue, ``waiting_for_answer`` when a question is open."""
    session_id = row["id"]
    entry: dict[str, Any] = {
        "session_id": session_id,
        "title": row.get("title"),
        "source": row.get("source"),
        "trigger": session_origin(row).trigger,
        "created_by": row.get("created_by_name"),
        "updated_at": row.get("updated_at"),
        "message_count": row.get("message_count") or 0,
        "archived": row.get("status") == "archived",
        "running": _running(engine, session_id),
        "waiting_for_answer": await _open_question(engine.db, session_id) is not None,
    }
    if row.get("match") is not None:
        entry["match"] = row["match"]
    if row.get("excerpt") is not None:
        entry["excerpt"] = row["excerpt"]
    return entry


async def session_search_handler(ctx: ToolContext, args: dict) -> ToolResult:
    """Find sessions: see :data:`SESSION_SEARCH_SPEC`. Only for a person:
    another agent sees only the sessions that it created, so it gets no list
    of the others, also when its actor context names this tool."""
    if _person(ctx) is None or ctx.engine is None or ctx.db is None:
        return ToolResult.text(ONLY_FOR_A_PERSON, is_error=True)
    query = args.get("query")
    if query is not None:
        query = query.strip()
        if not 1 <= len(query) <= QUERY_MAX_CHARS:
            return ToolResult.text(BAD_QUERY, is_error=True)
        if "\x00" in query:
            return ToolResult.text(NUL_IN_QUERY, is_error=True)
    limit = min(max(int(args.get("limit", LIMIT_DEFAULT)), 1), LIMIT_MAX)
    rows, truncated = await ctx.db.find_sessions(
        query, include_archived=bool(args.get("include_archived", False)),
        limit=limit, excerpt_chars=EXCERPT_MAX_CHARS,
    )
    return _json({
        "sessions": [await _entry(ctx.engine, row) for row in rows],
        "truncated": truncated,
    })


# What include_archived adds beyond the archived list of the web panel.
_ARCHIVED_SYSTEM_SESSIONS = (
    "The result then also has the archived cron and hook sessions, which the "
    "archived list of the web panel leaves out: they open by their ID."
)

SESSION_SEARCH_SCHEMA = {
    "type": "object",
    "properties": {
        # The length limit applies after the strip, in the handler.
        "query": {
            "type": "string",
            "minLength": 1,
            "description": (
                "Text to find in the title of a session or in the text of its "
                f"messages: 1 to {QUERY_MAX_CHARS} characters without the spaces "
                "at the start and the end. A-Z and a-z are equal; % and _ are "
                "plain characters. Leave it out to get the newest sessions."
            ),
        },
        "include_archived": {
            "type": "boolean",
            "default": False,
            "description": (
                f"Also find archived sessions. {_ARCHIVED_SYSTEM_SESSIONS}"
            ),
        },
        "limit": {
            "type": "integer",
            "minimum": 1,
            "maximum": LIMIT_MAX,
            "default": LIMIT_DEFAULT,
            "description": f"The most sessions to return (1 to {LIMIT_MAX}).",
        },
    },
    "required": [],
    "additionalProperties": False,
}

SESSION_SEARCH_SPEC = ToolSpec(
    name=SESSION_SEARCH,
    description=(
        "Find sessions of the agent, the most recently updated first: the "
        "sessions of its web panel, of each member and of each source (the web "
        "chat, Slack, plans, workflow runs, cron jobs and other system "
        "sessions). With query, a session matches when its title or the text "
        "of one of its messages (from a person or from the agent) contains the "
        "query; without query, you get the newest sessions. Archived sessions "
        f"only with include_archived. {_ARCHIVED_SYSTEM_SESSIONS} "
        "Give a session_id to agent_send to "
        "continue the session, and to agent_session to read its status and "
        "last answer. Returns JSON: sessions, each with session_id, title, "
        "source, trigger, created_by, updated_at, message_count, archived, "
        "running and waiting_for_answer, and for a query match (title or "
        f"message) and, for message, an excerpt of at most {EXCERPT_MAX_CHARS} "
        "characters; truncated is true when more sessions match than limit."
    ),
    input_schema=SESSION_SEARCH_SCHEMA,
    handler=session_search_handler,
)

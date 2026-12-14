"""Authenticate external MCP requests against the gateway JWT.

The external MCP endpoint uses the same JWT secret and tokens as the web UI
(see :func:`nerve.gateway.auth.effective_jwt_secret`); there is no separate
credential store. A client (Codex, Claude Code, etc.) sends the JWT from
``POST /api/auth/login`` as an ``Authorization: Bearer <jwt>`` header or a
``?token=<jwt>`` query parameter. In external mode, only the header is read
(see :func:`query_token_accepted`).

There is no unauthenticated mode. Until startup pins a secret, every request
is refused, as in the web gateway.
"""

from __future__ import annotations

import logging
from urllib.parse import parse_qs

from fastapi import HTTPException
from starlette.types import Scope

from nerve.config import NerveConfig
from nerve.gateway.auth import (
    MCP_AUDIENCE,
    MCP_SESSION_CLAIM,
    NO_SECRET_DETAIL,
    decode_token,
    effective_jwt_secret,
    is_external_mode,
)

logger = logging.getLogger(__name__)


class McpAuthError(Exception):
    """Raised when MCP authentication fails.

    Distinct from :class:`HTTPException` so the caller decides whether
    to send a 401 ASGI response or wrap differently.
    """


QUERY_TOKEN_REFUSED_DETAIL = (
    "In external mode, the MCP endpoint reads a token only from the "
    "Authorization header, not from ?token="
)


def query_token_accepted() -> bool:
    """Whether the MCP endpoint reads a JWT from ``?token=``: in local mode only.

    In external mode, the gateway removes the Authorization header of each
    request from outside, so a JWT in that header comes from a process on
    this machine. The query goes through the gateway, and a request to a port
    of the machine has no actor context, so a JWT in the query can come from
    outside. The Codex backend, the Ultracode workers and the agent configs
    that ``external_agents`` writes send the header.
    """
    return not is_external_mode()


def _extract_token_from_scope(scope: Scope, *, query: bool = True) -> str:
    """Pull the JWT out of an ASGI scope: the Authorization header, then the
    ``token`` query parameter when *query* is true."""
    # Authorization header (case-insensitive search across the raw header list)
    for raw_name, raw_value in scope.get("headers", []):
        if raw_name.lower() == b"authorization":
            value = raw_value.decode("latin-1")
            if value.lower().startswith("bearer "):
                return value[7:].strip()
            return value.strip()

    if not query:
        return ""

    # ?token= query parameter — Codex CLI's HTTP MCP config supports this
    # via the URL itself, no header munging required.
    qs = scope.get("query_string", b"").decode("latin-1")
    if qs:
        token = parse_qs(qs).get("token", [""])[0]
        if token:
            return token

    return ""


def decode_mcp_token(token: str, jwt_secret: str) -> dict:
    """Decode a token for the MCP endpoint.

    Two token shapes are accepted:

    * ordinary gateway tokens (no ``aud``) — external clients (Codex CLI,
      Claude Code) that logged in via the web-UI flow; their tool calls
      attribute to satellite sessions.
    * session-bound tokens (``aud=nerve-mcp`` + ``nerve_session_id``) —
      minted by :func:`nerve.gateway.auth.create_mcp_session_token` for
      backend-managed agent subprocesses; their tool calls bind to the
      real engine session.

    PyJWT rejects an ``aud``-carrying token unless the audience is
    requested, and rejects an aud-less token when one is — hence the
    two-step decode.
    """
    try:
        return decode_token(token, jwt_secret)
    except HTTPException:
        pass
    # Not a plain token — try the MCP-audience shape (raises on failure).
    return decode_token(token, jwt_secret, audience=MCP_AUDIENCE)


def authenticate_mcp(scope: Scope, config: NerveConfig) -> dict:
    """Validate the JWT on an incoming MCP request.

    Returns the decoded JWT payload. Raises :class:`McpAuthError` on a
    missing or invalid token, on a token in the query in external mode, or
    when no signing secret is pinned yet.
    """
    secret = effective_jwt_secret(config)
    if not secret:
        raise McpAuthError(NO_SECRET_DETAIL)

    query = query_token_accepted()
    token = _extract_token_from_scope(scope, query=query)
    if not token:
        if not query and _extract_token_from_scope(scope):
            raise McpAuthError(QUERY_TOKEN_REFUSED_DETAIL)
        raise McpAuthError("Missing token")

    try:
        return decode_mcp_token(token, secret)
    except HTTPException as e:
        # decode_token raises FastAPI HTTPException; translate so the
        # caller doesn't need to import fastapi.
        raise McpAuthError(e.detail or "Invalid token")


def bound_session_id(payload: dict | None) -> str | None:
    """The engine session a decoded MCP token is bound to (or ``None``).

    Read from the audience and the session claim, never from the subject: a
    web session's ``sub`` is an account id and said nothing about binding even
    back when it was the fixed string ``user``. Only ``aud=nerve-mcp`` tokens
    carry the claim; a session token, a system token and a ``None`` payload all
    return ``None`` → satellite attribution.
    """
    if not payload:
        return None
    if payload.get("aud") != MCP_AUDIENCE:
        return None
    session_id = payload.get(MCP_SESSION_CLAIM)
    return str(session_id) if session_id else None

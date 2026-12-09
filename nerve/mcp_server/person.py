"""MCP calls from a person, in external mode.

In external mode, the gateway in front of Nerve names the person behind each
request in the actor context header (see :mod:`nerve.gateway.auth`). On the
MCP endpoint of the main listener, a request with that header is served as
the person that it names, when these conditions are true:

* ``auth.external.gateway_jwks_file`` is set, so that Nerve checks the header.
  :class:`~nerve.gateway.auth.ActorContextMiddleware` checks it when the
  request arrives. This module uses that outcome and does not check the
  assertion again: the replay cache would refuse it.
* The person signed in at the gateway with a personal API token: the
  ``source`` and ``authentication_method`` of the header are ``api`` and
  ``api_token``. A browser session of the person is refused.

Such a request carries no Nerve token, because the gateway removes the
``Authorization`` header of each request from outside. The client of a person
gets only :data:`PERSON_TOOLS`, in ``tools/list`` and in ``tools/call``. Its
tool calls run as the person, in the person's satellite session of that
client (see
:meth:`~nerve.mcp_server.session.SatelliteSessionResolver.resolve_person`).

A person has no MCP session. The stateless manager of the endpoint (see
:class:`~nerve.mcp_server.http.McpManagers`) serves each ``POST`` of a person
on its own: the endpoint admits each request, and keeps no state of the
person between two requests. A ``GET`` or a ``DELETE`` gets ``405``.

The loopback listener (:mod:`nerve.mcp_server.loopback`) refuses each request
with the header. In local mode, the main listener ignores the header.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from starlette.requests import Request
from starlette.types import Scope

from nerve.config import get_config
from nerve.gateway.auth import (
    ACTOR_CONTEXT_HEADER,
    NO_IDENTITY_DETAIL,
    ActorContextError,
    ActorKeysUnavailable,
    actor_context_credential,
    identity_store,
    resolve_external_actor,
)
from nerve.identity import Actor, ActorResolutionError

if TYPE_CHECKING:
    from mcp.server.context import ServerRequestContext

# The tools of a person's client. A tool that is not in this set is not listed
# and cannot be called for a person, also a tool that is added to the registry
# later. The tools that the configuration excludes
# (``config_excluded_tools``) stay excluded.
PERSON_TOOLS: frozenset[str] = frozenset({
    # Tasks
    "task_search",
    "task_list",
    "task_read",
    "task_create",
    "task_update",
    "task_comment",
    "task_done",
    "task_status_list",
    # Plans
    "plan_list",
    "plan_read",
    # Skills
    "skill_list",
    "skill_get",
    "skill_read_reference",
    # Hand-off: only a person's client gets them (nerve.mcp_server.handoff)
    "agent_send",
    "agent_session",
})

# The ``source`` and ``authentication_method`` of the actor context of a
# person's MCP request: a personal API token at the gateway.
PERSON_CREDENTIAL: tuple[str, str] = ("api", "api_token")

PERSON_CREDENTIAL_DETAIL = "A person can call the MCP endpoint only with an API token"
NO_KEY_FILE_DETAIL = (
    "A person can call the MCP endpoint only when Nerve checks the actor "
    "context; set auth.external.gateway_jwks_file"
)
LOOPBACK_DETAIL = f"This listener does not accept the {ACTOR_CONTEXT_HEADER} header"
PERSON_METHOD_DETAIL = (
    "A person's MCP client sends each request with POST: the endpoint keeps "
    "no MCP session for a person"
)

# The key of the person of an admitted request, in the ASGI scope state. Only
# bind_person writes it, after admit_person accepted the request.
PERSON_STATE = "nerve_mcp_person"

_HEADER = ACTOR_CONTEXT_HEADER.lower().encode("latin-1")


class PersonRefused(Exception):
    """A request with an actor context that the MCP endpoint does not serve."""

    def __init__(self, status: int, detail: str) -> None:
        super().__init__(detail)
        self.status = status
        self.detail = detail


def actor_context_values(scope: Scope) -> list[str]:
    """Each actor context header of the request in *scope*."""
    return [
        value.decode("latin-1")
        for key, value in scope.get("headers", [])
        if key.lower() == _HEADER
    ]


async def admit_person(scope: Scope, values: list[str]) -> Actor:
    """Return the person of an MCP request with the actor context *values*.

    The actor is resolved as for the web API
    (:func:`~nerve.gateway.auth.resolve_external_actor`), from the outcome of
    the check that the middleware made when the request arrived. Raises
    :class:`PersonRefused` with the response status: ``401`` for a header
    that fails the check or more than one header, ``403`` for a person who did
    not sign in with an API token and for an instance that does not check the
    header, ``503`` before startup completes and when the gateway's keys are
    not available.
    """
    if get_config().auth.external.gateway_jwks_file is None:
        raise PersonRefused(403, NO_KEY_FILE_DETAIL)
    store = identity_store()
    if store is None:
        raise PersonRefused(503, NO_IDENTITY_DETAIL)
    try:
        actor = await resolve_external_actor(store, values, Request(scope))
    except ActorKeysUnavailable as e:
        raise PersonRefused(503, str(e)) from e
    except ActorResolutionError as e:
        raise PersonRefused(401, str(e)) from e
    try:
        credential = actor_context_credential(values[0])
    except ActorContextError:  # pragma: no cover - resolved above, so readable
        credential = (None, None)
    if credential != PERSON_CREDENTIAL:
        raise PersonRefused(403, PERSON_CREDENTIAL_DETAIL)
    return actor


def bind_person(scope: Scope, actor: Actor) -> None:
    """Make the MCP request in *scope* act as *actor*.

    The tool calls of the request read the person with
    :func:`request_person`.
    """
    scope.setdefault("state", {})[PERSON_STATE] = actor


def request_person(rctx: "ServerRequestContext | Any | None") -> Actor | None:
    """The person that an MCP request acts as, or ``None`` for each other caller."""
    request = getattr(rctx, "request", None)
    scope = getattr(request, "scope", None)
    if not isinstance(scope, dict):
        return None
    state = scope.get("state")
    person = state.get(PERSON_STATE) if isinstance(state, dict) else None
    return person if isinstance(person, Actor) else None


def person_tool_limit(rctx: "ServerRequestContext | Any | None") -> frozenset[str] | None:
    """The tools that an MCP request can list and call.

    :data:`PERSON_TOOLS` for a person. ``None``, which is no limit, for each
    other caller.
    """
    return PERSON_TOOLS if request_person(rctx) is not None else None

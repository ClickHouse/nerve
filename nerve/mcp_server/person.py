"""MCP calls from a person, in external mode.

In external mode, the gateway in front of Nerve names the person behind each
request in the actor context header (see :mod:`nerve.gateway.auth`). On the
MCP endpoint of the main listener, a request with that header is served as
the person that it names, when these conditions are true:

* ``auth.external.gateway_jwks_file`` is set, so that Nerve checks the header.
  :class:`~nerve.gateway.auth.ActorContextMiddleware` checks it when the
  request arrives. This module uses that outcome and does not check the
  assertion again: the replay cache would refuse it.
* The header passed that check on this request. With
  ``auth.external.verification: log``, the web API uses a header that fails
  the check, but this endpoint refuses it for a person.
* The person signed in at the gateway with a personal API token: the
  ``source`` and ``authentication_method`` of the header are ``api`` and
  ``api_token``. A browser session of the person is refused.

Such a request carries no Nerve token, because the gateway removes the
``Authorization`` header of each request from outside. The gateway names the
tools of the person's client for the request in the ``mcp_tools`` member of
the header (see :func:`~nerve.gateway.auth.actor_context_mcp_tools`). The
client gets only those tools, in ``tools/list`` and in ``tools/call``, and no
tool when the member is absent. Nerve keeps no list of its own for a person.
Its tool calls run as the person, in the person's satellite session of the
client that the ``mcp_client`` member names, or of the client ``external``
when the member is absent (see
:func:`~nerve.gateway.auth.actor_context_mcp_client` and
:meth:`~nerve.mcp_server.session.SatelliteSessionResolver.resolve_person`).

A person has no MCP session. The stateless manager of the endpoint (see
:class:`~nerve.mcp_server.http.McpManagers`) serves each ``POST`` of a person
on its own: the endpoint admits each request, and keeps no state of the
person between two requests. A ``GET`` or a ``DELETE`` gets ``405``.

The gateway can also admit another agent on this endpoint, over an agent
link: the header then has the ``actor_kind`` ``agent``, and the ``source`` and
``authentication_method`` ``agent_link`` and ``agent_token``
(:data:`AGENT_CREDENTIAL`). Such a request is served as that agent, an actor of
kind ``agent``, in the same way: the tools of ``mcp_tools`` only, in the
agent's satellite session of the client (see
:meth:`~nerve.mcp_server.session.SatelliteSessionResolver.resolve_person`).
The credential must fit the kind: the person's pair with the kind ``agent``,
or the agent's pair with the kind ``human``, is refused. The rest of this
module says "person" for both. No other route serves an agent (see
:func:`~nerve.gateway.auth.resolve_external_actor`).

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
    ACTOR_CONTEXT_STATE,
    NO_IDENTITY_DETAIL,
    ActorContextError,
    ActorKeysUnavailable,
    actor_context_credential,
    actor_context_mcp_client,
    actor_context_mcp_tools,
    actor_context_verified,
    identity_store,
    resolve_external_actor,
)
from nerve.gateway.actor_context import AGENT_CREDENTIAL
from nerve.identity import ACTOR_KIND_AGENT, Actor, ActorResolutionError

if TYPE_CHECKING:
    from mcp.server.context import ServerRequestContext

# The ``source`` and ``authentication_method`` of the actor context of a
# person's MCP request: a personal API token at the gateway.
PERSON_CREDENTIAL: tuple[str, str] = ("api", "api_token")

PERSON_CREDENTIAL_DETAIL = "A person can call the MCP endpoint only with an API token"
AGENT_CREDENTIAL_DETAIL = "Another agent can call the MCP endpoint only over an agent link"
NO_KEY_FILE_DETAIL = (
    "A person can call the MCP endpoint only when Nerve checks the actor "
    "context; set auth.external.gateway_jwks_file"
)
UNVERIFIED_DETAIL = (
    "A person can call the MCP endpoint only with an actor context that "
    "passes verification; this one did not pass, and "
    "auth.external.verification is log (see the server log)"
)
LOOPBACK_DETAIL = f"This listener does not accept the {ACTOR_CONTEXT_HEADER} header"
PERSON_METHOD_DETAIL = (
    "A person's MCP client sends each request with POST: the endpoint keeps "
    "no MCP session for a person"
)

# The keys of the person of an admitted request, of the tools of the person's
# client and of the client's name, in the ASGI scope state. Only bind_person
# writes them, after admit_person accepted the request.
PERSON_STATE = "nerve_mcp_person"
PERSON_TOOLS_STATE = "nerve_mcp_person_tools"
PERSON_CLIENT_STATE = "nerve_mcp_person_client"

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


async def admit_person(
    scope: Scope, values: list[str],
) -> tuple[Actor, frozenset[str], str | None]:
    """Return the person of an MCP request with the actor context *values*,
    the tools of the person's client, and the client's name.

    The actor is resolved as for the web API
    (:func:`~nerve.gateway.auth.resolve_external_actor`), from the outcome of
    the check that the middleware made when the request arrived. The tools
    are the names in the ``mcp_tools`` member of the same header, and none
    when the member is absent. The client's name is the ``mcp_client``
    member, or ``None`` when it is absent. Raises :class:`PersonRefused` with
    the response status: ``401`` for a header that fails the check, more than
    one header and an ``mcp_tools`` or ``mcp_client`` of another form,
    ``403`` for a header that ``verification: log`` lets through without a
    passed check (refused before the actor is resolved, so it changes no
    actor row), for a person who did not sign in with an API token, for an
    agent that did not come over an agent link and for an instance that does
    not check the header, ``503`` before startup
    completes and when the gateway's keys are not available.
    """
    if get_config().auth.external.gateway_jwks_file is None:
        raise PersonRefused(403, NO_KEY_FILE_DETAIL)
    store = identity_store()
    if store is None:
        raise PersonRefused(503, NO_IDENTITY_DETAIL)
    if _let_through_unchecked(scope):
        # Before the actor is resolved: a header that did not pass the check
        # adds or renames no actor_refs row.
        raise PersonRefused(403, UNVERIFIED_DETAIL)
    try:
        actor = await resolve_external_actor(
            store, values, Request(scope), allow_agent=True, before_write=_credential_fits,
        )
    except ActorKeysUnavailable as e:
        raise PersonRefused(503, str(e)) from e
    except ActorResolutionError as e:
        raise PersonRefused(401, str(e)) from e
    if not actor_context_verified(scope):
        # A request that the middleware did not check, and that the resolve
        # checked itself.
        raise PersonRefused(403, UNVERIFIED_DETAIL)
    try:
        credential = actor_context_credential(values[0])
    except ActorContextError:  # pragma: no cover - resolved above, so readable
        credential = (None, None)
    if credential != PERSON_CREDENTIAL and not actor.is_agent:
        raise PersonRefused(403, PERSON_CREDENTIAL_DETAIL)
    try:
        tools = actor_context_mcp_tools(values[0])
        client = actor_context_mcp_client(values[0])
    except ActorContextError as e:
        raise PersonRefused(401, str(e)) from e
    return actor, tools if tools is not None else frozenset(), client


def _credential_fits(kind: str, value: str) -> None:
    """Refuse an actor context whose credential does not fit its kind,
    before the actor is written: another agent only over an agent link, and
    a person never with the agent link's pair. The check of the header makes
    sure of it too, and this endpoint does not rely on that alone."""
    try:
        credential = actor_context_credential(value)
    except ActorContextError:  # pragma: no cover - read just before, so readable
        credential = (None, None)
    if kind == ACTOR_KIND_AGENT:
        if credential != AGENT_CREDENTIAL:
            raise PersonRefused(403, AGENT_CREDENTIAL_DETAIL)
    elif credential == AGENT_CREDENTIAL:
        raise PersonRefused(403, PERSON_CREDENTIAL_DETAIL)


def _let_through_unchecked(scope: Scope) -> bool:
    """Whether the middleware let the actor context of the request through
    without a passed check (``verification: log``): it left an identity, not
    an error, and no record of a passed check. A failed check in the other
    mode leaves its error, which the resolve raises (``401`` or ``503``)."""
    state = scope.get("state")
    outcome = state.get(ACTOR_CONTEXT_STATE) if isinstance(state, dict) else None
    return (
        outcome is not None
        and not isinstance(outcome, Exception)
        and not actor_context_verified(scope)
    )


def bind_person(
    scope: Scope, actor: Actor, tools: frozenset[str], client: str | None = None,
) -> None:
    """Make the MCP request in *scope* act as *actor*, with *tools* only,
    for the client named *client*.

    The tool calls of the request read the person with
    :func:`request_person`, the tools with :func:`person_tool_limit` and the
    client's name with :func:`request_client`.
    """
    state = scope.setdefault("state", {})
    state[PERSON_STATE] = actor
    state[PERSON_TOOLS_STATE] = tools
    state[PERSON_CLIENT_STATE] = client


def _request_state(rctx: "ServerRequestContext | Any | None") -> dict:
    """The ASGI scope state of the HTTP request of *rctx*, or an empty dict."""
    request = getattr(rctx, "request", None)
    scope = getattr(request, "scope", None)
    state = scope.get("state") if isinstance(scope, dict) else None
    return state if isinstance(state, dict) else {}


def request_person(rctx: "ServerRequestContext | Any | None") -> Actor | None:
    """The person that an MCP request acts as, or ``None`` for each other caller."""
    person = _request_state(rctx).get(PERSON_STATE)
    return person if isinstance(person, Actor) else None


def request_client(rctx: "ServerRequestContext | Any | None") -> str | None:
    """The name of the client of a person's MCP request, from the actor
    context, or ``None`` when it names none and for each other caller."""
    client = _request_state(rctx).get(PERSON_CLIENT_STATE)
    return client if isinstance(client, str) else None


def person_tool_limit(rctx: "ServerRequestContext | Any | None") -> frozenset[str] | None:
    """The tools that an MCP request can list and call.

    For a person, the tools that the actor context of the request names, and
    no tool when it names none. ``None``, which is no limit, for each other
    caller.
    """
    if request_person(rctx) is None:
        return None
    tools = _request_state(rctx).get(PERSON_TOOLS_STATE)
    return tools if isinstance(tools, frozenset) else frozenset()

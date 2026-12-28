"""Mount Nerve's MCP server on the gateway as a Streamable HTTP endpoint.

External MCP clients (Codex, Claude Code, Cursor) POST JSON-RPC frames
to ``/mcp/v1`` over HTTP with SSE for server→client streaming. The
:class:`StreamableHTTPSessionManager` from the MCP SDK handles transport
plumbing — session tracking, SSE framing, JSON-RPC validation — and
forwards parsed messages to a single :class:`mcp.server.Server` instance.
Two managers serve that server (:class:`McpManagers`): a stateful one, with
MCP sessions, for the callers with a token, and a stateless one for a
person's requests.

Two-step setup:

  1. :func:`mount_deferred` is called from ``create_app()`` and registers
     an ASGI sub-app at ``/mcp/v1`` whose body looks up the live manager
     from the supplied callable. Routes must be registered before the
     SPA catch-all in ``create_app``, but the manager only exists once
     the engine is built in the lifespan.
  2. :func:`build_manager` is called from the gateway lifespan once the
     engine is live; the returned manager's ``run()`` context owns the
     task group for in-flight connections and must stay open until
     shutdown.

Authentication wraps the manager: a missing or invalid JWT short-
circuits with 401 *before* any MCP frame is parsed, so an attacker
can't probe server capabilities anonymously.

In external mode, a request on the main listener with the gateway's actor
context is a person's request and carries no JWT. It is admitted, or
refused, by :mod:`nerve.mcp_server.person`, and served by the stateless
manager. The loopback listener (:mod:`nerve.mcp_server.loopback`) refuses
each request with that header.
"""

from __future__ import annotations

import contextlib
import json
import logging
from typing import TYPE_CHECKING, AsyncIterator, Awaitable, Callable

from mcp.server.context import ServerRequestContext
from mcp.server.lowlevel import Server
from mcp.server.streamable_http_manager import StreamableHTTPSessionManager
from starlette.types import Receive, Scope, Send

from nerve.agent.backends.base import config_excluded_tools
from nerve.agent.mcp_selection import selection_from_metadata
from nerve.agent.tools import ToolContext, ToolRegistry
from nerve.gateway.auth import (
    MCP_WORKER_CLAIM,
    effective_jwt_secret,
    identity_store,
    is_external_mode,
    resolve_actor_from_claims,
)
from nerve.identity import ActorResolutionError
from nerve.mcp_server.audit import build_audit_writer
from nerve.mcp_server.auth import (
    McpAuthError,
    authenticate_mcp,
    bound_session_id,
    decode_mcp_token,
    query_token_accepted,
)
from nerve.mcp_server.handoff import HANDOFF_SPECS
from nerve.mcp_server.person import (
    PERSON_METHOD_DETAIL,
    PersonRefused,
    actor_context_values,
    admit_person,
    bind_person,
    person_tool_limit,
    request_client,
    request_person,
)
from nerve.mcp_server.server import build_mcp_server
from nerve.mcp_server.session import SatelliteSessionResolver
from nerve.mcp_server.session_tools import SESSION_SEARCH_SPEC

if TYPE_CHECKING:
    from fastapi import FastAPI

    from nerve.agent.engine import AgentEngine
    from nerve.config import NerveConfig

logger = logging.getLogger(__name__)

async def _send_status(
    send: Send, status: int, message: str, *, allow: str | None = None,
) -> None:
    """Emit a small ASGI error response with a JSON body."""
    body = json.dumps({"error": message}).encode("utf-8")
    headers = [
        (b"content-type", b"application/json"),
        (b"content-length", str(len(body)).encode("ascii")),
    ]
    if status == 401:
        headers.append((b"www-authenticate", b'Bearer realm="nerve-mcp"'))
    if allow is not None:
        headers.append((b"allow", allow.encode("ascii")))
    await send({
        "type": "http.response.start",
        "status": status,
        "headers": headers,
    })
    await send({"type": "http.response.body", "body": body, "more_body": False})


def _resolve_client_info(
    rctx: ServerRequestContext | None,
) -> tuple[str | None, str | None, str | None]:
    """Read client metadata from the supplied MCP request context.

    Returns ``(client_name, mcp_session_id, request_path)`` — any field
    may be ``None`` if the corresponding data isn't available (e.g.
    during the very first ``initialize`` call the session may not yet
    have ``client_params``).

    mcp 2.x hands the request context to handlers as an argument rather
    than exposing it through a contextvar, so callers thread it down from
    the handler. ``None`` is accepted for callers with no live request.
    """
    if rctx is None:
        return None, None, None

    client_name: str | None = None
    if rctx.session and rctx.session.client_params:
        # mcp 2.x exposes the model fields as snake_case in Python; the wire
        # form is still camelCase (`clientInfo`) via the alias generator.
        info = rctx.session.client_params.client_info
        if info is not None:
            client_name = info.name

    request = rctx.request
    mcp_session_id: str | None = None
    path: str | None = None
    if request is not None:
        try:
            mcp_session_id = request.headers.get("mcp-session-id")
            path = request.url.path
        except AttributeError:
            pass

    return client_name, mcp_session_id, path


def _bound_identity_from_request(
    config: "NerveConfig",
    rctx: ServerRequestContext | None,
) -> tuple[str | None, dict[str, str]]:
    """Session id bound into the request's bearer token, if any.

    Backend-managed agent subprocesses (the Codex backend) authenticate
    with a session-bound token (``aud=nerve-mcp`` +
    ``nerve_session_id`` — see gateway.auth.create_mcp_session_token);
    their tool calls must attribute to the REAL engine session so
    notify/ask_user/memorize/task_* behave exactly like the in-process
    Claude MCP. Ordinary tokens return ``None`` → satellite attribution.

    The signature was already verified at the ASGI mount; this re-decode only
    extracts the signed claim — cheap HS256, per tool call. Actor resolution
    at the mount is an admission check; tool handling does not consume it.
    """
    secret = effective_jwt_secret(config)
    if not secret:
        return None, {}
    if rctx is None:
        return None, {}
    request = getattr(rctx, "request", None)
    if request is None:
        return None, {}
    token = ""
    try:
        auth_header = request.headers.get("authorization") or ""
        if auth_header.lower().startswith("bearer "):
            token = auth_header[7:].strip()
        if not token and query_token_accepted():
            token = request.query_params.get("token") or ""
    except AttributeError:
        return None, {}
    if not token:
        return None, {}
    try:
        payload = decode_mcp_token(token, secret)
    except Exception:
        return None, {}
    runtime: dict[str, str] = {}
    worker_id = payload.get(MCP_WORKER_CLAIM)
    if worker_id:
        runtime["worker_id"] = str(worker_id)
        runtime["runtime"] = "ultracode"
    return bound_session_id(payload), runtime


def _bound_session_from_request(
    config: "NerveConfig",
    rctx: ServerRequestContext | None,
) -> str | None:
    """Backward-compatible session-only view used by tests/callers."""
    return _bound_identity_from_request(config, rctx)[0]


def build_ctx_resolver(engine: "AgentEngine", resolver: SatelliteSessionResolver):
    """Build the per-call_tool ``ToolContext`` resolver closure.

    The Server's ``call_tool`` handler invokes this for every tool call,
    passing the request's ``ServerRequestContext``, to attribute the call
    to the correct session: a person's request (external mode, see
    :mod:`nerve.mcp_server.person`) runs as the person, in the person's
    satellite session of the client, which each request finds again (see
    :meth:`SatelliteSessionResolver.resolve_person`); a session-bound token
    (backend-managed agents) binds directly to its engine session;
    everything else goes through satellite attribution as the system
    actor. Per-call resolution is cheap: for a person, one read of the
    person's sessions of the client by an indexed prefix range; for other
    callers, the satellite session id is deterministic and the
    ``get_session`` / ``create_session`` check reads the indexed primary key.
    """

    async def _resolve(rctx: ServerRequestContext | None = None) -> ToolContext:
        person = request_person(rctx)
        actor = person if person is not None else engine.db.system_actor
        if person is not None:
            # The person's request carries no token to bind a session with,
            # and has no MCP session: each request stands alone. Its
            # satellite session is the one of the client that the actor
            # context names, else of the client "external".
            client = request_client(rctx)
            session_id = await resolver.resolve_person(person, client_name=client)
            runtime_metadata = {"runtime": client or "external"}
        else:
            session_id, runtime_metadata = _bound_identity_from_request(
                engine.config, rctx
            )
        if session_id is None:
            client_name, mcp_session_id, _ = _resolve_client_info(rctx)

            if mcp_session_id is None:
                # Stateless requests / pre-initialize calls can land here.
                # Fall back to a synthetic id so we still get a session row.
                mcp_session_id = "stateless"

            session_id = await resolver.resolve(
                client_name=client_name,
                mcp_session_id=mcp_session_id,
            )
            runtime_metadata = {
                "runtime": client_name or "external",
                "mcp_session_id": mcp_session_id,
            }

        # The call is the agent's change for the session's stored cause. A
        # satellite session stores none: its agent runs outside this instance.
        # A person's call is the person's change, and the person's satellite
        # session has the person as its cause.
        session = await engine.db.get_session(session_id)
        return ToolContext(
            session_id=session_id,
            workspace=engine.config.workspace,
            db=engine.db,
            memory_bridge=engine._memory_bridge,
            xmemory_bridge=engine._xmemory_bridge,
            config=engine.config,
            skill_manager=engine._skill_manager,
            # The session's read-only skills, when this process built the
            # session's prompt (a backend-managed agent). Else live.
            skill_set=engine.session_skill_set(session_id),
            engine=engine,
            notification_service=engine.notification_service,
            runtime_metadata=runtime_metadata,
            actor=actor,
            cause=(session or {}).get("caused_by_actor_id"),
        )

    return _resolve


class McpManagers:
    """The two session managers of the MCP endpoint, which serve one server.

    * :attr:`stateful`: the callers with a token (Codex sessions, Ultracode
      workers, clients on the machine). ``initialize`` opens an MCP session,
      and the requests that follow name it in ``Mcp-Session-Id``.
    * :attr:`stateless`: a person's requests, in external mode (see
      :mod:`nerve.mcp_server.person`). Each request stands alone. It opens
      no MCP session, and the endpoint keeps no state of the person between
      two requests.

    The mount chooses the manager by the caller that it admitted.
    """

    def __init__(self, server: Server) -> None:
        self.stateful = StreamableHTTPSessionManager(
            app=server,
            event_store=None,         # No resumability: see plan v2 rationale
            json_response=False,
            stateless=False,
        )
        self.stateless = StreamableHTTPSessionManager(
            app=server,
            event_store=None,
            json_response=False,
            stateless=True,
        )

    @contextlib.asynccontextmanager
    async def run(self) -> AsyncIterator[None]:
        """Run both managers. Enter and leave it in one task."""
        async with self.stateful.run(), self.stateless.run():
            yield

    async def handle_request(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Serve a request of a caller with a token."""
        await self.stateful.handle_request(scope, receive, send)

    async def handle_person_request(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Serve a request of an admitted person."""
        await self.stateless.handle_request(scope, receive, send)


def build_tool_limit(
    engine: "AgentEngine", registry: ToolRegistry, config: "NerveConfig",
) -> Callable[[ServerRequestContext], Awaitable[frozenset[str] | None]]:
    """What a request can list and call: for a person, the tools of the actor
    context (:func:`person_tool_limit`); for a token that is bound to an agent
    session (Codex, Antigravity, Ultracode workers), the tools that the session
    is limited to (``tools_only``, :mod:`nerve.agent.mcp_selection`). ``None``,
    no limit, for every other caller."""

    async def limit(rctx: ServerRequestContext) -> frozenset[str] | None:
        tools = person_tool_limit(rctx)
        if tools is not None:
            return tools
        session_id = _bound_session_from_request(config, rctx)
        if not session_id:
            return None
        session = await engine.db.get_session(session_id)
        tools = selection_from_metadata((session or {}).get("metadata")).tools
        if tools is None:
            return None
        # Only names of the registry: a limit must not add the tools that only
        # a person's client gets (``limited`` below).
        return tools & {spec.name for spec in registry.list(include_hoa=True)}

    return limit


def build_manager(
    engine: "AgentEngine",
    registry: ToolRegistry,
    config: "NerveConfig",
) -> McpManagers:
    """Construct the :class:`McpManagers` for the endpoint.

    The returned managers are **not** yet running: callers must enter
    their ``run()`` context (typically via the gateway lifespan) before
    any HTTP request can be handled.
    """
    resolver = SatelliteSessionResolver(engine.db)
    ctx_resolver = build_ctx_resolver(engine, resolver)
    audit_writer = build_audit_writer(engine.db)

    server = build_mcp_server(
        registry,
        ctx_resolver=ctx_resolver,
        audit_writer=audit_writer,
        include_hoa=config.mcp_endpoint.include_hoa,
        # Read off the engine's live config, not the snapshot above: a
        # Codex session takes its nerve tools from this endpoint, and its
        # tool list has to agree with the text of the system prompt that
        # names tools, which the same config builds. Satellite clients read
        # one list per connection.
        excluded=lambda: config_excluded_tools(engine.config, engine.library),
        # A person's client gets only the tools that the actor context of
        # the request names. Of the hand-off tools and session_search, which
        # no other caller gets, it also gets only the named ones. An agent
        # session with limited tools gets only those.
        allowed=build_tool_limit(engine, registry, config),
        limited=(*HANDOFF_SPECS, SESSION_SEARCH_SPEC),
    )
    return McpManagers(server)


def mount_deferred(
    app: "FastAPI",
    config: "NerveConfig",
    manager_getter: Callable[[], McpManagers | None],
) -> None:
    """Mount a deferred ASGI handler at the configured MCP path.

    The mount must happen during ``create_app()`` so it precedes the
    SPA catch-all route (``/{path:path}``). The handler body looks up
    the live manager via ``manager_getter`` each request — when the
    manager hasn't been built yet (between ``create_app`` and the
    lifespan starting), requests get a 503.

    In external mode, a request with the actor context header is a
    person's request (see :mod:`nerve.mcp_server.person`). The stateless
    manager serves its ``POST``, and each other method gets ``405``. The
    app must have :class:`~nerve.gateway.auth.ActorContextMiddleware`, as
    ``create_app()`` adds it, so that the header is checked once, when the
    request arrives. In local mode, the header has no effect. The loopback
    listener refuses the header before a request reaches this mount.
    """
    if not config.mcp_endpoint.enabled:
        return

    path = config.mcp_endpoint.path.rstrip("/") or "/mcp/v1"

    async def _serve_person(
        scope: Scope, receive: Receive, send: Send, contexts: list[str],
    ) -> None:
        try:
            person, tools, client = await admit_person(scope, contexts)
        except PersonRefused as e:
            await _send_status(send, e.status, e.detail)
            return
        if scope.get("method") != "POST":
            # A stream from the server (GET) and the end of an MCP session
            # (DELETE) need an MCP session, which a person does not have.
            await _send_status(send, 405, PERSON_METHOD_DETAIL, allow="POST")
            return
        manager = manager_getter()
        if manager is None:
            await _send_status(send, 503, "MCP server is starting up")
            return
        bind_person(scope, person, tools, client)
        await manager.handle_person_request(scope, receive, send)

    async def _mcp_asgi_app(scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":  # pragma: no cover - HTTP only
            await _send_status(send, 400, "MCP endpoint requires HTTP")
            return
        contexts = actor_context_values(scope)
        if contexts and is_external_mode():
            # A request that names a person never runs as the system actor:
            # it carries no token, and a token that it carries is not read.
            await _serve_person(scope, receive, send, contexts)
            return
        try:
            claims = authenticate_mcp(scope, config)
        except McpAuthError as e:
            await _send_status(send, 401, str(e))
            return

        # Who the frames that follow are attributed to. MCP and backend-agent
        # credentials are the agent acting on its own behalf, so they resolve
        # to the system principal; a person's own session token resolves to
        # them — and is refused here once their account is disabled, which a
        # signature check alone would never notice. In external mode, every
        # session token is refused here.
        store = identity_store()
        if store is None:
            await _send_status(send, 503, "MCP server is starting up")
            return
        try:
            await resolve_actor_from_claims(store, claims)
        except ActorResolutionError as e:
            await _send_status(send, 401, str(e))
            return

        manager = manager_getter()
        if manager is None:
            await _send_status(send, 503, "MCP server is starting up")
            return

        await manager.handle_request(scope, receive, send)

    app.mount(path, _mcp_asgi_app)
    logger.info("Mounted MCP server at %s (deferred manager)", path)


def mount_mcp_http(
    app: "FastAPI",
    engine: "AgentEngine",
    registry: ToolRegistry,
    config: "NerveConfig",
) -> McpManagers:
    """Build a manager AND mount it in one call (eager variant).

    Convenience for unit tests that want both steps in one expression.
    Production callers should prefer :func:`mount_deferred` +
    :func:`build_manager` so the lifespan controls the manager's
    ``run()`` context explicitly.
    """
    manager = build_manager(engine, registry, config)
    mount_deferred(app, config, lambda: manager)
    return manager

"""Gateway password and token authentication.

Signing uses the secret pinned at startup. Verified tokens are resolved against
the database on every request; a valid signature alone is not an identity.

The authentication mode is pinned at startup from ``NERVE_AUTH_MODE``. In
``external`` mode, the gateway names the person behind a request in the
``X-Nerve-Actor-Context`` header (see :func:`read_actor_context`), and local
logins and session tokens are not accepted.
"""

from __future__ import annotations

import base64
import binascii
import json
import logging
import os
import re
import sqlite3
from datetime import datetime, timedelta, timezone
from collections.abc import Callable
from typing import TYPE_CHECKING
from uuid import UUID, uuid4

import bcrypt
import jwt
from fastapi import Depends, HTTPException, Request, WebSocket
from starlette.types import ASGIApp, Receive, Scope, Send

from nerve.config import (
    EXTERNAL_VERIFICATION_LOG,
    ConfigError,
    ExternalAuthConfig,
    NerveConfig,
    get_config,
)
from nerve.db.accounts import ActorKindConflict
from nerve.gateway.actor_context import (
    ActorContextVerifier,
    AssertionRejected,
    KeysUnavailable,
)
from nerve.identity import (
    ACTOR_KIND_AGENT,
    ACTOR_KIND_HUMAN,
    Actor,
    ActorResolutionError,
    actor_for_account,
    actor_for_sole_account,
)

if TYPE_CHECKING:  # pragma: no cover - typing only
    from nerve.db import Database

logger = logging.getLogger(__name__)

JWT_ALGORITHM = "HS256"

# Fallback used only when auth.jwt_expiry_hours cannot be read.
DEFAULT_JWT_EXPIRY_HOURS = 720

# Session expiry acts as an idle timeout by refreshing active sessions.
REFRESH_AFTER_RATIO = 0.5

SESSION_TOKEN_HEADER = "X-Nerve-Token"

NO_SECRET_DETAIL = "No signing secret is in force; the gateway has not completed startup"

NO_IDENTITY_DETAIL = (
    "Identity storage is not available; the gateway has not completed startup"
)

MCP_AUDIENCE = "nerve-mcp"
MCP_SESSION_CLAIM = "nerve_session_id"
MCP_WORKER_CLAIM = "nerve_worker_id"

TOKEN_TYPE_CLAIM = "typ"
TOKEN_TYPE_SESSION = "session"
TOKEN_TYPE_SYSTEM = "system"

# Label only; the system actor is resolved from the database.
SYSTEM_SUBJECT = "agent-system"

# Pre-account browser sessions are accepted only for a sole account and are
# replaced on first use.
LEGACY_SUBJECT = "user"


# bcrypt accepts at most 72 bytes. Validate before calling it.
PASSWORD_MAX_BYTES = 72

# Work factor for new hashes. Existing hashes are accepted and upgraded after a
# successful login.
BCRYPT_COST = 12


class PasswordTooLongError(ValueError):
    """The password exceeds bcrypt's byte limit."""


def password_length_problem(plain: str) -> str | None:
    """Return a validation error for a password, or ``None``."""
    if not plain:
        return "A password is required"
    size = len(plain.encode("utf-8"))
    if size > PASSWORD_MAX_BYTES:
        return (
            f"That password is {size} bytes long; the maximum is "
            f"{PASSWORD_MAX_BYTES} bytes. Note that this is bytes rather than "
            "characters — accented letters and emoji cost two to four each."
        )
    return None


def hash_password(plain: str) -> str:
    """Hash a valid password for storage.

    Raises :class:`PasswordTooLongError` instead of truncating overlong input.
    """
    problem = password_length_problem(plain)
    if problem:
        raise PasswordTooLongError(problem)
    return bcrypt.hashpw(
        plain.encode("utf-8"), bcrypt.gensalt(rounds=BCRYPT_COST),
    ).decode("utf-8")


def bcrypt_cost(hashed: str) -> int | None:
    """Return a bcrypt hash's work factor, or ``None`` if invalid."""
    parts = (hashed or "").split("$")
    if len(parts) < 4 or not parts[1].startswith("2"):
        return None
    try:
        return int(parts[2])
    except ValueError:
        return None


def needs_rehash(hashed: str) -> bool:
    """Return whether a valid hash uses a different work factor."""
    cost = bcrypt_cost(hashed)
    return cost is not None and cost != BCRYPT_COST


def source_authenticates(credential_source: str, *, configured_password: bool) -> bool:
    """Return whether the account has a local or configured credential."""
    return credential_source == "local" or configured_password


def verify_password(plain: str, hashed: str) -> bool:
    """Verify a password, returning ``False`` for malformed hashes.

    Candidates are truncated to 72 bytes to preserve hashes created by bcrypt
    versions that silently truncated overlong passwords. New hashes reject such
    passwords in :func:`hash_password`.
    """
    if not hashed:
        return False
    try:
        return bcrypt.checkpw(
            (plain or "").encode("utf-8")[:PASSWORD_MAX_BYTES], hashed.encode("utf-8"),
        )
    except (ValueError, TypeError):
        return False


def session_expiry_hours() -> int:
    """Configured web-session lifetime, in hours (never below 1)."""
    try:
        hours = int(get_config().auth.jwt_expiry_hours)
    except Exception:  # config unreadable (very early boot / tests)
        hours = DEFAULT_JWT_EXPIRY_HOURS
    return max(1, hours)


# Keep signing stable across configuration reloads. A restart applies changes.
_pinned_jwt_secret: str = ""


def pin_jwt_secret(secret: str) -> None:
    """Pin the first non-empty signing secret for this process."""
    global _pinned_jwt_secret
    secret = secret or ""
    if not secret:
        return
    if _pinned_jwt_secret and _pinned_jwt_secret != secret:
        logger.warning(
            "A signing secret is already pinned for this process; a different one "
            "was offered and ignored. The secret is restart-only: restart to change it.",
        )
        return
    _pinned_jwt_secret = secret


def unpin_jwt_secret() -> None:
    """Clear the pinned secret for tests."""
    global _pinned_jwt_secret
    _pinned_jwt_secret = ""


def pinned_jwt_secret() -> str:
    """Return the process signing secret, or ``""`` before startup."""
    return _pinned_jwt_secret


def effective_jwt_secret(config: NerveConfig | None = None) -> str:
    """Return the pinned secret, or the configured secret before startup."""
    if _pinned_jwt_secret:
        return _pinned_jwt_secret
    cfg = config if config is not None else get_config()
    return cfg.auth.jwt_secret or ""


# How this instance learns who makes a request. ``local``: local accounts and
# session tokens. ``external``: the gateway names the person in the actor
# context header. Only the environment sets the mode, and only at startup.
AUTH_MODE_ENV = "NERVE_AUTH_MODE"
AUTH_MODE_LOCAL = "local"
AUTH_MODE_EXTERNAL = "external"
AUTH_MODES = (AUTH_MODE_LOCAL, AUTH_MODE_EXTERNAL)


def parse_auth_mode(value: str | None) -> str:
    """Parse an authentication mode, and refuse a mode that does not exist.

    Unset or blank is ``local``. An unknown value is an error and does not
    fall back to ``local``: an operator who asks for one mode must not get a
    different mode without notice.
    """
    if value is None:
        return AUTH_MODE_LOCAL
    text = str(value).strip().lower()
    if not text:
        return AUTH_MODE_LOCAL
    if text in AUTH_MODES:
        return text
    accepted = ", ".join(repr(mode) for mode in AUTH_MODES)
    raise ConfigError(
        f"{AUTH_MODE_ENV} must be one of {accepted}, got {value!r}. "
        f"Unset {AUTH_MODE_ENV} to run in local mode."
    )


def auth_mode_from_env() -> str:
    """Read and parse ``NERVE_AUTH_MODE``."""
    return parse_auth_mode(os.environ.get(AUTH_MODE_ENV))


# Pinned once by create_app(). A configuration reload does not read it.
_pinned_auth_mode: str | None = None


def pin_auth_mode(mode: str) -> None:
    """Pin the authentication mode for this process.

    A second pin of the same mode has no effect. A different mode raises
    :class:`ConfigError`, because the mode changes only with a restart.
    """
    global _pinned_auth_mode
    if mode not in AUTH_MODES:
        raise ValueError(f"unknown authentication mode {mode!r}")
    if _pinned_auth_mode is not None and _pinned_auth_mode != mode:
        raise ConfigError(
            f"The authentication mode {_pinned_auth_mode!r} is already pinned for "
            f"this process; {mode!r} was offered. Restart to change {AUTH_MODE_ENV}."
        )
    _pinned_auth_mode = mode


def unpin_auth_mode() -> None:
    """Clear the pinned authentication mode for tests."""
    global _pinned_auth_mode
    _pinned_auth_mode = None


def auth_mode() -> str:
    """Return the pinned mode, or the mode in the environment before startup.

    CLI commands such as ``nerve init`` and ``nerve doctor`` do not start the
    gateway, so they read the environment.
    """
    if _pinned_auth_mode is not None:
        return _pinned_auth_mode
    return auth_mode_from_env()


def is_external_mode() -> bool:
    """Whether the gateway names the person behind each request."""
    return auth_mode() == AUTH_MODE_EXTERNAL


def create_session_token(
    jwt_secret: str, account_id: str, expiry_hours: int | None = None,
) -> str:
    """Create a typed web-session JWT whose subject is an account id."""
    if not account_id:
        raise ValueError("a session token must name an account")
    hours = max(1, int(expiry_hours)) if expiry_hours else session_expiry_hours()
    now = datetime.now(timezone.utc)
    payload = {
        "exp": now + timedelta(hours=hours),
        "iat": now,
        "sub": account_id,
        TOKEN_TYPE_CLAIM: TOKEN_TYPE_SESSION,
    }
    return jwt.encode(payload, jwt_secret, algorithm=JWT_ALGORITHM)


def create_system_token(jwt_secret: str, *, ttl_seconds: int = 3600) -> str:
    """Mint a short-lived token for the instance acting on its own behalf."""
    now = datetime.now(timezone.utc)
    payload = {
        "iat": now,
        "exp": now + timedelta(seconds=max(60, int(ttl_seconds))),
        "jti": uuid4().hex,
        "sub": SYSTEM_SUBJECT,
        TOKEN_TYPE_CLAIM: TOKEN_TYPE_SYSTEM,
    }
    return jwt.encode(payload, jwt_secret, algorithm=JWT_ALGORITHM)


def is_legacy_session_token(payload: dict) -> bool:
    """Match the exact aud-less, pre-``typ`` browser-session shape."""
    return (
        not payload.get("aud")
        and payload.get(TOKEN_TYPE_CLAIM) is None
        and payload.get("sub") == LEGACY_SUBJECT
    )


def maybe_refresh_token(payload: dict, jwt_secret: str) -> str | None:
    """Refresh an account session after its refresh threshold."""
    if payload.get("aud") or payload.get(TOKEN_TYPE_CLAIM) != TOKEN_TYPE_SESSION:
        return None
    account_id = payload.get("sub")
    if not account_id:
        return None
    iat, exp = payload.get("iat"), payload.get("exp")
    if not isinstance(iat, (int, float)) or not isinstance(exp, (int, float)):
        return None
    lifetime = exp - iat
    if lifetime <= 0:
        return None
    age = datetime.now(timezone.utc).timestamp() - iat
    if age < lifetime * REFRESH_AFTER_RATIO:
        return None
    return create_session_token(jwt_secret, account_id)


def create_mcp_session_token(
    jwt_secret: str,
    session_id: str,
    *,
    ttl_seconds: int = 8 * 60 * 60,
    worker_id: str | None = None,
) -> str:
    """Mint a short-lived MCP token bound to a Nerve session."""
    now = datetime.now(timezone.utc)
    payload = {
        "iat": now,
        "exp": now + timedelta(seconds=max(60, int(ttl_seconds))),
        "jti": uuid4().hex,
        "sub": "backend-agent",
        TOKEN_TYPE_CLAIM: TOKEN_TYPE_SYSTEM,
        "aud": MCP_AUDIENCE,
        MCP_SESSION_CLAIM: session_id,
    }
    if worker_id:
        payload[MCP_WORKER_CLAIM] = worker_id
    return jwt.encode(payload, jwt_secret, algorithm=JWT_ALGORITHM)


def create_external_mcp_token(
    jwt_secret: str,
    *,
    ttl_seconds: int = 8 * 60 * 60,
) -> str:
    """Mint an MCP-only token without a bound Nerve session."""
    now = datetime.now(timezone.utc)
    payload = {
        "iat": now,
        "exp": now + timedelta(seconds=max(60, int(ttl_seconds))),
        "jti": uuid4().hex,
        "sub": "external-agent-mcp",
        TOKEN_TYPE_CLAIM: TOKEN_TYPE_SYSTEM,
        "aud": MCP_AUDIENCE,
    }
    return jwt.encode(payload, jwt_secret, algorithm=JWT_ALGORITHM)


def decode_token(
    token: str, jwt_secret: str, audience: str | None = None,
) -> dict:
    """Decode a JWT for the expected audience.

    The default accepts only tokens without an audience, keeping MCP tokens out
    of web authentication.
    """
    try:
        return jwt.decode(
            token, jwt_secret, algorithms=[JWT_ALGORITHM], audience=audience,
        )
    except jwt.ExpiredSignatureError:
        raise HTTPException(status_code=401, detail="Token expired")
    except jwt.InvalidTokenError:
        raise HTTPException(status_code=401, detail="Invalid token")


def get_token_from_request(request: Request) -> str:
    """Extract JWT token from Authorization header, query param, or cookie.

    What the client sent on purpose comes first, the ``nerve_token`` cookie
    last. A cookie belongs to a host name, not to a port, so a page on
    another port of this host can set one. Read first, a cookie that
    somebody else set would stand in for the valid token the web UI sends
    with every request: each request would be refused, and the person locked
    out of every Nerve on that host name until they delete the cookie by
    hand.
    """
    # Authorization header: what the web UI and API clients send
    auth = request.headers.get("Authorization", "")
    if auth.startswith("Bearer ") and auth[7:]:
        return auth[7:]

    # Query parameter (for <img src> and <a download> that can't set headers)
    token = request.query_params.get("token")
    if token:
        return token

    # Cookie: only when the request names no token itself
    token = request.cookies.get("nerve_token")
    if token:
        return token

    raise HTTPException(status_code=401, detail="Not authenticated")


def identity_store() -> "Database | None":
    """Return the request database, or ``None`` before startup completes."""
    from nerve.gateway.routes._deps import get_deps

    try:
        deps = get_deps()
    except RuntimeError:
        return None
    return getattr(deps, "db", None)


EXTERNAL_SESSION_DETAIL = (
    "Session tokens are not accepted in external mode; the gateway names the "
    "person behind each request"
)


async def resolve_actor_from_claims(store: "Database", claims: dict) -> Actor:
    """Resolve verified token claims to their current actor.

    In external mode, session tokens name no actor: only system and MCP
    tokens are accepted, and they give the system actor.
    """
    if claims.get("aud") == MCP_AUDIENCE:
        return store.system_actor

    token_type = claims.get(TOKEN_TYPE_CLAIM)
    if token_type == TOKEN_TYPE_SYSTEM:
        return store.system_actor
    is_session = token_type == TOKEN_TYPE_SESSION or is_legacy_session_token(claims)
    if is_session and is_external_mode():
        raise ActorResolutionError(EXTERNAL_SESSION_DETAIL)
    if token_type == TOKEN_TYPE_SESSION:
        return await actor_for_account(store, claims.get("sub"))
    if is_legacy_session_token(claims):
        return await actor_for_sole_account(store)

    raise ActorResolutionError("This credential names no actor")


# In external mode, the gateway sends the person behind a request in this
# header, as a compact JWS.
ACTOR_CONTEXT_HEADER = "X-Nerve-Actor-Context"

_BASE64URL = re.compile(r"[A-Za-z0-9_-]*")


class ActorContextError(ValueError):
    """The actor context header cannot be read."""


def _actor_context_claims(value: str) -> dict:
    """Return the payload of an actor context header, without a check.

    Raises :class:`ActorContextError` when the value is not a compact JWS
    with a base64url JSON object as its payload.
    """
    parts = value.split(".")
    if len(parts) != 3:
        raise ActorContextError("The actor context is not a compact JWS")
    segment = parts[1]
    if not _BASE64URL.fullmatch(segment):
        raise ActorContextError("The actor context payload is not base64url")
    try:
        claims = json.loads(base64.urlsafe_b64decode(segment + "=" * (-len(segment) % 4)))
    except (binascii.Error, ValueError, RecursionError) as e:
        # RecursionError: JSON that is nested too deeply to parse.
        raise ActorContextError("The actor context payload is not base64url JSON") from e
    if not isinstance(claims, dict):
        raise ActorContextError("The actor context payload is not a JSON object")
    return claims


def decode_actor_context(value: str) -> tuple[str, str | None]:
    """Return the principal ID and display name in an actor context header.

    The value is a compact JWS. This function decodes the payload and does
    not check the signature. Every reader of the header calls
    :func:`read_actor_context`, which checks the signature and the claims
    first when ``auth.external.gateway_jwks_file`` is set. Without it, Nerve
    trusts every caller that can reach it, and external mode needs the
    gateway to be the only caller.

    The principal ID is returned as a canonical lower-case UUID string.
    Raises :class:`ActorContextError` when the value cannot be read.
    """
    claims = _actor_context_claims(value)

    principal = claims.get("principal_id")
    if not isinstance(principal, str):
        raise ActorContextError("The actor context names no principal")
    try:
        principal_id = str(UUID(principal))
    except ValueError as e:
        raise ActorContextError("The actor context principal is not a UUID") from e

    profile = claims.get("profile")
    if profile is None:
        return principal_id, None
    if not isinstance(profile, dict):
        raise ActorContextError("The actor context profile is not a JSON object")
    display_name = profile.get("display_name")
    if display_name is None:
        return principal_id, None
    if not isinstance(display_name, str):
        raise ActorContextError("The actor context display name is not a string")
    try:
        # JSON can carry a lone UTF-16 surrogate, which SQLite cannot store.
        display_name.encode("utf-8")
    except UnicodeEncodeError as e:
        raise ActorContextError("The actor context display name is not valid UTF-8") from e
    return principal_id, display_name


def actor_context_credential(value: str) -> tuple[str | None, str | None]:
    """Return the ``source`` and ``authentication_method`` in an actor context header.

    They tell how the person signed in at the gateway: ``web`` and
    ``gateway_session`` for a browser session, ``api`` and ``api_token`` for
    a personal API token. A claim that is not a string is ``None``. As
    :func:`decode_actor_context`, this function does not check the
    signature: give it only a value that :func:`read_actor_context` accepted.
    Raises :class:`ActorContextError` when the value cannot be read.
    """
    claims = _actor_context_claims(value)
    source = claims.get("source")
    method = claims.get("authentication_method")
    return (
        source if isinstance(source, str) else None,
        method if isinstance(method, str) else None,
    )


def actor_context_kind(value: str) -> str:
    """Return the kind of actor that an actor context header names.

    ``agent`` when its ``actor_kind`` is ``agent``: another agent, which the
    gateway admits on the MCP endpoint only. ``human`` for each other value,
    as before the gateway named agents. With
    ``auth.external.gateway_jwks_file`` set, the check of the header lets
    only ``human`` and ``agent`` through (see
    :func:`nerve.gateway.actor_context.check_actor_kind`). As
    :func:`decode_actor_context`, this function does not check the
    signature. Raises :class:`ActorContextError` when the value cannot be
    read.
    """
    kind = _actor_context_claims(value).get("actor_kind")
    return ACTOR_KIND_AGENT if kind == ACTOR_KIND_AGENT else ACTOR_KIND_HUMAN


# The actor context member that names the tools of a person's MCP client for
# the request (see nerve.mcp_server.person). The gateway sets it only on a
# person's request to the MCP endpoint.
MCP_TOOLS_CLAIM = "mcp_tools"
MAXIMUM_MCP_TOOLS = 64
_MCP_TOOL_NAME = re.compile(r"[A-Za-z0-9_.-]{1,128}")


def actor_context_mcp_tools(value: str) -> frozenset[str] | None:
    """Return the tool names in the ``mcp_tools`` member of an actor context header.

    ``None`` when the member is absent. The member must be a JSON array of
    at most :data:`MAXIMUM_MCP_TOOLS` different strings, and each string
    must match ``[A-Za-z0-9_.-]{1,128}``. As
    :func:`decode_actor_context`, this function does not check the
    signature: give it only a value that :func:`read_actor_context` accepted.
    Raises :class:`ActorContextError` when the value cannot be read or the
    member has another form.
    """
    claims = _actor_context_claims(value)
    if MCP_TOOLS_CLAIM not in claims:
        return None
    names = claims[MCP_TOOLS_CLAIM]
    if not isinstance(names, list):
        raise ActorContextError("The actor context mcp_tools is not a JSON array")
    if len(names) > MAXIMUM_MCP_TOOLS:
        raise ActorContextError(
            f"The actor context mcp_tools has more than {MAXIMUM_MCP_TOOLS} names"
        )
    if not all(isinstance(name, str) and _MCP_TOOL_NAME.fullmatch(name) for name in names):
        raise ActorContextError("The actor context mcp_tools has a name that is not a tool name")
    tools = frozenset(names)
    if len(tools) != len(names):
        raise ActorContextError("The actor context mcp_tools has a name more than once")
    return tools


# The actor context member that names the client of a person's MCP request
# (for example ``claude-code``), on the requests that have ``mcp_tools``. The
# client says its name itself: it names the person's satellite session and
# grants nothing.
MCP_CLIENT_CLAIM = "mcp_client"
_MCP_CLIENT_NAME = re.compile(r"[A-Za-z0-9_.-]{1,64}")


def actor_context_mcp_client(value: str) -> str | None:
    """Return the client name in the ``mcp_client`` member of an actor context header.

    ``None`` when the member is absent. The member must be a string that
    matches ``[A-Za-z0-9_.-]{1,64}``. As :func:`decode_actor_context`, this
    function does not check the signature: give it only a value that
    :func:`read_actor_context` accepted. Raises :class:`ActorContextError`
    when the value cannot be read or the member has another form.
    """
    claims = _actor_context_claims(value)
    if MCP_CLIENT_CLAIM not in claims:
        return None
    name = claims[MCP_CLIENT_CLAIM]
    if not isinstance(name, str) or not _MCP_CLIENT_NAME.fullmatch(name):
        raise ActorContextError("The actor context mcp_client is not a client name")
    return name


NO_ACTOR_KEYS_DETAIL = (
    "The gateway's actor signing keys are not available; see the server log"
)


class ActorKeysUnavailable(ActorResolutionError):
    """No usable key set is loaded to check the actor context with."""


# The verifier of auth.external, made on first use and again when its key
# file, tenant or agent changes. Its replay cache lives as long as it does.
_actor_verifier: ActorContextVerifier | None = None


def actor_context_verifier(settings: ExternalAuthConfig) -> ActorContextVerifier:
    """Return the verifier for *settings*, which name a key file.

    Raises :class:`~nerve.gateway.actor_context.KeysUnavailable` when the
    settings cannot be used.
    """
    global _actor_verifier
    problems = settings.problems()
    if problems:
        raise KeysUnavailable("; ".join(problems))
    wanted = (settings.gateway_jwks_file, settings.tenant_id, settings.agent_id)
    verifier = _actor_verifier
    if verifier is None or (verifier.key_file, verifier.tenant_id, verifier.agent_id) != wanted:
        verifier = _actor_verifier = ActorContextVerifier(*wanted)
    return verifier


def reload_actor_context_keys() -> str | None:
    """Read the gateway key file of the actor context check again, for a reload.

    ``None`` in local mode or without ``auth.external.gateway_jwks_file``.
    Raises and keeps the current keys when the file cannot be used. Changed
    settings make a new verifier, which reads the file itself.
    """
    settings = get_config().auth.external
    if not is_external_mode() or settings.gateway_jwks_file is None:
        return None
    previous = _actor_verifier
    verifier = actor_context_verifier(settings)
    if verifier is previous:
        return f"{verifier.reload_keys()} gateway key(s)"
    if not verifier.key_count:
        raise KeysUnavailable(f"no usable key set was read from {verifier.key_file}")
    return f"{verifier.key_count} gateway key(s)"


def _request_target(scope: Scope) -> str:
    """The request-target that Nerve received: the raw path, and ``?`` and
    the query when the query is not empty."""
    raw_path = scope.get("raw_path") or scope["path"].encode("utf-8")
    target = raw_path.decode("latin-1")
    query = scope.get("query_string") or b""
    return f"{target}?{query.decode('latin-1')}" if query else target


def _check_actor_context(
    value: str, scope: Scope, settings: ExternalAuthConfig,
) -> tuple[str, str | None]:
    """Verify *value* against the request in *scope*, then decode it.

    When the check passes, the scope state of the request records it (see
    :func:`actor_context_verified`).
    """
    websocket = scope["type"] == "websocket"
    verified = False
    try:
        actor_context_verifier(settings).verify(
            value,
            method="GET" if websocket else scope["method"],
            target=_request_target(scope),
            websocket=websocket,
        )
        verified = True
    except (AssertionRejected, KeysUnavailable) as e:
        if settings.verification != EXTERNAL_VERIFICATION_LOG:
            logger.warning("%s refused: %s", ACTOR_CONTEXT_HEADER, e)
            if isinstance(e, KeysUnavailable):
                raise ActorKeysUnavailable(NO_ACTOR_KEYS_DETAIL) from None
            raise ActorContextError("The actor context failed verification") from None
        logger.warning(
            "%s check failed; it is used anyway, because "
            "auth.external.verification is log: %s", ACTOR_CONTEXT_HEADER, e,
        )
    identity = decode_actor_context(value)
    if verified:
        scope.setdefault("state", {})[ACTOR_CONTEXT_VERIFIED_STATE] = True
    return identity


# Where ActorContextMiddleware leaves the outcome of the check in the scope
# state: the principal ID and display name, or the error to raise.
ACTOR_CONTEXT_STATE = "nerve_actor_context"

# Where _check_actor_context records in the scope state that the actor context
# of the request passed the check. A header that ``verification: log`` lets
# through after a failed check has no record.
ACTOR_CONTEXT_VERIFIED_STATE = "nerve_actor_context_verified"


def actor_context_verified(scope: Scope) -> bool:
    """Return ``True`` when the actor context of the request in *scope* passed
    the check of the gateway's signature and claims on this request.

    ``False`` without ``auth.external.gateway_jwks_file``, and for a header
    that ``verification: log`` lets through after a failed check or without
    a usable key set.
    """
    state = scope.get("state")
    return isinstance(state, dict) and state.get(ACTOR_CONTEXT_VERIFIED_STATE) is True


class ActorContextMiddleware:
    """Check the actor context of each HTTP request when the request arrives.

    FastAPI reads the request body before it runs :func:`require_auth`, so a
    check there would see a slow upload only after its assertion expired.
    This check runs before the body is read, once, and leaves its outcome in
    the scope state for :func:`read_actor_context`. A request without
    exactly one header is left to :func:`require_auth`. A WebSocket upgrade
    has no body, and is checked when it is accepted.
    """

    _HEADER = ACTOR_CONTEXT_HEADER.lower().encode("latin-1")

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http":
            self._check(scope)
        await self.app(scope, receive, send)

    def _check(self, scope: Scope) -> None:
        settings = get_config().auth.external
        if settings.gateway_jwks_file is None:
            return
        values = [value for key, value in scope["headers"] if key == self._HEADER]
        if len(values) != 1:
            return
        try:
            outcome = _check_actor_context(values[0].decode("latin-1"), scope, settings)
        except (ActorContextError, ActorKeysUnavailable) as e:
            outcome = e
        scope.setdefault("state", {})[ACTOR_CONTEXT_STATE] = outcome


def read_actor_context(
    value: str, connection: Request | WebSocket,
) -> tuple[str, str | None]:
    """Return the principal ID and display name in a request's actor context.

    Without ``auth.external.gateway_jwks_file`` this is
    :func:`decode_actor_context`. With it, the gateway's signature and the
    claims are checked first, against *connection*, the request or the
    WebSocket upgrade (see :mod:`nerve.gateway.actor_context`):
    :class:`ActorContextMiddleware` checks an HTTP request when it arrives,
    and this function takes that outcome, or checks now. A failed check
    raises :class:`ActorContextError`, and a missing key set raises
    :class:`ActorKeysUnavailable`; the reason goes to the log only. With
    ``verification: log``, the failure is logged and the header is decoded
    without the check.
    """
    settings = get_config().auth.external
    if settings.gateway_jwks_file is None:
        return decode_actor_context(value)
    state = connection.scope.get("state") or {}
    if ACTOR_CONTEXT_STATE not in state:
        return _check_actor_context(value, connection.scope, settings)
    outcome = state[ACTOR_CONTEXT_STATE]
    if isinstance(outcome, Exception):
        raise outcome
    return outcome


AGENT_ACTOR_DETAIL = "Another agent can call only the MCP endpoint"


class ActorNotAllowed(ActorResolutionError):
    """A verified actor context names an actor that this route does not serve."""


async def resolve_external_actor(
    store: "Database",
    values: list[str],
    connection: Request | WebSocket,
    *,
    allow_agent: bool = False,
    before_write: Callable[[str, str], None] | None = None,
) -> Actor:
    """Resolve the actor context header of a request to its actor.

    ``values`` holds each actor context header of ``connection``, the
    request or the WebSocket upgrade. A request must have exactly one, so
    that no reader can take a different value.

    The actor is a person (kind ``human``), or, when the header names another
    agent, an actor of kind ``agent``. Only the MCP endpoint serves another
    agent, and passes ``allow_agent``: for every other route and WebSocket
    this function raises :class:`ActorNotAllowed`, before it writes anything.
    ``before_write``, when given, is called with the kind and the header
    value after the header is read (and checked), before anything is
    written: what it raises refuses the request and leaves no row.

    Adds the ``actor_refs`` row on first sight and writes a changed display
    name, before the request can write anything that refers to the actor.
    The actor has no local account.
    """
    if len(values) != 1:
        raise ActorResolutionError(
            f"The request must have one {ACTOR_CONTEXT_HEADER} header, "
            f"not {len(values)}"
        )
    try:
        actor_id, display_name = read_actor_context(values[0], connection)
        kind = actor_context_kind(values[0])
    except ActorContextError as e:
        raise ActorResolutionError(str(e)) from e
    if kind == ACTOR_KIND_AGENT and not allow_agent:
        raise ActorNotAllowed(AGENT_ACTOR_DETAIL)
    if before_write is not None:
        before_write(kind, values[0])
    try:
        if kind == ACTOR_KIND_AGENT:
            await store.upsert_external_actor(actor_id, display_name, kind=kind)
        else:
            await store.upsert_external_actor(actor_id, display_name)
    except sqlite3.IntegrityError as e:
        # A schema trigger refuses the system actor's ID.
        raise ActorResolutionError(
            "The actor context names an actor that cannot act as a person"
        ) from e
    except ActorKindConflict as e:
        raise ActorResolutionError(
            f"The actor context names an actor that is not of kind {kind}"
        ) from e
    return Actor(
        actor_id=actor_id,
        kind=kind,
        account_id=None,
        display_name=display_name,
    )


async def require_auth(request: Request) -> Actor:
    """Authenticate an HTTP request and return its request-local actor.

    In external mode, a request with the actor context header acts as the
    person it names, and its tokens and cookies are ignored. A request
    without the header can authenticate only with a system or MCP token.
    """
    secret = effective_jwt_secret(get_config())
    if not secret:
        raise HTTPException(status_code=503, detail=NO_SECRET_DETAIL)

    external = is_external_mode()
    contexts = request.headers.getlist(ACTOR_CONTEXT_HEADER) if external else []
    if contexts:
        store = identity_store()
        if store is None:
            raise HTTPException(status_code=503, detail=NO_IDENTITY_DETAIL)
        try:
            return await resolve_external_actor(store, contexts, request)
        except ActorKeysUnavailable as e:
            raise HTTPException(status_code=503, detail=str(e)) from e
        except ActorNotAllowed as e:
            raise HTTPException(status_code=403, detail=str(e)) from e
        except ActorResolutionError as e:
            raise HTTPException(status_code=401, detail=str(e)) from e

    token = get_token_from_request(request)
    payload = decode_token(token, secret)

    store = identity_store()
    if store is None:
        raise HTTPException(status_code=503, detail=NO_IDENTITY_DETAIL)
    try:
        actor = await resolve_actor_from_claims(store, payload)
    except ActorResolutionError as e:
        raise HTTPException(status_code=401, detail=str(e)) from e

    if external:
        # External mode accepts no session tokens, so it has none to refresh.
        return actor

    # Middleware emits this without changing route response models.
    if is_legacy_session_token(payload) and actor.account_id:
        request.state.refreshed_token = create_session_token(secret, actor.account_id)
    else:
        refreshed = maybe_refresh_token(payload, secret)
        if refreshed:
            request.state.refreshed_token = refreshed
    return actor


def refuse_non_person(actor: Actor, detail: object) -> None:
    """Answer 403 with ``detail`` for an actor that is not a person: a
    system or MCP token. For a change that only a person makes."""
    if not actor.is_human:
        raise HTTPException(status_code=403, detail=detail)


async def authenticate_websocket(websocket: WebSocket) -> Actor | None:
    """Resolve a WebSocket actor when the connection is admitted.

    In external mode, the gateway signs the upgrade request, so the actor
    context header names the person, as for HTTP requests. The socket is
    accepted before this runs, so a failed check and a missing key set both
    refuse it in the same way.
    """
    secret = effective_jwt_secret(get_config())
    if not secret:
        return None  # fail closed, as require_auth does

    if is_external_mode():
        contexts = websocket.headers.getlist(ACTOR_CONTEXT_HEADER)
        if contexts:
            store = identity_store()
            if store is None:
                return None
            try:
                return await resolve_external_actor(store, contexts, websocket)
            except ActorResolutionError as e:
                logger.info("WebSocket refused: %s", e)
                return None

    # The same order as get_token_from_request: the token the client names
    # (a browser's WebSocket can set no header, so it is the query parameter)
    # before the cookie, which a page on another port of this host can set.
    token = websocket.query_params.get("token") or websocket.cookies.get("nerve_token")
    if not token:
        return None
    try:
        payload = decode_token(token, secret)
    except HTTPException:
        return None

    store = identity_store()
    if store is None:
        return None
    try:
        return await resolve_actor_from_claims(store, payload)
    except ActorResolutionError as e:
        logger.info("WebSocket refused: %s", e)
        return None

"""Tests for the external MCP auth wrapper.

Exercises :func:`nerve.mcp_server.auth.authenticate_mcp` directly: it
should pass valid bearer tokens, reject missing/invalid ones, accept
the ``?token=`` query-param form, and refuse everything when no signing
secret is in force (there is no dev mode).
"""

from __future__ import annotations

import pytest

from nerve.config import AuthConfig, NerveConfig
from nerve.gateway.auth import (
    TOKEN_TYPE_CLAIM,
    TOKEN_TYPE_SYSTEM,
    create_system_token,
)
from nerve.mcp_server.auth import McpAuthError, authenticate_mcp


# 32+ bytes: a shorter HMAC key is legal but makes PyJWT warn on every
# encode/decode, which buries real warnings in the suite's output.
_JWT_SECRET = "test-secret-for-mcp-auth-padded-to-32-bytes"


def _scope(
    *,
    headers: list[tuple[bytes, bytes]] | None = None,
    query_string: bytes = b"",
) -> dict:
    return {
        "type": "http",
        "headers": headers or [],
        "query_string": query_string,
    }


@pytest.fixture
def auth_config() -> NerveConfig:
    return NerveConfig(auth=AuthConfig(jwt_secret=_JWT_SECRET))


@pytest.fixture
def no_secret_config() -> NerveConfig:
    return NerveConfig(auth=AuthConfig(jwt_secret=""))


def test_no_secret_in_force_fails_closed(no_secret_config):
    """With no secret configured or pinned, the endpoint refuses every
    request, with or without a token."""
    with pytest.raises(McpAuthError, match="No signing secret"):
        authenticate_mcp(_scope(), no_secret_config)
    # Padded so PyJWT does not warn about a short key.
    token = create_system_token("a-secret-nothing-is-pinned-to-padded-32b")
    headers = [(b"authorization", f"Bearer {token}".encode())]
    with pytest.raises(McpAuthError, match="No signing secret"):
        authenticate_mcp(_scope(headers=headers), no_secret_config)


def test_missing_token_raises(auth_config):
    with pytest.raises(McpAuthError, match="Missing token"):
        authenticate_mcp(_scope(), auth_config)


def test_invalid_bearer_token_raises(auth_config):
    headers = [(b"authorization", b"Bearer not-a-real-jwt")]
    with pytest.raises(McpAuthError):
        authenticate_mcp(_scope(headers=headers), auth_config)


def test_valid_bearer_token_passes(auth_config):
    token = create_system_token(_JWT_SECRET)
    headers = [(b"authorization", f"Bearer {token}".encode("ascii"))]
    payload = authenticate_mcp(_scope(headers=headers), auth_config)
    assert payload is not None
    assert payload[TOKEN_TYPE_CLAIM] == TOKEN_TYPE_SYSTEM


def test_query_param_token_passes(auth_config):
    token = create_system_token(_JWT_SECRET)
    qs = f"token={token}".encode("ascii")
    payload = authenticate_mcp(_scope(query_string=qs), auth_config)
    assert payload is not None


def test_invalid_query_param_token_raises(auth_config):
    qs = b"token=bogus"
    with pytest.raises(McpAuthError):
        authenticate_mcp(_scope(query_string=qs), auth_config)


def test_authorization_header_case_insensitive(auth_config):
    """Header names should be matched case-insensitively per HTTP spec."""
    token = create_system_token(_JWT_SECRET)
    headers = [(b"Authorization", f"Bearer {token}".encode("ascii"))]
    payload = authenticate_mcp(_scope(headers=headers), auth_config)
    assert payload is not None


def test_header_takes_precedence_over_query(auth_config):
    """If both header and query are supplied, the header wins (and the
    bogus query is never consulted)."""
    token = create_system_token(_JWT_SECRET)
    headers = [(b"authorization", f"Bearer {token}".encode("ascii"))]
    qs = b"token=bogus"
    payload = authenticate_mcp(_scope(headers=headers, query_string=qs), auth_config)
    assert payload is not None


@pytest.fixture
def external(monkeypatch):
    from nerve.gateway.auth import AUTH_MODE_ENV, AUTH_MODE_EXTERNAL, pin_auth_mode

    monkeypatch.setenv(AUTH_MODE_ENV, AUTH_MODE_EXTERNAL)
    pin_auth_mode(AUTH_MODE_EXTERNAL)


def test_external_mode_refuses_a_query_token(auth_config, external):
    """The gateway removes the Authorization header of each request from
    outside, but not the query: a token there can come from outside."""
    from nerve.mcp_server.auth import QUERY_TOKEN_REFUSED_DETAIL

    qs = f"token={create_system_token(_JWT_SECRET)}".encode("ascii")
    with pytest.raises(McpAuthError) as refused:
        authenticate_mcp(_scope(query_string=qs), auth_config)
    assert str(refused.value) == QUERY_TOKEN_REFUSED_DETAIL


def test_external_mode_accepts_the_header_token(auth_config, external):
    token = create_system_token(_JWT_SECRET)
    headers = [(b"authorization", f"Bearer {token}".encode("ascii"))]
    qs = b"token=bogus"
    payload = authenticate_mcp(_scope(headers=headers, query_string=qs), auth_config)
    assert payload[TOKEN_TYPE_CLAIM] == TOKEN_TYPE_SYSTEM


def test_external_mode_without_a_token_is_missing_token(auth_config, external):
    with pytest.raises(McpAuthError, match="Missing token"):
        authenticate_mcp(_scope(), auth_config)

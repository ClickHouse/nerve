"""An actor context that names another agent: the check, and the routes.

The gateway can admit another agent on the MCP endpoint (``actor_kind``
``agent``, over an agent link). The check of the header accepts that kind only
with the agent-link credential, and every route and WebSocket of the
application other than the MCP endpoint refuses it (see
``tests/test_mcp_agent_calls.py`` for the endpoint).
"""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from unittest.mock import MagicMock

import httpx
import pytest
from fastapi import FastAPI

from nerve.channels.router import ChannelRouter
from nerve.gateway import auth
from nerve.gateway.auth import (
    ACTOR_CONTEXT_HEADER,
    AGENT_ACTOR_DETAIL,
    create_mcp_session_token,
)
from nerve.identity import ACTOR_KIND_AGENT, ACTOR_KINDS, Actor
from tests.test_actor_context_verify import (  # noqa: F401 (fixtures)
    NOW,
    Clock,
    Signer,
    _client,
    _no_process_verifier,
    accepted,
    instance,
    refused,
    signer,
    verifier,
    ws_instance,
)
from tests.test_external_auth import (  # noqa: F401 (fixtures)
    _as,
    _bearer,
    _close_code,
    external,
    install,
)

HELPER = "3c1f7e2a-9b4d-4c6e-8f0a-1b2c3d4e5f60"
AGENT_LINK = {"source": "agent_link", "authentication_method": "agent_token"}


def _agent_claims(**changes) -> dict:
    return {
        "principal_id": HELPER,
        "actor_kind": "agent",
        "profile": {"display_name": "Helper", "version": 1},
        **AGENT_LINK,
        "mcp_tools": ["task_list"],
        "mcp_client": "peer",
        **changes,
    }


# --------------------------------------------------------------------------- #
#  The actor                                                                   #
# --------------------------------------------------------------------------- #


class TestActorKind:
    def test_agent_is_a_kind(self):
        assert ACTOR_KINDS == ("human", "system", "agent")
        actor = Actor(actor_id=HELPER, kind=ACTOR_KIND_AGENT, display_name="Helper")
        assert actor.is_agent
        assert not actor.is_human and not actor.is_system

    def test_an_agent_has_no_account(self):
        with pytest.raises(ValueError, match="no account"):
            Actor(actor_id=HELPER, kind=ACTOR_KIND_AGENT, account_id="account-1")


# --------------------------------------------------------------------------- #
#  The check of the header                                                    #
# --------------------------------------------------------------------------- #


class TestCheck:
    def test_an_agent_over_an_agent_link_passes(self, signer):
        accepted(verifier(signer.key_file), signer.assertion(NOW, **_agent_claims()))

    def test_a_person_passes_as_before(self, signer):
        accepted(verifier(signer.key_file), signer.assertion(NOW, source="api",
                                                            authentication_method="api_token"))

    @pytest.mark.parametrize("credential", [
        {"source": "api", "authentication_method": "api_token"},
        {"source": "web", "authentication_method": "gateway_session"},
        {"source": "agent_link", "authentication_method": "api_token"},
        {"source": "api", "authentication_method": "agent_token"},
        {"source": None, "authentication_method": None},
    ], ids=["person_api_token", "browser", "link_with_api_token", "agent_token_from_api", "none"])
    def test_an_agent_without_the_agent_link_is_refused(self, signer, credential):
        value = signer.assertion(NOW, **_agent_claims(**credential))

        assert "agent link" in refused(verifier(signer.key_file), value)

    def test_a_person_with_the_agent_link_is_refused(self, signer):
        value = signer.assertion(NOW, **AGENT_LINK)

        assert "human with an agent link" in refused(verifier(signer.key_file), value)

    @pytest.mark.parametrize("kind", ["system", "service", "Agent", None])
    def test_another_kind_is_refused(self, signer, kind):
        value = signer.assertion(NOW, **_agent_claims(actor_kind=kind))

        assert "actor_kind" in refused(verifier(signer.key_file), value)


# --------------------------------------------------------------------------- #
#  The routes                                                                  #
# --------------------------------------------------------------------------- #


def _own_signer(state, tmp_path, monkeypatch) -> Signer:
    """Switch *state* to keys made here, at the time ``NOW``."""
    own = Signer(tmp_path / "own-keys.json")
    state.config.auth.external.gateway_jwks_file = own.key_file
    monkeypatch.setattr(auth, "_actor_verifier", verifier(own.key_file, Clock(NOW)))
    return own


@pytest.mark.asyncio
class TestRoutes:
    async def test_a_route_refuses_an_agent_and_writes_no_actor(
        self, instance, tmp_path, monkeypatch,
    ):
        own = _own_signer(instance, tmp_path, monkeypatch)
        value = own.assertion(NOW, method="GET", target="/api/whoami", **_agent_claims())

        async with _client() as client:
            res = await client.get("/api/whoami", headers={ACTOR_CONTEXT_HEADER: value})

        assert res.status_code == 403
        assert res.json()["detail"] == AGENT_ACTOR_DETAIL
        assert await instance.db.get_actor_ref(HELPER) is None

    async def test_a_route_serves_a_person_as_before(self, instance, tmp_path, monkeypatch):
        own = _own_signer(instance, tmp_path, monkeypatch)
        value = own.assertion(NOW, method="GET", target="/api/whoami")

        async with _client() as client:
            res = await client.get("/api/whoami", headers={ACTOR_CONTEXT_HEADER: value})

        assert res.status_code == 200
        assert (await instance.db.get_actor_ref(res.json()["actor_id"]))["kind"] == "human"


class TestApplication:
    @pytest.mark.parametrize("method, path", [
        ("GET", "/api/actors"), ("DELETE", "/api/sessions/main/queue/q-1"), ("GET", "/api/preview/bundle"),
    ])
    def test_a_route_of_the_application_refuses_an_agent(
        self, ws_instance, tmp_path, monkeypatch, method, path,
    ):
        own = _own_signer(ws_instance, tmp_path, monkeypatch)
        value = own.assertion(NOW, method=method, target=path, **_agent_claims())

        res = ws_instance.client.request(method, path, headers={ACTOR_CONTEXT_HEADER: value})

        assert res.status_code == 403
        assert res.json()["detail"] == AGENT_ACTOR_DETAIL

    def test_the_websocket_refuses_an_agent(self, ws_instance, tmp_path, monkeypatch):
        from nerve.gateway import server

        own = _own_signer(ws_instance, tmp_path, monkeypatch)
        value = own.assertion(NOW, target="/ws", websocket=True, **_agent_claims())

        code = _close_code(ws_instance.client, "/ws", {ACTOR_CONTEXT_HEADER: value})

        assert code == 4001
        assert server._live_sockets == {}


# --------------------------------------------------------------------------- #
#  Other ways in                                                               #
# --------------------------------------------------------------------------- #


def _worker_app(monkeypatch) -> FastAPI:
    from nerve.config import get_config
    from nerve.gateway.routes import codex as codex_routes

    monkeypatch.setattr(
        codex_routes, "get_deps",
        lambda: SimpleNamespace(engine=SimpleNamespace(config=get_config())),
    )
    app = FastAPI()
    app.include_router(codex_routes.router)
    return app


@pytest.mark.asyncio
class TestOtherWaysIn:
    async def test_a_channel_event_for_an_agents_id_has_no_actor(self, db, external):
        await db.upsert_external_actor(HELPER, "Helper", kind=ACTOR_KIND_AGENT)
        engine = MagicMock()
        engine.db = db

        actor = await ChannelRouter(engine).actor_for_principal(
            uuid.UUID(HELPER), display_name="Someone",
        )

        assert actor is None
        row = await db.get_actor_ref(HELPER)
        assert (row["kind"], row["display_name"]) == ("agent", "Helper")

    async def test_the_worker_token_route_refuses_the_actor_context(
        self, install, monkeypatch,
    ):
        from nerve.gateway.routes.codex import WORKER_TOKEN_HEADER_DETAIL

        token = create_mcp_session_token(auth.effective_jwt_secret(), "engine-sess-1")
        worker = {"worker_id": "ultracode-0123456789abcdef"}
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=_worker_app(monkeypatch)),
            base_url="http://nerve-test",
        ) as client:
            refused = await client.post(
                "/api/codex/worker-token",
                headers={**_bearer(token), **_as(HELPER, "Helper")},
                json=worker,
            )
            exchanged = await client.post(
                "/api/codex/worker-token", headers=_bearer(token), json=worker,
            )

        assert refused.status_code == 403
        assert refused.json()["detail"] == WORKER_TOKEN_HEADER_DETAIL
        assert exchanged.status_code == 200


def test_a_shared_chat_names_another_agent_as_an_agent():
    from nerve.artifacts.chat_share import actor_name

    assert actor_name({"kind": "agent", "display_name": "Helper"}) == "Helper (agent)"
    assert actor_name({"kind": "agent", "display_name": None}) == "Unknown (agent)"
    assert actor_name({"kind": "human", "display_name": "Alice"}) == "Alice"

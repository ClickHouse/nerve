"""Codex sessions reach the MCP endpoint on the main listener when it serves
plain HTTP, in external mode.

A hosted agent's Codex policy can allow Nerve's MCP server only at the main
listener's address (``http://127.0.0.1:8900/``). In external mode, with a
plain-HTTP main listener that accepts a connection to ``127.0.0.1``, the
gateway gives Codex the main listener's port and does not start the loopback
listener. With TLS, and in local mode, Codex sessions use the loopback
listener. The session's token goes in the ``Authorization`` header, and the
request has no actor context. uvicorn binds the main listener after the
gateway's startup, so a Codex session that starts earlier waits for it
(bounded).
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import socket
from types import SimpleNamespace
from unittest.mock import AsyncMock, call
from urllib.parse import urlsplit

import httpx
import pytest
import pytest_asyncio
import uvicorn

from nerve.agent import engine as engine_module
from nerve.agent.backends.base import SessionSpec
from nerve.agent.backends.codex import backend as backend_module
from nerve.agent.backends.codex.backend import CodexClient
from nerve.agent.engine import AgentEngine
from nerve.config import NerveConfig, SSLConfig, set_config
from nerve.db import Database
from nerve.gateway import server as gw
from nerve.gateway.auth import AUTH_MODE_ENV, AUTH_MODE_EXTERNAL, pin_auth_mode
from nerve.gateway.routes import codex as codex_routes
from nerve.mcp_server import loopback as loopback_module
from nerve.mcp_server.loopback import codex_uses_main_listener
from tests.test_gateway_startup import harness  # noqa: F401 (fixture)
from tests.test_mcp_person_calls import (  # noqa: F401 (fixtures)
    HANDOFF,
    PATH,
    PROBE,
    Instance,
    _no_process_verifier,
    _running,
    _serve,
    external,
)

SESSION = "codex-s1"
WORKER = "ultracode-0123456789abcdef"
NERVE_URL = "mcp_servers.nerve.url="


def _spec(config: NerveConfig, session_id: str = SESSION) -> SessionSpec:
    return SessionSpec(
        session_id=session_id, source="web", model=config.codex.model,
        effort="high", system_prompt="", cwd=str(config.workspace),
    )


def _nerve_url(overrides: list[str]) -> str | None:
    """The URL of the ``nerve`` server in Codex config overrides."""
    for value in overrides:
        if value.startswith(NERVE_URL):
            return json.loads(value.removeprefix(NERVE_URL))
    return None


def _bearer(token: str) -> dict:
    return {"Authorization": f"Bearer {token}"}


# --------------------------------------------------------------------------- #
#  The rule                                                                    #
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    ("external_mode", "tls", "host", "expected"),
    [
        (True, False, "127.0.0.1", True),
        (True, False, "localhost", True),
        (True, False, "0.0.0.0", True),
        (True, True, "127.0.0.1", False),
        (False, False, "127.0.0.1", False),
        (True, False, "::", False),
        (True, False, "10.0.0.5", False),
    ],
    ids=[
        "external, plain, 127.0.0.1", "external, plain, localhost",
        "external, plain, all addresses", "external, TLS", "local mode",
        "external, IPv6 all addresses", "external, another address",
    ],
)
def test_codex_uses_the_main_listener_in_external_mode_when_it_is_plain_http_on_loopback(
    monkeypatch, tmp_path, external_mode, tls, host, expected,
):
    if external_mode:
        monkeypatch.setenv(AUTH_MODE_ENV, AUTH_MODE_EXTERNAL)
        pin_auth_mode(AUTH_MODE_EXTERNAL)
    config = NerveConfig.from_dict({"gateway": {"host": host, "port": 8900}})
    if tls:
        config.gateway.ssl = SSLConfig(cert=tmp_path / "cert.pem", key=tmp_path / "key.pem")

    assert codex_uses_main_listener(config) is expected


# --------------------------------------------------------------------------- #
#  The lifespan: which port Codex gets, and the loopback listener             #
# --------------------------------------------------------------------------- #


class _Manager:
    def run(self):
        @contextlib.asynccontextmanager
        async def _run():
            yield

        return _run()


class _Loopback:
    """A loopback listener that records its starts and stops."""

    port = 41234

    def __init__(self) -> None:
        self.starts = 0
        self.stops = 0

    async def start(self, app):
        self.starts += 1
        return self

    async def close(self):
        self.stops += 1


@pytest.fixture
def mcp_harness(harness, monkeypatch):  # noqa: F811 (fixture)
    """The lifespan with the MCP endpoint on, a hosted agent's main listener
    (plain HTTP on 127.0.0.1:8900), and a loopback listener that records."""
    config = harness["config"]
    config.mcp_endpoint.enabled = True
    config.gateway.host = "127.0.0.1"
    config.gateway.port = 8900
    listener = _Loopback()
    monkeypatch.setattr(harness["server"], "_build_mcp_manager", lambda *a: _Manager())
    monkeypatch.setattr(harness["server"], "McpLoopbackServer", listener)
    return {**harness, "loopback": listener}


def _set_external(monkeypatch, external_mode: bool) -> None:
    monkeypatch.setattr(loopback_module, "is_external_mode", lambda: external_mode)


@pytest.mark.asyncio
class TestTheLifespan:
    async def test_external_mode_and_plain_http_give_codex_the_main_listener(
        self, mcp_harness, monkeypatch,
    ):
        _set_external(monkeypatch, True)
        engine = mcp_harness["engine"]

        async with mcp_harness["server"].lifespan(SimpleNamespace()):
            published = engine.set_codex_mcp_port.call_args_list.copy()

        # The main listener serves only after the lifespan startup.
        assert published == [call(8900, serving=False)]
        # The loopback listener has no user and does not start.
        assert mcp_harness["loopback"].starts == 0
        # At shutdown, no port is left for Codex.
        assert engine.set_codex_mcp_port.call_args_list[-1].args == (None,)

    async def test_tls_keeps_the_loopback_listener(self, mcp_harness, monkeypatch, tmp_path):
        _set_external(monkeypatch, True)
        mcp_harness["config"].gateway.ssl = SSLConfig(
            cert=tmp_path / "cert.pem", key=tmp_path / "key.pem",
        )
        engine = mcp_harness["engine"]

        async with mcp_harness["server"].lifespan(SimpleNamespace()):
            published = engine.set_codex_mcp_port.call_args_list.copy()

        assert published == [call(_Loopback.port)]
        assert mcp_harness["loopback"].starts == 1
        assert mcp_harness["loopback"].stops == 1
        assert engine.set_codex_mcp_port.call_args_list[-1].args == (None,)

    async def test_local_mode_keeps_the_loopback_listener(self, mcp_harness, monkeypatch):
        _set_external(monkeypatch, False)
        engine = mcp_harness["engine"]

        async with mcp_harness["server"].lifespan(SimpleNamespace()):
            published = engine.set_codex_mcp_port.call_args_list.copy()

        assert published == [call(_Loopback.port)]
        assert mcp_harness["loopback"].starts == 1

    async def test_with_the_endpoint_off_codex_gets_no_port(self, mcp_harness, monkeypatch):
        _set_external(monkeypatch, True)
        mcp_harness["config"].mcp_endpoint.enabled = False
        engine = mcp_harness["engine"]

        async with mcp_harness["server"].lifespan(SimpleNamespace()):
            published = engine.set_codex_mcp_port.call_args_list.copy()

        assert published == []
        assert mcp_harness["loopback"].starts == 0


# --------------------------------------------------------------------------- #
#  The Codex config of a session                                               #
# --------------------------------------------------------------------------- #


@pytest_asyncio.fixture
async def engine(tmp_path, external):  # noqa: F811 (fixture)
    """An engine in external mode, with Ultracode on."""
    (tmp_path / "ws").mkdir()
    config = NerveConfig.from_dict({
        "workspace": str(tmp_path / "ws"),
        "auth": {"jwt_secret": "test-secret-for-codex-main-listener-32b"},
        "gateway": {"host": "127.0.0.1", "port": 8900},
        "codex": {
            "home_dir": str(tmp_path / "codex-home"),
            "ultracode": {"enabled": True},
        },
    })
    config.mcp_endpoint.enabled = True
    set_config(config)
    db = Database(tmp_path / "nerve.db")
    await db.connect()
    try:
        yield AgentEngine(config, db)
    finally:
        await db.close()
        set_config(NerveConfig())


@pytest.mark.parametrize("port", [8900, 41234], ids=["main listener", "loopback listener"])
def test_the_server_the_workers_and_the_token_broker_use_the_published_port(engine, port):
    """The parent session's server, the overrides that Ultracode workers
    inherit and the worker token URL name the one port that the gateway
    published."""
    engine.set_codex_mcp_port(port)
    backend = engine._backends["codex"]
    spec = _spec(engine.config)

    assert backend.nerve_tools_served()
    assert _nerve_url(backend.build_config_overrides(spec)) == f"http://127.0.0.1:{port}/mcp/v1/"
    env = CodexClient(backend, spec)._transport._env
    assert _nerve_url(json.loads(env["NERVE_CODEX_CHILD_CONFIG"])) == (
        f"http://127.0.0.1:{port}/mcp/v1/"
    )
    assert env["NERVE_MCP_WORKER_TOKEN_URL"] == f"http://127.0.0.1:{port}/api/codex/worker-token"


@pytest.mark.parametrize("published", [True, False], ids=["port published", "no port"])
def test_without_a_served_endpoint_a_session_has_no_nerve_server(engine, published):
    """With the endpoint off, or in a process that does not serve it (no port
    published), a session has no ``nerve`` server and no worker token URL."""
    if published:
        engine.set_codex_mcp_port(8900)
        engine.config.mcp_endpoint.enabled = False
    backend = engine._backends["codex"]
    spec = _spec(engine.config)

    assert not backend.nerve_tools_served()
    assert _nerve_url(backend.build_config_overrides(spec)) is None
    env = CodexClient(backend, spec)._transport._env
    assert _nerve_url(json.loads(env["NERVE_CODEX_CHILD_CONFIG"])) is None
    assert "NERVE_MCP_WORKER_TOKEN_URL" not in env


# --------------------------------------------------------------------------- #
#  A session start waits until the main listener serves                       #
# --------------------------------------------------------------------------- #


@pytest.fixture
def starts(engine, monkeypatch):
    """The Codex backend of ``engine``, with a stand-in for the start of the
    Codex process: each start records its session."""
    backend = engine._backends["codex"]
    started: list[str] = []

    async def connect(client):
        started.append(client._spec.session_id)

    monkeypatch.setattr(backend, "_check_cli_version", AsyncMock(return_value="0.172.0"))
    monkeypatch.setattr(backend_module, "ensure_ultracode_installed", AsyncMock())
    monkeypatch.setattr(CodexClient, "connect", connect)
    return SimpleNamespace(backend=backend, started=started)


@pytest.mark.asyncio
class TestTheWaitForTheMainListener:
    async def test_a_start_during_the_startup_waits_until_the_main_listener_serves(
        self, engine, starts,
    ):
        engine.set_codex_mcp_port(8900, serving=False)

        start = asyncio.create_task(starts.backend.create_client(_spec(engine.config)))
        await asyncio.sleep(0.1)
        assert starts.started == []
        assert not start.done()

        engine.mark_codex_mcp_serving()
        await asyncio.wait_for(start, 5)
        assert starts.started == [SESSION]

    async def test_after_the_bounded_wait_a_start_goes_on_with_one_warning(
        self, engine, starts, monkeypatch, caplog,
    ):
        monkeypatch.setattr(engine_module, "CODEX_MCP_SERVING_WAIT_SECONDS", 0.05)
        engine.set_codex_mcp_port(8900, serving=False)

        with caplog.at_level(logging.WARNING, logger=engine_module.__name__):
            await asyncio.wait_for(starts.backend.create_client(_spec(engine.config)), 5)
            await asyncio.wait_for(starts.backend.create_client(_spec(engine.config, "s2")), 5)

        assert starts.started == [SESSION, "s2"]
        warnings = [r for r in caplog.records if "did not report that it serves" in r.message]
        assert len(warnings) == 1

    async def test_the_loopback_listener_needs_no_wait(self, engine, starts, monkeypatch):
        monkeypatch.setattr(engine_module, "CODEX_MCP_SERVING_WAIT_SECONDS", 60)
        engine.set_codex_mcp_port(41234)

        await asyncio.wait_for(starts.backend.create_client(_spec(engine.config)), 1)

        assert starts.started == [SESSION]

    async def test_the_draining_server_reports_the_listener_once_it_accepts_connections(
        self, monkeypatch,
    ):
        """``_DrainingServer.startup()`` gives the signal after uvicorn binds
        the socket: a connection to the port succeeds at that moment."""
        config = uvicorn.Config(
            _asgi_app, host="127.0.0.1", port=0, lifespan="off", log_config=None,
        )
        config.load()
        server = gw._DrainingServer(config)
        server.lifespan = config.lifespan_class(config)
        accepted: list[int] = []

        def mark_codex_mcp_serving():
            port = server.servers[0].sockets[0].getsockname()[1]
            with socket.create_connection(("127.0.0.1", port), timeout=2):
                accepted.append(port)

        monkeypatch.setattr(
            gw, "_engine", SimpleNamespace(
                mark_codex_mcp_serving=mark_codex_mcp_serving, stop_accepting_turns=lambda: None,
                sessions=SimpleNamespace(get_running_ids=lambda: set()),
            ),
        )
        await server.startup()
        try:
            assert server.started
            assert len(accepted) == 1
        finally:
            await server.shutdown()


async def _asgi_app(scope, receive, send):  # pragma: no cover - never served
    pass


# --------------------------------------------------------------------------- #
#  A Codex session's requests on the main listener in external mode           #
# --------------------------------------------------------------------------- #


@pytest_asyncio.fixture
async def main_listener(
    tmp_path, external, wire_identity_store, monkeypatch,  # noqa: F811 (fixture)
):
    """The MCP part and the Codex routes of ``create_app()`` in external mode
    with the gateway's key file, as on a hosted agent. Codex sessions get the
    main listener's port, as the lifespan gives it."""
    signer, db, engine, manager, app, calls = await _serve(
        tmp_path, wire_identity_store, key_file=True,
    )
    app.include_router(codex_routes.router)
    monkeypatch.setattr(
        codex_routes, "get_deps", lambda: SimpleNamespace(engine=engine, db=db),
    )
    config = engine.config
    config.codex.ultracode.enabled = True
    assert codex_uses_main_listener(config)
    engine.set_codex_mcp_port(config.gateway.port)
    try:
        async with _running(manager):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url=f"http://127.0.0.1:{config.gateway.port}",
            ) as client:
                yield Instance(db, engine, client, signer, calls)
    finally:
        await db.close()
        set_config(NerveConfig())


@pytest.mark.asyncio
class TestACodexSessionOnTheMainListener:
    async def test_the_session_token_is_served_in_the_session(self, main_listener):
        backend = main_listener.engine._backends["codex"]
        spec = _spec(main_listener.engine.config)
        url = _nerve_url(backend.build_config_overrides(spec))
        assert url == f"http://127.0.0.1:8900{PATH}"
        assert urlsplit(url).path == PATH
        # The token that the Codex process gets, in the header that
        # bearer_token_env_var gives. The request has no actor context.
        codex = _bearer(backend.build_env(spec)["NERVE_MCP_TOKEN"])

        sid = await main_listener.connect(codex)
        names = await main_listener.tool_names(codex, sid)
        result = await main_listener.result(codex, sid, PROBE)

        # The agent's own tools: the whole registry, not a person's list.
        assert {"notify", "task_create", PROBE} <= names
        assert not HANDOFF & names
        seen = json.loads(result["content"][0]["text"])
        assert seen["session_id"] == SESSION
        assert seen["actor_id"] == main_listener.db.system_actor_id
        assert seen["actor_kind"] == "system"

    async def test_an_ultracode_worker_gets_its_token_and_is_served(self, main_listener):
        backend = main_listener.engine._backends["codex"]
        spec = _spec(main_listener.engine.config)
        env = CodexClient(backend, spec)._transport._env
        broker = env["NERVE_MCP_WORKER_TOKEN_URL"]
        assert broker == "http://127.0.0.1:8900/api/codex/worker-token"

        # The request of the worker wrapper (worker_wrapper._worker_grant).
        grant = await main_listener.client.post(
            urlsplit(broker).path,
            json={"worker_id": WORKER, "parent_session_id": SESSION},
            headers=_bearer(env["NERVE_MCP_TOKEN"]),
        )
        assert grant.status_code == 200, grant.text
        worker = _bearer(grant.json()["token"])

        sid = await main_listener.connect(worker)
        seen = json.loads(
            (await main_listener.result(worker, sid, PROBE))["content"][0]["text"],
        )
        assert seen["session_id"] == SESSION
        assert seen["actor_kind"] == "system"

    async def test_a_token_in_the_query_is_refused(self, main_listener):
        backend = main_listener.engine._backends["codex"]
        token = backend.build_env(_spec(main_listener.engine.config))["NERVE_MCP_TOKEN"]
        query = {"jsonrpc": "2.0", "id": 1, "method": "tools/list"}

        res = await main_listener.post({}, query, url=f"{PATH}?token={token}")

        assert res.status_code == 401

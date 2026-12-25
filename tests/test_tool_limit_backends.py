"""``mcp_only`` / ``tools_only`` on Codex, and on the gateway's MCP endpoint, where
Codex and Antigravity sessions take Nerve's tools."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from nerve.agent.backends.antigravity import AntigravityBackend
from nerve.agent.backends.base import BackendError, TurnInput
from nerve.agent.backends.claude import ClaudeBackend
from nerve.agent.backends.codex import CodexBackend
from nerve.agent.backends.codex.appserver import CodexAppServerClient
from nerve.agent.mcp_selection import ALL_SERVERS, McpSelection, takes_tool_limit
from nerve.agent.sessions import SessionManager
from tests.test_codex_appserver import _collect_turn, _config, _deps, _mode, _spec
from tests.test_mcp_http_integration import (  # noqa: F401 (fixture)
    _parse_response,
    app_with_mcp,
)

STRICT = McpSelection(only=frozenset({"mail"}), tools=frozenset({"notify"}))
ONLY_MAIL = McpSelection(only=frozenset({"mail"}))
SHELL = McpSelection(tools=frozenset({"Bash", "WebSearch"}))


def test_every_backend_can_limit_the_tools():
    assert all(takes_tool_limit(b) for b in (ClaudeBackend, CodexBackend, AntigravityBackend))


class TestCodex:
    def _overrides(self, tmp_path, selection, **codex):
        cfg = _config(tmp_path, **codex)
        return CodexBackend(_deps(cfg)).build_config_overrides(_spec(cfg, mcp=selection))

    def test_overrides(self, tmp_path):
        extra = {"extra_config": {"features.shell_tool": True}}
        strict = self._overrides(tmp_path, STRICT, **extra)
        # The last entry of a key wins: extra_config does not lift the limit.
        assert strict.index("features.shell_tool=false") > strict.index("features.shell_tool=true")
        assert {'web_search="disabled"', "features.apps=false", "features.hooks=false"} <= set(strict)

        shell = self._overrides(tmp_path, SHELL)
        assert "features.apps=false" in shell
        assert not {"features.shell_tool=false", 'web_search="disabled"'} & set(shell)

        only = self._overrides(tmp_path, ONLY_MAIL)
        assert {"features.apps=false", "features.plugins=false"} <= set(only)
        assert "features.shell_tool=false" not in only
        assert not any(o.startswith("features.") for o in self._overrides(tmp_path, ALL_SERVERS))

    async def _requests(self, tmp_path, monkeypatch, selection, servers=None, seen=None, **spec):
        """The requests of a client that connects and runs a turn. Codex's own
        config has the servers ``mail``, ``home`` and ``off``, which is not
        enabled, unless ``servers`` names others. ``seen`` gets what the
        client hands its workers after connect."""
        _mode(monkeypatch, "basic")
        sent: dict[str, dict] = {}
        real = CodexAppServerClient.request

        async def request(self, method, params=None, *args, **kwargs):
            sent[method] = params
            if method == "config/read":
                return {"config": {"mcp_servers": servers or {
                    "mail": {}, "home": {"enabled": True}, "off": {"enabled": False},
                }}}
            return await real(self, method, params, *args, **kwargs)

        monkeypatch.setattr(CodexAppServerClient, "request", request)
        cfg = _config(tmp_path)
        client = await CodexBackend(_deps(cfg)).create_client(_spec(cfg, mcp=selection, **spec))
        try:
            await client.start_turn(TurnInput(text="hello"))
            await _collect_turn(client)
            if seen is not None:
                seen.append(client.worker_limit_overrides())
        finally:
            await client.disconnect()
        return sent

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("selection", "expected"), [
        (ONLY_MAIL, ["mcp_servers.home.enabled=false"]),
        (McpSelection(exclude=frozenset({"home"})), ["mcp_servers.home.enabled=false"]),
        (ALL_SERVERS, []),
    ])
    async def test_workers_learn_the_servers_to_turn_off(self, tmp_path, monkeypatch, selection, expected):
        seen: list = []
        await self._requests(tmp_path, monkeypatch, selection, seen=seen)
        assert seen == [expected]

    def test_before_connect_the_servers_are_not_known(self, tmp_path):
        from nerve.agent.backends.codex.backend import CodexClient

        cfg = _config(tmp_path)
        client = CodexClient(CodexBackend(_deps(cfg)), _spec(cfg, mcp=ONLY_MAIL))
        assert client.worker_limit_overrides() is None
        # A runtime that is kept from no server has nothing to hand on.
        client = CodexClient(CodexBackend(_deps(cfg)), _spec(cfg, mcp=SHELL))
        assert client.worker_limit_overrides() == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("selection", "locked", "unlisted"), [
        (STRICT, True, True), (ONLY_MAIL, False, True),
        (SHELL, False, False), (ALL_SERVERS, False, False),
    ])
    async def test_the_thread_and_its_turns(self, tmp_path, monkeypatch, selection, locked, unlisted):
        sent = await self._requests(tmp_path, monkeypatch, selection)
        assert (sent["turn/start"].get("environments") == []) is locked
        assert ("environments" in sent["turn/start"]) is locked
        # Not a table of servers: Codex would take it in place of its own.
        off = {"mcp_servers.home.enabled": False}
        assert sent["thread/start"].get("config") == (off if unlisted else None)

    @pytest.mark.asyncio
    async def test_a_resumed_thread_is_limited_too(self, tmp_path, monkeypatch):
        sent = await self._requests(tmp_path, monkeypatch, STRICT, resume_native_id="th_old")
        assert sent["thread/resume"]["config"] == {"mcp_servers.home.enabled": False}
        assert sent["turn/start"]["environments"] == []

    @pytest.mark.asyncio
    async def test_a_server_that_cannot_be_turned_off_stops_the_session(self, tmp_path, monkeypatch):
        with pytest.raises(BackendError, match="home.srv"):
            await self._requests(tmp_path, monkeypatch, STRICT, servers={"home.srv": {}})

    @pytest.mark.asyncio
    async def test_an_old_cli_runs_no_limited_session(self, tmp_path, monkeypatch):
        monkeypatch.setenv("FAKE_CODEX_VERSION", "0.134.0")
        cfg = _config(tmp_path, min_version="0.100.0")
        with pytest.raises(BackendError, match="tools_only"):
            await CodexBackend(_deps(cfg)).create_client(_spec(cfg, mcp=STRICT))


def test_the_mcp_endpoint_keeps_a_session_to_its_tools(app_with_mcp):  # noqa: F811
    from fastapi.testclient import TestClient

    import nerve.gateway.server as gateway
    from nerve.gateway.auth import create_mcp_session_token, effective_jwt_secret

    with TestClient(app_with_mcp) as client:
        db = gateway._engine.db

        async def seed():
            sm = SessionManager(db)
            for sid, selection in (
                ("free", ALL_SERVERS), ("only-mail", ONLY_MAIL), ("strict", STRICT),
                # agent_send is a tool of a person's client only.
                ("sly", McpSelection(tools=frozenset({"agent_send", "Bash"}))),
            ):
                await sm.get_or_create(sid, source="web", backend="codex", actor=None)
                await db.set_session_tool_access(sid, selection)

        client.portal.call(seed)

        def rpc(sid, method, params):
            headers = {
                "Accept": "application/json, text/event-stream",
                "Authorization": f"Bearer {create_mcp_session_token(effective_jwt_secret(), sid)}",
            }

            def post(body):
                return client.post("/mcp/v1/", json={"jsonrpc": "2.0", **body}, headers=headers)

            opened = post({"id": 1, "method": "initialize", "params": {
                "protocolVersion": "2025-06-18", "capabilities": {},
                "clientInfo": {"name": "codex", "version": "1"},
            }})
            headers["mcp-session-id"] = opened.headers["mcp-session-id"]
            post({"method": "notifications/initialized"})
            return _parse_response(post({"id": 2, "method": method, "params": params}))["result"]

        def listed(sid):
            return {tool["name"] for tool in rpc(sid, "tools/list", {})["tools"]}

        assert {"notify", "memorize"} <= listed("free") == listed("only-mail")
        assert listed("strict") == {"notify"} and listed("sly") == set()
        for sid, tool in (("strict", "memorize"), ("sly", "agent_send")):
            refused = rpc(sid, "tools/call", {"name": tool, "arguments": {}})
            assert refused["isError"]
            assert "not available" in str(refused) or "Unknown tool" in str(refused)

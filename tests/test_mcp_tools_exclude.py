"""Single tools of MCP servers that a cron job or a chat does not get
(``mcp_tools_exclude``): the selection, the job, the YAML edit, the routes,
the list of a server's tools, and each backend."""

from __future__ import annotations

import json
import sys
import textwrap
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest
import yaml

from nerve import setup_writer
from nerve.agent.mcp_selection import (
    ALL_SERVERS,
    METADATA_KEY,
    NOTHING,
    McpSelection,
    parse_access,
    parse_selection,
    selection_from_metadata,
)
from nerve.config import McpServerConfig
from nerve.cron import mcp_call
from nerve.cron.jobs import LIMIT_KEYS, CronJob, load_jobs, save_jobs
from nerve.cron.service import CronToggleRefused
from tests.conftest import TEST_ACTOR
from tests.test_clickhouse_query_gate import _HttpMcpServer
from tests.test_cron_mcp_selection import _servers, _spec, real_engine  # noqa: F401 (fixture)
from tests.test_cron_toggle import _client, svc  # noqa: F401 (fixture)
from tests.test_cron_toggle import _job as entry
from tests.test_mcp_gateway_tools import Recorder, _result
from tests.test_mcp_gateway_tools import _server as _gateway

UNSAFE = "browser_run_code_unsafe"
#: chrome without its code tool, every server.
NO_CODE = McpSelection(tool_exclude=(("chrome", frozenset({UNSAFE})),))
#: Only chrome, without its code and upload tools.
CHROME_SAFE = McpSelection(
    only=frozenset({"chrome"}),
    tool_exclude=(("chrome", frozenset({UNSAFE, "browser_file_upload"})),),
)


# --------------------------------------------------------------------------- #
#  The selection                                                               #
# --------------------------------------------------------------------------- #


class TestSelection:
    def test_what_it_allows(self):
        assert NO_CODE
        assert not NO_CODE.allows_tool(f"mcp__chrome__{UNSAFE}")
        assert NO_CODE.allows_tool("mcp__chrome__browser_click")
        # The same name of another server, and the other tools, stay.
        assert NO_CODE.allows_tool(f"mcp__docs__{UNSAFE}")
        assert NO_CODE.allows_tool("Bash") and NO_CODE.allows_tool("mcp__nerve__notify")
        assert NO_CODE.allows("chrome") and NO_CODE.excluded_tools("docs") == frozenset()

    def test_the_names_the_runtime_disallows(self):
        assert NO_CODE.disallowed() == [f"mcp__chrome__{UNSAFE}"]
        assert CHROME_SAFE.disallowed() == [
            "mcp__chrome__browser_file_upload", f"mcp__chrome__{UNSAFE}",
        ]
        # A server that the session does not get has nothing to turn off.
        kept_from = replace(NO_CODE, exclude=frozenset({"chrome"}))
        assert kept_from.disallowed() == []
        assert replace(NO_CODE, only=frozenset({"docs"})).disallowed() == []

    def test_parse(self):
        value = {" chrome ": [UNSAFE, f" {UNSAFE} ", "browser_file_upload"], "docs": []}
        selection = parse_selection(["chrome"], None, None, value)
        assert selection == CHROME_SAFE
        assert parse_selection(None, None, None, {}) == ALL_SERVERS
        assert parse_selection(None, None, None, {"docs": []}) == ALL_SERVERS

    @pytest.mark.parametrize("bad", [
        [UNSAFE], "chrome", {"chrome": UNSAFE}, {"chrome": [""]}, {"chrome": [1]},
        {"": [UNSAFE]}, {"chrome": None}, {"nerve": ["notify"]},
    ])
    def test_refusals(self, bad):
        with pytest.raises(ValueError, match="mcp_tools_exclude"):
            parse_selection(None, None, None, bad)

    def test_metadata_and_api_value(self):
        stored = CHROME_SAFE.to_metadata()
        assert stored == {
            "only": ["chrome"],
            "tool_exclude": {"chrome": ["browser_file_upload", UNSAFE]},
        }
        assert selection_from_metadata({METADATA_KEY: stored}) == CHROME_SAFE
        assert selection_from_metadata(json.dumps({METADATA_KEY: stored})) == CHROME_SAFE
        access = CHROME_SAFE.to_access()
        assert access == {
            "mcp_only": ["chrome"],
            "mcp_tools_exclude": {"chrome": ["browser_file_upload", UNSAFE]},
        }
        assert parse_access(access) == CHROME_SAFE
        assert parse_access({"mcp_tools_exclude": {"chrome": [UNSAFE]}}) == NO_CODE

    @pytest.mark.parametrize("damaged", [["chrome"], {"chrome": "x"}, {"nerve": ["notify"]}])
    def test_a_damaged_stored_value_gives_nothing(self, damaged):
        stored = {METADATA_KEY: {"only": ["chrome"], "tool_exclude": damaged}}
        assert selection_from_metadata(stored) == NOTHING

    def test_describe(self):
        assert CHROME_SAFE.describe() == (
            f"only chrome; without browser_file_upload, {UNSAFE} of chrome"
        )
        strict = replace(NO_CODE, tools=frozenset({"notify"}))
        assert strict.describe() == f"all; without {UNSAFE} of chrome; other tools: notify"

    def test_a_change_is_a_switch(self):
        """The engine compares the stored choice with the client's to know
        that the runtime must be rebuilt."""
        assert NO_CODE != ALL_SERVERS
        assert NO_CODE != replace(NO_CODE, tool_exclude=(("chrome", frozenset({"x"})),))
        assert hash(NO_CODE) == hash(McpSelection(tool_exclude=(("chrome", frozenset({UNSAFE})),)))


# --------------------------------------------------------------------------- #
#  The job                                                                     #
# --------------------------------------------------------------------------- #


def _write(tmp_path, *items) -> object:
    path = tmp_path / "jobs.yaml"
    path.write_text(yaml.safe_dump({"jobs": list(items)}, sort_keys=False))
    return path


class TestJob:
    def test_load_and_save(self, tmp_path):
        value = {"chrome": [UNSAFE, "browser_file_upload"]}
        path = _write(tmp_path, entry("a", mcp_only=["chrome"], mcp_tools_exclude=value))
        [job] = load_jobs(path, strict=True, build_gates=False)
        assert job.mcp_selection == CHROME_SAFE
        save_jobs([job], tmp_path / "out.yaml")
        [saved] = yaml.safe_load((tmp_path / "out.yaml").read_text())["jobs"]
        assert saved["mcp_tools_exclude"] == value
        save_jobs([CronJob(id="b", schedule="1h", prompt="p")], tmp_path / "none.yaml")
        assert "mcp_tools_exclude" not in (tmp_path / "none.yaml").read_text()

    @pytest.mark.parametrize("bad", [None, [UNSAFE], {"chrome": UNSAFE}, {"nerve": ["notify"]}])
    def test_a_value_that_cannot_be_read_drops_the_job_and_masks_the_built_in(
        self, tmp_path, bad,
    ):
        path = _write(tmp_path, {**entry("memory-maintenance"), "mcp_tools_exclude": bad})
        refused: set[str] = set()
        errors: list[str] = []
        assert load_jobs(path, errors=errors, build_gates=False, refused_limits=refused) == []
        assert refused == {"memory-maintenance"} and errors
        assert "mcp_tools_exclude" in LIMIT_KEYS

    def test_a_workflow_job_takes_none(self, tmp_path):
        workflow = {"engine": "claude-workflow", "prompt": "p", "budget_usd": 1}
        path = _write(tmp_path, {
            "id": "w", "schedule": "1h", "workflow": workflow,
            "mcp_tools_exclude": {"chrome": [UNSAFE]},
        })
        errors: list[str] = []
        assert load_jobs(path, errors=errors, build_gates=False) == []
        assert "workflow" in errors[0]


# --------------------------------------------------------------------------- #
#  The YAML edit                                                               #
# --------------------------------------------------------------------------- #


class TestPlan:
    def test_set_change_and_clear_keep_the_rest_of_the_file(self, tmp_path):
        head = "jobs:\n  # A job.\n  - id: a\n"
        tail = (
            "    schedule: 1h\n    prompt: p  # the prompt\n"
            "  - id: b\n    schedule: 1h\n    prompt: p\n"
        )
        path = tmp_path / "jobs.yaml"
        path.write_text(head + tail)

        def put(value):
            plan = setup_writer.plan_cron_job_lists(
                path, "a", setup_writer.MCP_TOOLS_JOB_KEYS, value,
            )
            assert plan.ok, plan.problem
            plan.publish()
            return path.read_text()

        text = put({"mcp_tools_exclude": {"chrome": ["browser_file_upload", UNSAFE]}})
        assert text == head + (
            "    mcp_tools_exclude:\n      chrome:\n      - browser_file_upload\n"
            f"      - {UNSAFE}\n"
        ) + tail
        text = put({"mcp_tools_exclude": {"docs": ["send"]}})
        assert yaml.safe_load(text)["jobs"][0]["mcp_tools_exclude"] == {"docs": ["send"]}
        assert put({}) == head + tail


# --------------------------------------------------------------------------- #
#  The service and the routes                                                  #
# --------------------------------------------------------------------------- #


def _listed(jobs, job_id):
    return next(job for job in jobs if job["id"] == job_id)


@pytest.mark.asyncio
class TestRoutes:
    async def test_the_route_round_trips(self, svc, bypass_auth, monkeypatch):  # noqa: F811
        monkeypatch.setattr("nerve.gateway.server._cron_service", svc)
        async with _client(bypass_auth) as client:
            async def put(value):
                response = await client.put(
                    "/api/cron/jobs/digest/mcp-tools", json={"mcp_tools_exclude": value},
                )
                assert response.status_code == 200, response.text
                jobs = (await client.get("/api/cron/jobs")).json()["jobs"]
                return _listed(jobs, "digest")["mcp_tools_exclude"]

            assert _listed(
                (await client.get("/api/cron/jobs")).json()["jobs"], "digest",
            )["mcp_tools_exclude"] is None
            assert await put({"chrome": [UNSAFE, " browser_file_upload "]}) == {
                "chrome": ["browser_file_upload", UNSAFE],
            }
            job = next(j for j in svc._jobs if j.id == "digest")
            assert job.mcp_selection.excluded_tools("chrome") == {UNSAFE, "browser_file_upload"}
            # The servers of the job stay as they are.
            assert job.mcp_only is None and job.mcp_exclude is None
            assert await put({"chrome": []}) is None
            assert await put({"docs": ["send"]}) == {"docs": ["send"]}
            assert await put(None) is None
        assert "mcp_tools_exclude" not in svc.config.cron.jobs_file.read_text()

    async def test_refusals(self, svc, bypass_auth, monkeypatch):  # noqa: F811
        monkeypatch.setattr("nerve.gateway.server._cron_service", svc)
        before = svc.config.cron.jobs_file.read_text()
        body = {"mcp_tools_exclude": {"chrome": [UNSAFE]}}
        url = "/api/cron/jobs/digest/mcp-tools"
        token = replace(TEST_ACTOR, kind="system", account_id=None)
        async with _client(bypass_auth, token) as client:
            assert (await client.put(url, json=body)).status_code == 403
        async with _client(bypass_auth) as client:
            assert (await client.put("/api/cron/jobs/nope/mcp-tools", json=body)).status_code == 404
            nerve = {"mcp_tools_exclude": {"nerve": ["notify"]}}
            assert (await client.put(url, json=nerve)).status_code == 409
            blank = {"mcp_tools_exclude": {"chrome": [" "]}}
            assert (await client.put(url, json=blank)).status_code == 409
            assert (await client.put(url, json={"mcp_tools_exclude": ["x"]})).status_code == 422
            svc.config.lockdown = True
            assert (await client.put(url, json=body)).status_code == 409
        assert svc.config.cron.jobs_file.read_text() == before

    async def test_a_file_that_cannot_be_edited_is_refused(self, svc):  # noqa: F811
        svc.config.cron.jobs_file.write_text("jobs: [{id: digest, schedule: 1h, prompt: p}]\n")
        await svc.reload()
        with pytest.raises(CronToggleRefused, match="MCP servers"):
            await svc.set_job_mcp_tools("digest", {"chrome": [UNSAFE]})


@pytest.mark.asyncio
class TestServerTools:
    @pytest.fixture
    def asked(self, svc, monkeypatch):  # noqa: F811
        """The servers that ``list_tools`` was asked about; it answers with one
        tool, or fails for a server named ``down``."""
        asked: list[str] = []

        async def fake(server, *, managed, timeout):
            asked.append(server.name)
            if server.name == "down":
                raise mcp_call.McpCallError("MCP server 'down' did not list its tools in 30 s")
            return [{"name": UNSAFE, "description": "Run code."}]

        monkeypatch.setattr(mcp_call, "list_tools", fake)
        down = McpServerConfig(name="down", type="http", url="http://127.0.0.1:3/mcp")
        svc.engine.current_mcp_servers = MagicMock(return_value=[*_servers(), down])
        svc.engine.managed_mcp = False
        svc.db.get_mcp_server_stats = AsyncMock(return_value=[
            {"name": "plugin_Notion_notion", "type": "plugin"},
        ])
        svc.db.get_mcp_tool_breakdown = AsyncMock(return_value=[{"tool_name": "search"}])
        return asked

    async def test_an_answer_is_kept_while_the_config_stays(self, svc, asked):  # noqa: F811
        answer = {"tools": [{"name": UNSAFE, "description": "Run code."}], "error": None}
        assert await svc.server_tools("chrome") == answer
        assert await svc.server_tools("chrome") == answer
        assert asked == ["chrome"]
        changed = [replace(s, url="http://127.0.0.1:9/mcp") if s.name == "chrome" else s
                   for s in svc.engine.current_mcp_servers()]
        svc.engine.current_mcp_servers = MagicMock(return_value=changed)
        await svc.server_tools("chrome")
        assert asked == ["chrome", "chrome"]
        with patch("nerve.cron.service.time.monotonic", return_value=1e12):
            await svc.server_tools("chrome")
        assert asked == ["chrome", "chrome", "chrome"]

    async def test_a_failure_is_kept_for_a_short_time(self, svc, asked):  # noqa: F811
        answer = await svc.server_tools("down")
        assert answer["tools"] == [] and "did not list" in answer["error"]
        await svc.server_tools("down")
        assert asked == ["down"]
        from nerve.cron import service as module

        now = module.time.monotonic()
        with patch("nerve.cron.service.time.monotonic",
                   return_value=now + module.SERVER_TOOLS_ERROR_TTL + 1):
            await svc.server_tools("down")
        assert asked == ["down", "down"]

    async def test_a_plugin_server_gives_the_tools_used(self, svc, asked):  # noqa: F811
        answer = await svc.server_tools("plugin_Notion_notion")
        assert answer == {"tools": [{"name": "search", "description": ""}], "error": None}
        assert asked == []

    async def test_the_route(self, svc, asked, bypass_auth, monkeypatch):  # noqa: F811
        monkeypatch.setattr("nerve.gateway.server._cron_service", svc)
        async with _client(bypass_auth) as client:
            ok = await client.get("/api/cron/mcp-servers/chrome/tools")
            assert ok.status_code == 200 and ok.json()["tools"][0]["name"] == UNSAFE
            for name in ("nope", "nerve"):
                missing = await client.get(f"/api/cron/mcp-servers/{name}/tools")
                assert missing.status_code == 404
        assert asked == ["chrome"]


# --------------------------------------------------------------------------- #
#  Listing the tools of a server                                               #
# --------------------------------------------------------------------------- #


@pytest.mark.asyncio
class TestListTools:
    async def test_an_http_server(self):
        async with _HttpMcpServer({"rows": []}) as fake:
            server = McpServerConfig(name="ch", type="http", url=fake.url)
            tools = await mcp_call.list_tools(server, managed=False, timeout=10)
        assert [tool["name"] for tool in tools] == ["run_select_query"]

    async def test_a_stdio_server(self, tmp_path):
        script = tmp_path / "server.py"
        script.write_text(textwrap.dedent('''
            import os
            from mcp.server.mcpserver import MCPServer

            server = MCPServer("fake")

            @server.tool(description="Runs code.\\n\\nOn the machine of the server.")
            def run_code(code: str) -> str:
                return code

            @server.tool(description=os.environ.get("FAKE_DESCRIPTION", ""))
            def click(ref: str) -> str:
                return ref

            server.run("stdio")
        '''))
        server = McpServerConfig(
            name="local", type="stdio", command=sys.executable, args=["-I", str(script)],
            env={"FAKE_DESCRIPTION": "Clicks."},
        )
        tools = await mcp_call.list_tools(server, managed=False, timeout=30)
        assert tools == [
            {"name": "run_code", "description": "Runs code. On the machine of the server."},
            {"name": "click", "description": "Clicks."},
        ]

    async def test_failures_name_the_server_only(self):
        secret = {"Authorization": "Bearer s3cret"}
        down = McpServerConfig(name="down", type="http", url="http://127.0.0.1:9/mcp",
                               headers=secret)
        with pytest.raises(mcp_call.McpCallError) as caught:
            await mcp_call.list_tools(down, managed=False, timeout=5)
        assert "'down'" in str(caught.value) and "s3cret" not in str(caught.value)
        off = replace(down, enabled=False)
        with pytest.raises(mcp_call.McpCallError, match="disabled"):
            await mcp_call.list_tools(off, managed=False, timeout=5)
        odd = replace(down, type="grpc")
        with pytest.raises(mcp_call.McpCallError, match="unknown type"):
            await mcp_call.list_tools(odd, managed=False, timeout=5)
        missing = McpServerConfig(name="gone", type="stdio", command="/nonexistent/server")
        with pytest.raises(mcp_call.McpCallError, match="'gone'"):
            await mcp_call.list_tools(missing, managed=False, timeout=5)

    async def test_a_server_of_the_gateway(self, monkeypatch):
        recorder = Recorder(
            httpx.Response(200, json=_result(1, {
                "tools": [{"name": "a", "description": "First."}, {"bad": 1}],
                "nextCursor": "p2",
            })),
            httpx.Response(200, json=_result(2, {"tools": [{"name": "b"}]})),
        )
        tools = await _gateway(recorder).list_tools()
        assert tools == [{"name": "a", "description": "First."}, {"name": "b", "description": ""}]
        assert recorder.body(0)["method"] == "tools/list" and recorder.body(0)["params"] == {}
        assert recorder.body(1)["params"] == {"cursor": "p2"}

        made = []
        monkeypatch.setattr(mcp_call, "McpGatewayServer", lambda url, timeout: made.append(url)
                            or _gateway(Recorder(httpx.Response(
                                200, json=_result(1, {"tools": [{"name": "c"}]}),
                            ))))
        server = McpServerConfig(name="docs", type="http", url="http://192.0.2.1/s/docs/mcp")
        assert await mcp_call.list_tools(server, managed=True, timeout=5) == [
            {"name": "c", "description": ""},
        ]
        assert made == [server.url]

    async def test_a_gateway_answer_without_tools(self):
        from nerve.mcp_gateway import GatewayCallError

        recorder = Recorder(httpx.Response(200, json=_result(1, {"nope": []})))
        with pytest.raises(GatewayCallError, match="without a list of tools"):
            await _gateway(recorder).list_tools()


# --------------------------------------------------------------------------- #
#  The backends                                                                #
# --------------------------------------------------------------------------- #


class TestBackends:
    def test_claude_disallows_them(self, real_engine, tmp_path):  # noqa: F811
        claude = real_engine._backends["claude"]

        def disallowed(mcp):
            with patch.object(claude, "_build_hooks", return_value={}):
                return claude._build_options(_spec(tmp_path, mcp)).disallowed_tools

        assert f"mcp__chrome__{UNSAFE}" in disallowed(NO_CODE)
        assert not any(name.startswith("mcp__chrome__") for name in disallowed(ALL_SERVERS))
        kept_from = replace(NO_CODE, exclude=frozenset({"chrome"}))
        assert not any(name.startswith("mcp__chrome__") for name in disallowed(kept_from))

    @pytest.mark.asyncio
    async def test_claude_refuses_a_call(self, real_engine, tmp_path):  # noqa: F811
        claude = real_engine._backends["claude"]
        hooks = claude._build_hooks(_spec(tmp_path, NO_CODE))["PreToolUse"]
        [matcher] = [m for m in hooks if m.matcher == "mcp__.*"]

        async def decision(tool):
            answer = await matcher.hooks[0]({"tool_name": tool}, "t", None)
            return answer["hookSpecificOutput"].get("permissionDecision")

        assert await decision(f"mcp__chrome__{UNSAFE}") == "deny"
        assert await decision("mcp__chrome__browser_click") is None

    def test_codex_disables_them_for_the_session_and_its_workers(self, real_engine, tmp_path):  # noqa: F811
        codex = real_engine._backends["codex"]
        overrides = codex.build_config_overrides(_spec(tmp_path, NO_CODE))
        entry_ = f"mcp_servers.chrome.disabled_tools={json.dumps([UNSAFE])}"
        assert entry_ in overrides
        assert not any(o.startswith("mcp_servers.docs.disabled_tools") for o in overrides)
        # extra_config's entry for the server is merged in, never after it.
        codex.codex.extra_config = {"mcp_servers.chrome.disabled_tools": ["browser_tabs"]}
        try:
            overrides = codex.build_config_overrides(_spec(tmp_path, NO_CODE))
        finally:
            codex.codex.extra_config = {}
        disabled = [o for o in overrides if o.startswith("mcp_servers.chrome.disabled_tools")]
        assert disabled == [
            f"mcp_servers.chrome.disabled_tools={json.dumps(sorted(['browser_tabs', UNSAFE]))}",
        ]
        assert codex.build_config_overrides(_spec(tmp_path, ALL_SERVERS)).count(entry_) == 0

    def test_antigravity_disables_them(self, real_engine, tmp_path, monkeypatch):  # noqa: F811
        from nerve.agent.backends.antigravity import backend as module

        server = lambda **kwargs: SimpleNamespace(**kwargs)  # noqa: E731
        types = SimpleNamespace(McpStreamableHttpServer=server, McpStdioServer=server)
        monkeypatch.setattr(module, "_sdk", lambda: SimpleNamespace(types=types))
        backend = real_engine._backends.get("antigravity")
        if backend is None:
            backend = module.AntigravityBackend(
                real_engine.config, real_engine._backends["claude"]._deps,
            )
        servers = {s.name: s for s in backend.mcp_servers(_spec(tmp_path, NO_CODE))}
        assert servers["chrome"].disabled_tools == [UNSAFE]
        assert not hasattr(servers["docs"], "disabled_tools")


# --------------------------------------------------------------------------- #
#  A chat                                                                      #
# --------------------------------------------------------------------------- #


@pytest.mark.asyncio
async def test_a_chat_stores_and_reads_it(db):
    from nerve.agent.sessions import SessionManager

    await SessionManager(db).get_or_create("s", source="web", actor=None)
    assert await db.set_session_tool_access("s", CHROME_SAFE)
    assert selection_from_metadata((await db.get_session("s"))["metadata"]) == CHROME_SAFE
    assert not await db.set_session_tool_access("s", CHROME_SAFE)
    assert await db.set_session_tool_access("s", replace(CHROME_SAFE, tool_exclude=()))

"""The MCP servers of a cron job (``mcp_only``, ``mcp_exclude`` in jobs.yaml):
the job, the YAML edit, the service and routes, and the session's runtime."""

from __future__ import annotations

import json
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import yaml

from nerve import setup_writer
from nerve.agent.mcp_selection import (
    ALL_SERVERS,
    METADATA_KEY,
    McpSelection,
    parse_selection,
    selection_from_metadata,
)
from nerve.config import McpServerConfig, NerveConfig
from nerve.cron.jobs import CronJob, load_jobs, save_jobs
from nerve.cron.service import CronToggleRefused
from tests.actor_rows import ensure_actor_row
from tests.conftest import TEST_ACTOR
from tests.test_context_window import _build, _engine, _meta
from tests.test_cron_toggle import DOCUMENTED, _client, svc  # noqa: F401 (fixture)
from tests.test_cron_toggle import _job as entry

ONLY_DOCS = McpSelection(only=frozenset({"docs"}))
NO_CHROME = McpSelection(exclude=frozenset({"chrome"}))
STRICT = McpSelection(only=frozenset({"docs"}), tools=frozenset({"notify"}))


def _servers() -> list[McpServerConfig]:
    return [
        McpServerConfig(name="chrome", type="http", url="http://127.0.0.1:1/mcp",
                        headers={"Authorization": "chrome-secret"}),
        McpServerConfig(name="docs", type="http", url="http://127.0.0.1:2/mcp"),
    ]


# --------------------------------------------------------------------------- #
#  The selection and the job                                                   #
# --------------------------------------------------------------------------- #


class TestSelection:
    def test_what_each_choice_allows(self):
        def allowed(selection):
            return [n for n in ("nerve", "chrome", "docs") if selection.allows(n)]

        assert allowed(ALL_SERVERS) == ["nerve", "chrome", "docs"]
        assert allowed(NO_CHROME) == ["nerve", "docs"]
        assert allowed(ONLY_DOCS) == ["nerve", "docs"]
        assert allowed(McpSelection(only=frozenset())) == ["nerve"]

    def test_tools(self):
        assert not NO_CHROME.allows_tool("mcp__chrome__browser_navigate")
        assert NO_CHROME.allows_tool("mcp__docs__search")
        assert not ONLY_DOCS.allows_tool("mcp__plugin_Notion_notion__search")
        assert ONLY_DOCS.allows_tool("mcp__nerve__notify")
        assert ONLY_DOCS.allows_tool("Bash")

    @pytest.mark.parametrize("selection", [
        ALL_SERVERS, ONLY_DOCS, NO_CHROME, McpSelection(only=frozenset()), STRICT,
        McpSelection(tools=frozenset()),
    ])
    def test_it_survives_the_metadata(self, selection):
        stored = selection.to_metadata()
        metadata = {METADATA_KEY: stored} if stored else {}
        assert selection_from_metadata(json.dumps(metadata)) == selection

    @pytest.mark.parametrize("stored", [None, [], "chrome", {}, {"only": "docs"}, {"exclude": [1]}])
    def test_a_damaged_record_gives_no_server(self, stored):
        selection = selection_from_metadata({METADATA_KEY: stored})
        assert selection.only == selection.tools == frozenset()

    @pytest.mark.parametrize("metadata", ['{"mcp_selection": {"only"', "{", "[1]", '"x"', [1]])
    def test_metadata_that_cannot_be_read_gives_no_server(self, metadata):
        selection = selection_from_metadata(metadata)
        assert selection.only == selection.tools == frozenset()

    @pytest.mark.parametrize("metadata", [None, "", "{}", "null", {}, '{"effort": "low"}'])
    def test_no_metadata_is_no_limit(self, metadata):
        assert selection_from_metadata(metadata) == ALL_SERVERS

    @pytest.mark.parametrize(("only", "exclude"), [
        ("docs", None), ({}, None), ([1], None), ([""], None),
        (["docs"], ["chrome"]), (None, ["nerve"]),
    ])
    def test_what_is_refused(self, only, exclude):
        with pytest.raises(ValueError):
            parse_selection(only, exclude)


class TestJob:
    def test_load_and_save(self, tmp_path):
        path = tmp_path / "jobs.yaml"
        path.write_text(yaml.safe_dump({"jobs": [
            entry("all"), entry("only", mcp_only=["docs"]), entry("none", mcp_only=[]),
            entry("without", mcp_exclude=["chrome"]),
        ]}))
        expected = [ALL_SERVERS, ONLY_DOCS, McpSelection(only=frozenset()), NO_CHROME]
        jobs = load_jobs(path, strict=True)
        assert [job.mcp_selection for job in jobs] == expected
        save_jobs(jobs, path)
        assert [job.mcp_selection for job in load_jobs(path, strict=True)] == expected

    @pytest.mark.parametrize("line", [
        "mcp_only:", "mcp_exclude:", "mcp_only: docs", "mcp_exclude: [nerve]",
    ])
    def test_a_choice_that_cannot_be_read_drops_the_job(self, tmp_path, line):
        """It must not run with the servers that the file wants to keep from it."""
        path = tmp_path / "jobs.yaml"
        path.write_text(f"jobs:\n- id: a\n  schedule: 1h\n  prompt: p\n  {line}\n")
        errors: list[str] = []
        assert load_jobs(path, errors=errors) == []
        assert "mcp_" in errors[0]

    def test_a_refused_override_keeps_the_built_in_job_from_running(self, tmp_path, caplog):
        """The built-in job of the id would run with every server and tool
        that the entry of jobs.yaml wants to keep from it."""
        from tests.test_cron import _loaded

        system = [entry("inbox"), entry("other")]
        with caplog.at_level("ERROR", logger="nerve.cron.service"):
            loaded = _loaded(tmp_path, system, [entry("inbox", mcp_only="mail")])
        assert set(loaded) == {"other"}
        assert any(
            "inbox" in r.getMessage() and "does not run either" in r.getMessage()
            for r in caplog.records
        )
        for limit in ({"mcp_only": None}, {"tools_only": "notify"}, {"mcp_exclude": ["nerve"]}):
            assert set(_loaded(tmp_path, system, [entry("inbox", **limit)])) == {"other"}

    def test_other_overrides_are_as_before(self, tmp_path):
        from tests.test_cron import _loaded

        system = [entry("inbox"), entry("other")]
        # Refused for another reason, and naming no limit: the built-in job runs.
        loaded = _loaded(tmp_path, system, [entry("inbox", backend="nope")])
        assert set(loaded) == {"inbox", "other"} and loaded["inbox"].mcp_selection == ALL_SERVERS
        # A limit that loads replaces the built-in job.
        loaded = _loaded(tmp_path, system, [entry("inbox", mcp_only=["mail"])])
        assert loaded["inbox"].mcp_selection == McpSelection(only=frozenset({"mail"}))

    def test_a_workflow_job_has_no_choice(self):
        with pytest.raises(ValueError, match="workflow"):
            CronJob(id="a", schedule="1h", mcp_exclude=["chrome"],
                    workflow={"engine": "claude", "prompt": "p", "budget_usd": 1})


# --------------------------------------------------------------------------- #
#  The YAML edit                                                               #
# --------------------------------------------------------------------------- #


def _set(path, job_id, value):
    plan = setup_writer.plan_cron_job_lists(path, job_id, setup_writer.MCP_JOB_KEYS, value)
    assert plan.ok, plan.problem
    plan.publish()
    return path.read_text()


class TestPlan:
    def test_set_change_and_clear_keep_the_rest_of_the_file(self, tmp_path):
        path = tmp_path / "jobs.yaml"
        path.write_text(DOCUMENTED)
        id_line = "  - id: morning-digest\n"

        text = _set(path, "morning-digest", {"mcp_exclude": ["chrome", "docs"]})
        assert text == DOCUMENTED.replace(
            id_line, id_line + "    mcp_exclude:\n    - chrome\n    - docs\n",
        )
        text = _set(path, "morning-digest", {"mcp_only": []})
        assert text == DOCUMENTED.replace(id_line, id_line + "    mcp_only: []\n")
        assert _set(path, "morning-digest", {}) == DOCUMENTED
        assert not setup_writer.plan_cron_job_lists(
            path, "morning-digest", setup_writer.MCP_JOB_KEYS, {},
        ).changes_anything

    @pytest.mark.parametrize("written", [
        "    mcp_only: [docs, chrome]  # two\n",
        "    mcp_only:\n      - docs\n      # why\n      - chrome\n",
        "    mcp_only:\n    - docs\n    - chrome\n",
        "    mcp_only: [docs,\n      chrome]\n",
    ])
    def test_every_way_to_write_the_list_is_replaced(self, tmp_path, written):
        head = "jobs:\n  - id: a\n    schedule: 1h\n"
        tail = "\n    # The prompt.\n    prompt: p\n  - id: b\n    schedule: 1h\n    prompt: p\n"
        path = tmp_path / "jobs.yaml"
        path.write_text(head + written + tail)
        assert _set(path, "a", {}) == head + tail

    def test_the_last_job_without_a_final_newline(self, tmp_path):
        path = tmp_path / "jobs.yaml"
        path.write_text("jobs:\n- schedule: 1h\n  prompt: p\n  id: a")
        text = _set(path, "a", {"mcp_exclude": ["no"]})
        assert yaml.safe_load(text)["jobs"][0]["mcp_exclude"] == ["no"]

    def test_a_file_of_nerve_stays_in_the_layout_nerve_writes(self, tmp_path):
        """Nerve only dumps system.yaml again when it is exactly its own dump."""
        path = tmp_path / "system.yaml"
        path.write_text(yaml.safe_dump({"jobs": [entry("a")]}, sort_keys=False))
        text = _set(path, "a", {"mcp_exclude": ["chrome"]})
        assert text == yaml.safe_dump(yaml.safe_load(text), sort_keys=False)

    def test_a_flow_mapping_is_refused(self, tmp_path):
        path = tmp_path / "jobs.yaml"
        path.write_text("jobs: [{id: a, schedule: 1h, prompt: p}]\n")
        plan = setup_writer.plan_cron_job_lists(
            path, "a", setup_writer.MCP_JOB_KEYS, {"mcp_only": []},
        )
        assert plan.problem == setup_writer.CRON_FILE_HAND_EDITED


# --------------------------------------------------------------------------- #
#  The service and the routes                                                  #
# --------------------------------------------------------------------------- #


def _listed(jobs, job_id):
    return next(job for job in jobs if job["id"] == job_id)


@pytest.mark.asyncio
class TestService:
    async def test_the_route_round_trips(self, svc, bypass_auth, monkeypatch):  # noqa: F811
        monkeypatch.setattr("nerve.gateway.server._cron_service", svc)
        async with _client(bypass_auth) as client:
            async def put(body):
                response = await client.put("/api/cron/jobs/digest/mcp", json=body)
                assert response.status_code == 200, response.text
                jobs = (await client.get("/api/cron/jobs")).json()["jobs"]
                return _listed(jobs, "digest")["mcp"]

            chosen = {"mode": "exclude", "servers": ["chrome"]}
            assert await put(chosen) == chosen
            job = next(j for j in svc._jobs if j.id == "digest")
            assert job.mcp_selection == NO_CHROME
            assert await put({"mode": "only", "servers": []}) == {"mode": "only", "servers": []}
            everything = {"mode": "all", "servers": []}
            assert await put({"mode": "exclude", "servers": []}) == everything
            assert await put(everything) == everything
        assert "mcp_" not in svc.config.cron.jobs_file.read_text()

    async def test_refusals(self, svc, bypass_auth, monkeypatch):  # noqa: F811
        monkeypatch.setattr("nerve.gateway.server._cron_service", svc)
        before = svc.config.cron.jobs_file.read_text()
        body = {"mode": "exclude", "servers": ["chrome"]}
        token = replace(TEST_ACTOR, kind="system", account_id=None)
        async with _client(bypass_auth, token) as client:
            assert (await client.put("/api/cron/jobs/digest/mcp", json=body)).status_code == 403
        async with _client(bypass_auth) as client:
            assert (await client.put("/api/cron/jobs/nope/mcp", json=body)).status_code == 404
            nerve = {"mode": "exclude", "servers": ["nerve"]}
            assert (await client.put("/api/cron/jobs/digest/mcp", json=nerve)).status_code == 409
            svc.config.lockdown = True
            assert (await client.put("/api/cron/jobs/digest/mcp", json=body)).status_code == 409
        assert svc.config.cron.jobs_file.read_text() == before

    async def test_a_file_that_cannot_be_edited_names_the_servers(self, svc):  # noqa: F811
        svc.config.cron.jobs_file.write_text("jobs: [{id: digest, schedule: 1h, prompt: p}]\n")
        await svc.reload()
        with pytest.raises(CronToggleRefused, match="MCP servers"):
            await svc.set_job_mcp("digest", "only", [])

    async def test_the_servers_to_choose_from(self, svc):  # noqa: F811
        off = McpServerConfig(name="off", type="http", url="http://x", enabled=False)
        svc.engine.current_mcp_servers = MagicMock(return_value=[*_servers(), off])
        svc.db.get_mcp_server_stats = AsyncMock(return_value=[
            {"name": "nerve", "type": "sdk"}, {"name": "gone", "type": "http"},
            {"name": "plugin_Notion_notion", "type": "plugin"},
        ])
        svc.engine.managed_mcp = False
        names = [s["name"] for s in await svc.mcp_servers()]
        assert names == ["chrome", "docs", "plugin_Notion_notion"]
        svc.engine.managed_mcp = True
        assert [s["name"] for s in await svc.mcp_servers()] == ["chrome", "docs"]

    async def test_a_run_gets_the_choice_of_its_job(self):
        from tests.test_context_window import _make_cron_service, _make_job, _pers_job

        service = _make_cron_service()
        await service._run_job_inner(_make_job(mcp_exclude=["chrome"]))
        assert service.engine.run_cron.call_args.kwargs["mcp"] == NO_CHROME
        await service._run_job_inner(_pers_job(mcp_only=["docs"]))
        assert service.engine.run_persistent_cron.call_args.kwargs["mcp"] == ONLY_DOCS


# --------------------------------------------------------------------------- #
#  The engine                                                                  #
# --------------------------------------------------------------------------- #


@pytest.mark.asyncio
class TestEngine:
    async def test_a_run_stamps_the_choice_and_an_edit_replaces_it(self, db, tmp_path, monkeypatch):
        engine, _ = _engine(db, tmp_path)
        await ensure_actor_row(db, db.system_actor)
        monkeypatch.setattr(engine, "_run_turn", AsyncMock())
        monkeypatch.setattr(engine, "_teardown_oneshot_client", AsyncMock())

        await engine.run_cron(job_id="n", prompt="p", run_id="r1", mcp=ONLY_DOCS)
        assert selection_from_metadata(await _meta(db, "cron:n:r1")) == ONLY_DOCS

        sid = "cron:w:g1"
        for selection in (NO_CHROME, ONLY_DOCS, ALL_SERVERS):
            await engine.run_persistent_cron(job_id="w", prompt="p", session_id=sid, mcp=selection)
            assert selection_from_metadata(await _meta(db, sid)) == selection
        assert METADATA_KEY not in await _meta(db, sid)

    async def test_a_changed_choice_rebuilds_the_client(self, db, tmp_path):
        engine, _ = _engine(db, tmp_path)
        first = await _build(engine, "c", "cron", {METADATA_KEY: NO_CHROME.to_metadata()})
        assert first.spec.mcp == NO_CHROME
        assert await engine._get_or_create_client("c", "cron", None) is first
        await db.set_session_tool_access("c", ONLY_DOCS)
        second = await engine._get_or_create_client("c", "cron", None)
        assert second is not first and second.spec.mcp == ONLY_DOCS
        assert (await _build(engine, "web")).spec.mcp == ALL_SERVERS


# --------------------------------------------------------------------------- #
#  The backends                                                                #
# --------------------------------------------------------------------------- #


@pytest.fixture
def real_engine(db, tmp_path):
    from nerve.agent.engine import AgentEngine

    engine = AgentEngine(NerveConfig.from_dict({"workspace": str(tmp_path)}), db)
    engine._mcp_servers_cache = _servers()
    return engine


def _spec(tmp_path, mcp=ALL_SERVERS):
    from nerve.agent.backends.base import SessionSpec

    return SessionSpec(
        session_id="s1", source="cron", model=None, effort="high",
        system_prompt="You are Nerve.", cwd=str(tmp_path), mcp=mcp,
    )


class TestBackends:
    def test_claude(self, real_engine, tmp_path):
        claude = real_engine._backends["claude"]

        def names(mcp):
            with patch.object(claude, "_build_hooks", return_value={}):
                return set(claude._build_options(_spec(tmp_path, mcp)).mcp_servers)

        assert names(ALL_SERVERS) == {"nerve", "chrome", "docs"}
        assert names(NO_CHROME) == {"nerve", "docs"}
        assert names(McpSelection(only=frozenset())) == {"nerve"}

    @pytest.mark.asyncio
    async def test_claude_refuses_a_plugin_server(self, real_engine, tmp_path):
        claude = real_engine._backends["claude"]

        def matchers(mcp):
            hooks = claude._build_hooks(_spec(tmp_path, mcp))["PreToolUse"]
            return [m for m in hooks if m.matcher == "mcp__.*"]

        assert matchers(ALL_SERVERS) == []
        [matcher] = matchers(ONLY_DOCS)

        async def decision(tool):
            answer = await matcher.hooks[0]({"tool_name": tool}, "t", None)
            return answer["hookSpecificOutput"].get("permissionDecision")

        assert await decision("mcp__plugin_Notion_notion__search") == "deny"
        assert await decision("mcp__docs__search") is None
        assert await decision("mcp__nerve__notify") is None

    def test_codex(self, real_engine, tmp_path):
        codex = real_engine._backends["codex"]
        for mcp, there in ((ALL_SERVERS, True), (NO_CHROME, False)):
            spec = _spec(tmp_path, mcp)
            overrides = codex.build_config_overrides(spec)
            assert any(o.startswith("mcp_servers.chrome.") for o in overrides) is there
            assert any(o.startswith("mcp_servers.docs.") for o in overrides)
            assert ("chrome-secret" in codex.build_env(spec).values()) is there

    def test_antigravity(self, real_engine, tmp_path, monkeypatch):
        from nerve.agent.backends.antigravity import backend as module

        server = lambda **kwargs: SimpleNamespace(**kwargs)  # noqa: E731
        types = SimpleNamespace(McpStreamableHttpServer=server, McpStdioServer=server)
        monkeypatch.setattr(module, "_sdk", lambda: SimpleNamespace(types=types))
        backend = real_engine._backends.get("antigravity")
        if backend is None:
            backend = module.AntigravityBackend(
                real_engine.config, real_engine._backends["claude"]._deps,
            )

        def names(mcp):
            return {s.name for s in backend.mcp_servers(_spec(tmp_path, mcp))} - {"nerve"}

        assert names(ALL_SERVERS) == {"chrome", "docs"}
        assert names(NO_CHROME) == {"docs"}


# --------------------------------------------------------------------------- #
#  tools_only                                                                  #
# --------------------------------------------------------------------------- #


class TestToolsOnly:
    def test_what_it_allows(self):
        assert [t for t in (
            "Bash", "notify", "mcp__nerve__notify", "mcp__nerve__memorize",
            "mcp__docs__search", "mcp__chrome__click",
        ) if STRICT.allows_tool(t)] == ["notify", "mcp__nerve__notify", "mcp__docs__search"]

    def test_a_job_loads_and_saves_it(self, tmp_path):
        path = tmp_path / "jobs.yaml"
        path.write_text(yaml.safe_dump({"jobs": [
            entry("a", mcp_only=["docs"], tools_only=["notify"]),
        ]}))
        save_jobs(load_jobs(path, strict=True), path)
        assert load_jobs(path, strict=True)[0].mcp_selection == STRICT

    @pytest.mark.parametrize("extra", [
        {"tools_only": None}, {"tools_only": "notify"},
    ])
    def test_a_limit_that_cannot_be_kept_drops_the_job(self, tmp_path, extra):
        path = tmp_path / "jobs.yaml"
        path.write_text(yaml.safe_dump({"jobs": [entry("a", **extra)]}))
        errors: list[str] = []
        assert load_jobs(path, errors=errors) == [] and "tools_only" in errors[0]

    @pytest.mark.asyncio
    async def test_the_route(self, svc, bypass_auth, monkeypatch):  # noqa: F811
        monkeypatch.setattr("nerve.gateway.server._cron_service", svc)
        before = svc.config.cron.jobs_file.read_text()
        async with _client(bypass_auth) as client:
            async def put(tools):
                return await client.put("/api/cron/jobs/digest/tools", json={"tools": tools})

            assert (await put(["notify"])).status_code == 200
            jobs = (await client.get("/api/cron/jobs")).json()["jobs"]
            assert _listed(jobs, "digest")["tools_only"] == ["notify"]
            assert (await put(None)).status_code == 200
            assert svc.config.cron.jobs_file.read_text() == before
            assert (await client.put("/api/cron/jobs/digest/tools", json={})).status_code == 422

    @pytest.mark.asyncio
    async def test_the_tools_to_choose_from(
        self, svc, real_engine, bypass_auth, monkeypatch,  # noqa: F811
    ):
        from nerve.agent.tool_catalog import BUILTIN_TOOLS

        monkeypatch.setattr("nerve.gateway.server._cron_service", svc)
        seen = []

        def excluded(config, library):
            seen.append(library)
            return {"send_channel_message"}

        monkeypatch.setattr("nerve.agent.backends.base.config_excluded_tools", excluded)
        # A real engine: its registry, and its library, which is a property.
        svc.engine = real_engine
        svc.config.houseofagents.enabled = False
        async with _client(bypass_auth) as client:
            tools = (await client.get("/api/cron/tools")).json()["tools"]

        names = [tool["name"] for tool in tools]
        built_in = [name for name, _ in BUILTIN_TOOLS]
        assert names[: len(built_in)] == built_in
        assert {t["source"] for t in tools[: len(built_in)]} == {"built-in"}
        nerve = names[len(built_in):]
        assert nerve == sorted(nerve) and len(set(names)) == len(names)
        assert "notify" in nerve and "task_create" in nerve
        assert "send_channel_message" not in names
        assert not [name for name in names if name.startswith("hoa_")]
        notify = next(t for t in tools if t["name"] == "notify")
        assert notify == {
            "name": "notify", "source": "nerve",
            "description": "Send an async notification to the user.",
        }
        assert all(tool["description"] and "\n" not in tool["description"] for tool in tools)
        assert seen == [real_engine.library]

    @pytest.mark.parametrize(("text", "line"), [
        ("Send it. Then more.", "Send it."),
        ("Read the messages, e.g. of a thread. More.", "Read the messages, e.g. of a thread."),
        ("No stop at all", "No stop at all"),
        ("One\nline wrapped.\n\nA second paragraph.", "One line wrapped."),
        ("Version 1.2 of it. More.", "Version 1.2 of it."),
    ])
    def test_the_line_of_a_tool_of_nerve(self, text, line):
        from nerve.agent.tool_catalog import first_sentence

        assert first_sentence(text) == line

    def test_a_long_line_is_cut(self):
        from nerve.agent.tool_catalog import first_sentence

        line = first_sentence("word " * 100, limit=40)
        assert len(line) <= 40 and line.endswith("…")

    @pytest.mark.asyncio
    async def test_a_backend_that_cannot_limit_runs_no_turn(self, db, tmp_path):
        engine, backend = _engine(db, tmp_path)
        with pytest.raises(RuntimeError, match="tools_only"):
            await _build(engine, "c", "cron", {METADATA_KEY: STRICT.to_metadata()})
        assert backend.built == []

    @pytest.mark.asyncio
    async def test_claude(self, real_engine, tmp_path):
        claude = real_engine._backends["claude"]
        claude._deps.claude_plugins = lambda: [{"type": "local", "path": "/p"}]
        with patch("nerve.agent.tools.build_session_mcp_server") as build:
            limited = claude._build_options(_spec(tmp_path, STRICT))
            served = {t.name for t in real_engine.registry.list(include_hoa=True)}
            assert served - build.call_args.kwargs["exclude"] == {"notify"}
            free = claude._build_options(_spec(tmp_path))
        assert limited.tools == ["notify"] and free.tools is None
        assert limited.plugins == [] and free.plugins
        assert set(limited.mcp_servers) == {"nerve", "docs"}

        hooks = [h for m in limited.hooks["PreToolUse"] if m.matcher is None for h in m.hooks]
        for tool, denied in (("Bash", True), ("mcp__nerve__notify", False)):
            answers = [await h({"tool_name": tool, "tool_input": {}}, "t", None) for h in hooks]
            assert any(
                a["hookSpecificOutput"].get("permissionDecision") == "deny" for a in answers
            ) is denied

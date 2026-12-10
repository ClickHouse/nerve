"""Skill sources, qualified ids, the skill set of a session, usage fields.

A read-only test source serves ``@test/<slug>`` skills from folders that the
test chooses, so that a test can add a skill or replace a folder after a
session's prompt was built.
"""

from __future__ import annotations

import json
import shutil
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest

import nerve.config as cfg
from nerve.agent.backends import BackendCapabilities
from nerve.agent.engine import AgentEngine
from nerve.agent.tools.handlers.skills import (
    skill_create_handler,
    skill_get_handler,
    skill_list_handler,
    skill_read_reference_handler,
    skill_run_script_handler,
    skill_update_handler,
)
from nerve.agent.tools.registry import ToolContext
from nerve.config import NerveConfig
from nerve.skills.manager import (
    ReadOnlySkillError,
    SkillIdError,
    SkillManager,
    validate_skill_id,
)
from nerve.skills.sources import (
    SkillEntry,
    SkillSource,
    WorkspaceSource,
    is_qualified_id,
)

TEST_READ_ONLY = "This skill is provided by the test source and cannot be changed here."


def _write(folder: Path, *, name: str, version: str = "1.0.0",
           body: str = "Do the thing.", ref: str | None = None,
           script: str | None = None) -> Path:
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "SKILL.md").write_text(
        f"---\nname: {name}\ndescription: Skill {name}.\nversion: {version}\n---\n\n{body}\n",
        encoding="utf-8",
    )
    if ref is not None:
        (folder / "references").mkdir(exist_ok=True)
        (folder / "references" / "guide.md").write_text(ref, encoding="utf-8")
    if script is not None:
        (folder / "scripts").mkdir(exist_ok=True)
        (folder / "scripts" / "run.sh").write_text(script, encoding="utf-8")
    return folder


class _TestSource(SkillSource):
    """Read only, ``@test/<slug>``, one folder for each slug that the test
    sets, and a digest for each skill."""

    name = "test"
    label = "the test source"
    read_only = True

    def __init__(self):
        self.folders: dict[str, Path] = {}
        self.digests: dict[str, str] = {}

    def accepts(self, skill_id: str) -> bool:
        return is_qualified_id(skill_id) and skill_id.startswith("@test/")

    def _entry(self, slug: str) -> SkillEntry | None:
        folder = self.folders.get(slug)
        if folder is None or not (folder / "SKILL.md").is_file():
            return None
        return SkillEntry(f"@test/{slug}", self.name, folder, self.digests.get(slug))

    def list_skills(self) -> list[SkillEntry]:
        return [e for slug in sorted(self.folders) if (e := self._entry(slug))]

    def resolve(self, skill_id: str) -> SkillEntry | None:
        if not self.accepts(skill_id):
            return None
        return self._entry(skill_id.split("/", 1)[1])


@pytest.fixture
def unlocked(monkeypatch):
    monkeypatch.setattr(cfg, "_config", NerveConfig(lockdown=False))


@pytest.fixture
def env(tmp_path, unlocked):
    workspace = tmp_path / "ws"
    config_dir = tmp_path / "cfg"
    (workspace / "skills").mkdir(parents=True)
    (config_dir / "skills").mkdir(parents=True)
    source = _TestSource()
    return SimpleNamespace(
        tmp=tmp_path,
        workspace=workspace,
        config_dir=config_dir,
        ws_skills=workspace / "skills",
        platform_skills=config_dir / "skills",
        source=source,
    )


@pytest.fixture
def mgr(env, db):
    return SkillManager(env.workspace, db, config_dir=env.config_dir, sources=[env.source])


def _add(env, slug: str, **kwargs) -> Path:
    folder = _write(env.tmp / "test-source" / slug, name=slug, **kwargs)
    env.source.folders[slug] = folder
    env.source.digests[slug] = f"sha256:{slug}"
    return folder


def _ctx(mgr: SkillManager, skill_set=None) -> ToolContext:
    return ToolContext(session_id="test-session", skill_manager=mgr, skill_set=skill_set)


def _text(result) -> str:
    return result.content[0]["text"]


NOT_IN_SESSION = (
    "Skill {id} is not available in this session. It is available in a new session."
)


class TestIds:
    @pytest.mark.parametrize("bad", [
        "@Test/x", "@a/b/c", "@/x", "../x", "@a/.x", "@a/", "@a", "a/b", "", ".x",
        "@-a/x", "@a b/x",
    ])
    def test_the_validator_refuses(self, bad):
        with pytest.raises(SkillIdError):
            validate_skill_id(bad)

    @pytest.mark.parametrize("good", ["deploy", "My_Skill", "@acme/deploy", "@a-1/x.y+z"])
    def test_the_validator_accepts(self, good):
        assert validate_skill_id(good) == good

    def test_the_workspace_source_takes_only_bare_ids(self, tmp_path):
        source = WorkspaceSource(tmp_path)
        assert source.accepts("deploy")
        assert not source.accepts("@acme/deploy")
        assert source.resolve("@acme/deploy") is None

    @pytest.mark.asyncio
    async def test_a_change_to_a_qualified_id_that_no_source_has_is_refused(
        self, env, mgr,
    ):
        (env.ws_skills / "@acme").mkdir()
        _write(env.ws_skills / "@acme" / "deploy", name="deploy")

        with pytest.raises(SkillIdError):
            await mgr.update_skill("@acme/deploy", "---\nname: x\n---\n")
        with pytest.raises(SkillIdError):
            await mgr.delete_skill("@acme/deploy")

        assert (env.ws_skills / "@acme" / "deploy" / "SKILL.md").exists()
        assert await mgr.get_skill("@acme/deploy") is None

    @pytest.mark.asyncio
    async def test_a_create_with_a_qualified_name_makes_no_workspace_skill(self, env, mgr):
        with pytest.raises(SkillIdError, match="no '@' and no '/'"):
            await mgr.create_skill("@acme/deploy", "A skill.")

        assert list(env.ws_skills.iterdir()) == []

    @pytest.mark.asyncio
    async def test_a_read_only_source_must_say_so(self, env, db):
        class _Writable(_TestSource):
            read_only = False

        with pytest.raises(ValueError, match="read only"):
            SkillManager(env.workspace, db, sources=[_Writable()])


class TestQualifiedIdsInTheTools:
    @pytest.mark.asyncio
    async def test_all_six_tools(self, env, mgr, db):
        _add(env, "alpha", ref="the guide", script="echo from-alpha\n")
        await mgr.discover()
        ctx = _ctx(mgr, mgr.session_skill_set())

        listed = _text(await skill_list_handler(ctx, {}))
        got = _text(await skill_get_handler(ctx, {"name": "@test/alpha"}))
        ref = _text(await skill_read_reference_handler(
            ctx, {"name": "@test/alpha", "path": "guide.md"},
        ))
        out = _text(await skill_run_script_handler(
            ctx, {"name": "@test/alpha", "path": "run.sh"},
        ))
        update = _text(await skill_update_handler(
            ctx, {"name": "@test/alpha", "content": "---\nname: x\n---\nchanged\n"},
        ))
        create = _text(await skill_create_handler(
            ctx, {"name": "@test/alpha", "description": "A copy."},
        ))

        assert "- **alpha** (`@test/alpha`): [test, read only] Skill alpha." in listed
        assert "Source: test (read only)" in got and "Do the thing." in got
        assert "`references/guide.md`" in got and "`run.sh`" in got
        assert ref == "the guide"
        assert out.strip() == "from-alpha"
        assert TEST_READ_ONLY in update
        assert "provided by the test source" in create
        assert "Do the thing." in (env.source.folders["alpha"] / "SKILL.md").read_text(
            encoding="utf-8",
        )
        assert list(env.ws_skills.iterdir()) == []

    @pytest.mark.asyncio
    async def test_the_manager_refuses_changes_with_one_error_type(self, env, mgr):
        _add(env, "alpha")
        _write(env.platform_skills / "beta", name="beta")
        await mgr.discover()

        for skill_id, message in (
            ("@test/alpha", TEST_READ_ONLY),
            ("beta", "This skill is provided by the platform and cannot be changed here."),
        ):
            with pytest.raises(ReadOnlySkillError, match=message):
                await mgr.update_skill(skill_id, "changed")
            with pytest.raises(ReadOnlySkillError, match=message):
                await mgr.delete_skill(skill_id)

    @pytest.mark.asyncio
    async def test_the_prompt_index_lists_a_qualified_id(self, env, mgr, db, tmp_path):
        _add(env, "alpha")
        await mgr.discover()
        engine = AgentEngine(NerveConfig.from_dict({"workspace": str(env.workspace)}), db)
        engine._skill_manager = mgr

        summaries = engine._collect_skill_summaries()

        assert [s["id"] for s in summaries] == ["@test/alpha"]
        from nerve.agent.prompts import _format_skills_list
        assert "- **alpha** (`@test/alpha`): Skill alpha" in _format_skills_list(summaries)

    @pytest.mark.asyncio
    async def test_a_qualified_skill_keeps_its_source_until_the_next_scan(self, env, mgr):
        _add(env, "alpha")
        await mgr.discover()

        del env.source.folders["alpha"]

        assert mgr.source("@test/alpha") == "test"
        assert mgr.source("@other/alpha") == "workspace"
        await mgr.discover()
        assert mgr.source("@test/alpha") == "workspace"

    @pytest.mark.asyncio
    async def test_off_and_on_for_a_qualified_id(self, env, mgr, db):
        _add(env, "alpha")
        await mgr.discover()

        assert await mgr.toggle_skill("@test/alpha", False)
        await mgr.discover()

        assert await db.get_skill_preferences() == {"@test/alpha": False}
        assert "is turned off" in _text(await skill_get_handler(
            _ctx(mgr), {"name": "@test/alpha"},
        ))


class TestSessionSkillSet:
    @pytest.mark.asyncio
    async def test_a_read_only_skill_added_after_the_prompt_is_refused_in_the_session(
        self, env, mgr,
    ):
        _add(env, "alpha")
        await mgr.discover()
        old = _ctx(mgr, mgr.session_skill_set())

        _add(env, "beta", ref="beta guide", script="echo beta\n")
        await mgr.discover()
        new = _ctx(mgr, mgr.session_skill_set())

        refused = NOT_IN_SESSION.format(id="@test/beta")
        assert _text(await skill_get_handler(old, {"name": "@test/beta"})) == refused
        assert _text(await skill_read_reference_handler(
            old, {"name": "@test/beta", "path": "guide.md"},
        )) == refused
        assert _text(await skill_run_script_handler(
            old, {"name": "@test/beta", "path": "run.sh"},
        )) == refused
        assert "`@test/beta`" not in _text(await skill_list_handler(old, {}))

        assert "Do the thing." in _text(await skill_get_handler(new, {"name": "@test/beta"}))
        assert "`@test/beta`" in _text(await skill_list_handler(new, {}))
        # A context that no session prompt made reads live.
        assert "Do the thing." in _text(await skill_get_handler(_ctx(mgr), {"name": "@test/beta"}))

    @pytest.mark.asyncio
    async def test_a_replaced_folder_keeps_the_sessions_folder(self, env, mgr, db):
        _add(env, "alpha", version="1.0.0", body="first body", ref="first guide",
             script="echo first\n")
        await mgr.discover()
        old = _ctx(mgr, mgr.session_skill_set())

        second = _write(env.tmp / "second" / "alpha", name="alpha", version="2.0.0",
                        body="second body", ref="second guide", script="echo second\n")
        env.source.folders["alpha"] = second
        env.source.digests["alpha"] = "sha256:second"
        await mgr.discover()
        new = _ctx(mgr, mgr.session_skill_set())

        old_get = _text(await skill_get_handler(old, {"name": "@test/alpha"}))
        assert "first body" in old_get and "(v1.0.0)" in old_get
        assert _text(await skill_read_reference_handler(
            old, {"name": "@test/alpha", "path": "guide.md"},
        )) == "first guide"
        assert _text(await skill_run_script_handler(
            old, {"name": "@test/alpha", "path": "run.sh"},
        )).strip() == "first"

        new_get = _text(await skill_get_handler(new, {"name": "@test/alpha"}))
        assert "second body" in new_get and "(v2.0.0)" in new_get

        usage = await db.get_skill_usage("@test/alpha")
        assert sorted((u["version"], u["digest"]) for u in usage) == [
            ("1.0.0", "sha256:alpha"), ("2.0.0", "sha256:second"),
        ]

    @pytest.mark.asyncio
    async def test_a_workspace_skill_created_in_the_session_works_at_once(self, env, mgr):
        _add(env, "alpha")
        await mgr.discover()
        ctx = _ctx(mgr, mgr.session_skill_set())

        await skill_create_handler(ctx, {
            "name": "fresh", "description": "Made in the session.", "content": "fresh body",
        })
        got = _text(await skill_get_handler(ctx, {"name": "fresh"}))
        listed = _text(await skill_list_handler(ctx, {}))

        assert "fresh body" in got and "Source: workspace" in got
        assert "- **fresh** (`fresh`): Made in the session." in listed
        assert "`@test/alpha`" in listed

    @pytest.mark.asyncio
    async def test_session_context_lists_the_sessions_skills(self, env, mgr):
        from nerve.agent.tools.handlers.memory import session_context_handler

        _add(env, "alpha")
        _write(env.ws_skills / "own", name="own")
        await mgr.discover()
        held = mgr.session_skill_set()
        _add(env, "beta")
        await mgr.discover()

        in_session = _text(await session_context_handler(
            _ctx(mgr, held), {"topic": "a test"},
        ))
        live = _text(await session_context_handler(_ctx(mgr), {"topic": "a test"}))

        assert "`@test/alpha`" in in_session and "`own`" in in_session
        assert "`@test/beta`" not in in_session
        assert "`@test/beta`" in live

    @pytest.mark.asyncio
    async def test_workspace_skills_stay_live_in_skill_list(self, env, mgr):
        _write(env.ws_skills / "own", name="own")
        _write(env.ws_skills / "gone", name="gone")
        await mgr.discover()
        ctx = _ctx(mgr, mgr.session_skill_set())

        await skill_update_handler(ctx, {
            "name": "own", "content": "---\nname: own\ndescription: Changed now.\n---\nbody\n",
        })
        await mgr.delete_skill("gone")
        listed = _text(await skill_list_handler(ctx, {}))

        assert "- **own** (`own`): Changed now." in listed
        assert "`gone`" not in listed

    @pytest.mark.asyncio
    async def test_the_off_check_stays_live_with_a_set(self, env, mgr):
        _add(env, "alpha")
        await mgr.discover()
        await mgr.toggle_skill("@test/alpha", False)
        ctx = _ctx(mgr, mgr.session_skill_set())
        assert "`@test/alpha`" not in _text(await skill_list_handler(ctx, {}))

        await mgr.toggle_skill("@test/alpha", True)

        assert "Do the thing." in _text(await skill_get_handler(ctx, {"name": "@test/alpha"}))
        assert "`@test/alpha`" in _text(await skill_list_handler(ctx, {}))
        await mgr.toggle_skill("@test/alpha", False)
        assert "is turned off" in _text(await skill_get_handler(ctx, {"name": "@test/alpha"}))

    @pytest.mark.asyncio
    async def test_a_platform_skill_in_the_set(self, env, mgr):
        """The platform is a read-only source too: the set holds its skills."""
        platform = _write(env.platform_skills / "beta", name="beta", body="platform body")
        await mgr.discover()
        ctx = _ctx(mgr, mgr.session_skill_set())

        moved = env.tmp / "moved-beta"
        shutil.move(platform, moved)
        _write(env.platform_skills / "gamma", name="gamma")
        await mgr.discover()

        assert _text(await skill_get_handler(ctx, {"name": "gamma"})) == (
            NOT_IN_SESSION.format(id="gamma")
        )
        shutil.move(moved, platform)
        assert "platform body" in _text(await skill_get_handler(ctx, {"name": "beta"}))


class TestLockdownAfterTheSetWasTaken:
    """A reload can turn lockdown on while sessions run. A locked instance does
    not read platform skills, so the held set no longer gives them."""

    @pytest.mark.asyncio
    async def test_a_held_platform_skill_is_left_out_after_lockdown(
        self, env, mgr, monkeypatch,
    ):
        beta = _write(env.platform_skills / "beta", name="beta", ref="guide", script="echo hi\n")
        _write(env.ws_skills / "shared", name="shared", body="workspace body")
        _write(env.platform_skills / "shared", name="shared", body="platform body")
        await mgr.discover()
        ctx = _ctx(mgr, mgr.session_skill_set())
        assert "Do the thing." in _text(await skill_get_handler(ctx, {"name": "beta"}))

        # A reload that turns lockdown on, and its skill scan.
        monkeypatch.setattr(cfg, "_config", NerveConfig(lockdown=True))
        await mgr.discover()

        assert _text(await skill_get_handler(ctx, {"name": "beta"})) == "Skill not found: beta"
        assert _text(await skill_read_reference_handler(
            ctx, {"name": "beta", "path": "guide.md"},
        )) == "Reference not found: beta/guide.md"
        assert "script not found" in _text(await skill_run_script_handler(
            ctx, {"name": "beta", "path": "run.sh"},
        ))
        listed = _text(await skill_list_handler(ctx, {}))
        assert "`beta`" not in listed
        # The workspace skill with the id of a platform skill is in effect,
        # as for a live lookup on a locked instance.
        assert "workspace body" in _text(await skill_get_handler(ctx, {"name": "shared"}))
        assert "- **shared** (`shared`)" in listed
        assert beta.is_dir()

    @pytest.mark.asyncio
    async def test_a_source_name_that_the_manager_does_not_have_is_not_available(
        self, mgr,
    ):
        assert mgr.source_available("test")
        assert mgr.source_available("platform")
        assert not mgr.source_available("workspace")
        assert not mgr.source_available("nobody")


class TestUsage:
    @pytest.mark.asyncio
    async def test_skill_get_records_session_source_version_and_digest(self, env, mgr, db):
        _add(env, "alpha", version="3.1.0")
        _write(env.ws_skills / "own", name="own", version="0.2.0")
        await mgr.discover()
        ctx = _ctx(mgr, mgr.session_skill_set())

        await skill_get_handler(ctx, {"name": "@test/alpha"})
        await skill_get_handler(ctx, {"name": "own"})

        [alpha] = await db.get_skill_usage("@test/alpha")
        [own] = await db.get_skill_usage("own")
        assert {k: alpha[k] for k in ("session_id", "source", "version", "digest", "action")} == {
            "session_id": "test-session", "source": "test", "version": "3.1.0",
            "digest": "sha256:alpha", "action": "get",
        }
        assert {k: own[k] for k in ("session_id", "source", "version", "digest", "action")} == {
            "session_id": "test-session", "source": "workspace", "version": "0.2.0",
            "digest": None, "action": "get",
        }

    @pytest.mark.asyncio
    async def test_create_and_update_rows_do_not_count(self, env, mgr, db):
        ctx = _ctx(mgr)
        await skill_create_handler(ctx, {"name": "own", "description": "Mine."})
        await skill_update_handler(ctx, {
            "name": "own", "content": "---\nname: own\ndescription: Mine.\nversion: 1.1.0\n---\nbody\n",
        })
        await skill_get_handler(ctx, {"name": "own"})

        actions = sorted(u["action"] for u in await db.get_skill_usage("own"))
        assert actions == ["create", "get", "update"]
        [stats] = await db.get_skill_stats("own")
        assert stats["total_invocations"] == 1
        [all_stats] = await db.get_skill_stats()
        assert all_stats["total_invocations"] == 1
        row = {s["id"]: s for s in await db.get_all_skills_with_stats()}["own"]
        assert row["total_invocations"] == 1 and row["success_count"] == 1

    @pytest.mark.asyncio
    async def test_only_create_and_update_give_no_stats(self, env, mgr, db):
        ctx = _ctx(mgr)
        await skill_create_handler(ctx, {"name": "own", "description": "Mine."})

        assert await db.get_skill_stats("own") == []
        row = {s["id"]: s for s in await db.get_all_skills_with_stats()}["own"]
        assert row["total_invocations"] == 0 and row["last_used"] is None

    @pytest.mark.asyncio
    async def test_v075_adds_the_columns(self):
        import aiosqlite

        from nerve.db.migrations import v013_skills, v075_skill_usage_fields

        async with aiosqlite.connect(":memory:") as db:
            await v013_skills.up(db)
            await db.execute(
                "INSERT INTO skill_usage (skill_id, session_id, invoked_by) VALUES ('old', 's', 'model')"
            )
            await v075_skill_usage_fields.up(db)
            await v075_skill_usage_fields.up(db)

            rows = await db.execute_fetchall(
                "SELECT source, version, digest, action FROM skill_usage WHERE skill_id = 'old'"
            )
            assert rows == [(None, None, None, "get")]


class _Client:
    def is_alive(self) -> bool:
        return True

    async def disconnect(self) -> None:
        pass


class _RecordingBackend:
    name = "codex"
    capabilities = BackendCapabilities(
        cost_is_cumulative=False, supports_idle_stream=False,
        supports_cache_ttl=False, interactive_builtins=False,
        reports_context_window=True,
    )

    def __init__(self, engine: AgentEngine):
        self.engine = engine
        self.specs = []
        self.tool_contexts: list[ToolContext] = []

    def default_model(self, source):
        return "gpt-6-sol"

    def excluded_tools(self):
        return set()

    def validate_resume_target(self, native_id, cwd):
        return True

    async def create_client(self, spec):
        self.specs.append(spec)
        # As the Claude backend does when it builds the session's MCP server.
        self.tool_contexts.append(self.engine._build_tool_context(spec.session_id))
        return _Client()


class TestEngine:
    @pytest.mark.asyncio
    async def test_the_engine_takes_the_set_with_the_prompt(self, env, mgr, db):
        _add(env, "alpha")
        await mgr.discover()
        engine = AgentEngine(NerveConfig.from_dict({
            "workspace": str(env.workspace),
            "codex": {"home_dir": str(env.tmp / "codex-home"), "model": "gpt-6-sol"},
        }), db)
        engine._skill_manager = mgr
        backend = engine._backends["codex"] = _RecordingBackend(engine)
        await db.create_session("s1", source="web", backend="codex", actor=None)

        await engine._get_or_create_client("s1", "web", None)

        first = engine.session_skill_set("s1")
        assert set(first.skills) == {"@test/alpha"}
        assert backend.tool_contexts[0].skill_set is first
        assert "`@test/alpha`" in backend.specs[0].system_prompt

        # A skill that arrives later is in the next build of the prompt.
        _add(env, "beta")
        await mgr.discover()
        assert "is not available in this session" in _text(await skill_get_handler(
            backend.tool_contexts[0], {"name": "@test/beta"},
        ))
        await engine._discard_client("s1")
        assert engine.session_skill_set("s1") is None
        await engine._get_or_create_client("s1", "web", None)

        second = engine.session_skill_set("s1")
        assert set(second.skills) == {"@test/alpha", "@test/beta"}
        assert backend.tool_contexts[1].skill_set is second
        assert "`@test/beta`" in backend.specs[1].system_prompt

    @pytest.mark.asyncio
    async def test_the_mcp_endpoint_gives_the_sessions_set(self, env, mgr, db):
        from nerve.mcp_server.http import build_ctx_resolver

        _add(env, "alpha")
        await mgr.discover()
        held = mgr.session_skill_set()
        engine = SimpleNamespace(
            config=NerveConfig.from_dict({"workspace": str(env.workspace)}),
            db=db, _memory_bridge=None, _xmemory_bridge=None, _skill_manager=mgr,
            notification_service=None,
            session_skill_set=lambda sid: held if sid == "s1" else None,
        )
        await db.create_session("s1", source="web", actor=None)

        class _Resolver:
            async def resolve(self, **kwargs):
                return "s1"

        ctx = await build_ctx_resolver(engine, _Resolver())(None)

        assert ctx.session_id == "s1"
        assert ctx.skill_set is held


@asynccontextmanager
async def _no_lifespan(_app):
    yield


class TestRoutes:
    @pytest.fixture
    def client(self, env, mgr, db, monkeypatch, bypass_auth):
        from nerve.gateway import server
        from nerve.gateway.routes import _deps as deps_module

        config = NerveConfig(lockdown=False)
        config.workspace = env.workspace
        monkeypatch.setattr(cfg, "_config", config)
        monkeypatch.setattr(
            deps_module, "_deps",
            deps_module.RouteDeps(engine=SimpleNamespace(_skill_manager=mgr), db=db),
        )
        monkeypatch.setattr(server, "lifespan", _no_lifespan)
        app = bypass_auth(server.create_app())
        return httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://nerve-test",
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize("path", ["@test/alpha", "%40test%2Falpha"])
    async def test_every_route_takes_an_id_with_a_slash(self, env, mgr, db, client, path):
        _add(env, "alpha")
        await mgr.discover()
        await mgr.record_usage("@test/alpha", session_id="s1", source="test")

        async with client as http:
            listed = (await http.get("/api/skills")).json()["skills"]
            detail = await http.get(f"/api/skills/{path}")
            usage = await http.get(f"/api/skills/{path}/usage")
            toggle = await http.patch(f"/api/skills/{path}/toggle", json={"enabled": False})
            put = await http.put(f"/api/skills/{path}", json={"content": "changed"})
            delete = await http.delete(f"/api/skills/{path}")
            synced = (await http.post("/api/skills/sync")).json()["skills"]

        assert {s["id"]: s["source"] for s in listed} == {"@test/alpha": "test"}
        assert detail.status_code == 200
        assert (detail.json()["id"], detail.json()["source"]) == ("@test/alpha", "test")
        assert usage.status_code == 200
        assert usage.json()["stats"]["total_invocations"] == 1
        assert toggle.json() == {"id": "@test/alpha", "enabled": False}
        assert not (await db.get_skill_row("@test/alpha"))["enabled"]
        assert (put.status_code, put.json()["detail"]) == (403, TEST_READ_ONLY)
        assert (delete.status_code, delete.json()["detail"]) == (403, TEST_READ_ONLY)
        assert {s["id"]: s["source"] for s in synced} == {"@test/alpha": "test"}

    @pytest.mark.asyncio
    async def test_a_skill_whose_slug_is_usage(self, env, mgr, db, client):
        _add(env, "usage")
        await mgr.discover()
        await mgr.record_usage("@test/usage", session_id="s1")

        async with client as http:
            detail = await http.get("/api/skills/@test/usage")
            usage = await http.get("/api/skills/@test/usage/usage")
            toggle = await http.patch("/api/skills/@test/usage/toggle", json={"enabled": False})

        assert detail.status_code == 200 and detail.json()["id"] == "@test/usage"
        assert usage.status_code == 200
        assert usage.json()["stats"]["total_invocations"] == 1
        assert toggle.status_code == 200

    @pytest.mark.asyncio
    @pytest.mark.parametrize("method,path", [
        ("GET", "/api/skills/a/b"),
        ("GET", "/api/skills/@a/b/c/usage"),
        ("PATCH", "/api/skills/@Test/x/toggle"),
        ("PUT", "/api/skills/@a/.x"),
        ("DELETE", "/api/skills/@a/b/c"),
    ])
    async def test_a_route_refuses_a_string_that_is_not_an_id(
        self, env, mgr, client, method, path,
    ):
        kwargs = {}
        if method == "PATCH":
            kwargs["json"] = {"enabled": False}
        if method == "PUT":
            kwargs["json"] = {"content": "x"}

        async with client as http:
            resp = await http.request(method, path, **kwargs)

        assert resp.status_code == 400
        assert "invalid skill id" in json.dumps(resp.json())

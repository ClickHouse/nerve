"""The on or off choice for a skill, and creates that never replace a skill.

The choice is kept in ``skill_preferences``, apart from the ``skills`` index,
so it holds when a skill is missing for one scan, across a restart and across
a sync. The skill tools refuse a skill that is off, and a create refuses an id
that already has a folder.
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import httpx
import pytest

import nerve.config as cfg
from nerve.agent.tools.handlers.skills import (
    skill_create_handler,
    skill_get_handler,
    skill_list_handler,
    skill_read_reference_handler,
    skill_run_script_handler,
)
from nerve.agent.tools.registry import ToolContext
from nerve.config import NerveConfig
from nerve.skills.manager import SkillExistsError, SkillManager


def _skill(root: Path, skill_id: str, *, description: str = "A test skill.",
           body: str = "Do the thing.") -> Path:
    skill_dir = root / skill_id
    skill_dir.mkdir(parents=True, exist_ok=True)
    (skill_dir / "SKILL.md").write_text(
        f"---\nname: {skill_id}\ndescription: {description}\n---\n\n{body}\n",
        encoding="utf-8",
    )
    return skill_dir


def _with_files(skill_dir: Path) -> Path:
    (skill_dir / "references").mkdir()
    (skill_dir / "references" / "guide.md").write_text("the guide", encoding="utf-8")
    (skill_dir / "scripts").mkdir()
    (skill_dir / "scripts" / "hello.sh").write_text("echo hello\n", encoding="utf-8")
    return skill_dir


@pytest.fixture
def unlocked(monkeypatch):
    monkeypatch.setattr(cfg, "_config", NerveConfig(lockdown=False))


@pytest.fixture
def dirs(tmp_path, unlocked):
    workspace = tmp_path / "ws"
    config_dir = tmp_path / "cfg"
    (workspace / "skills").mkdir(parents=True)
    (config_dir / "skills").mkdir(parents=True)
    return SimpleNamespace(
        tmp=tmp_path,
        workspace=workspace,
        config_dir=config_dir,
        ws_skills=workspace / "skills",
        platform_skills=config_dir / "skills",
    )


@pytest.fixture
def mgr(dirs, db):
    return SkillManager(dirs.workspace, db, config_dir=dirs.config_dir)


def _ctx(mgr: SkillManager) -> ToolContext:
    return ToolContext(session_id="test-session", skill_manager=mgr)


def _text(result) -> str:
    return result.content[0]["text"]


async def _summary_ids(mgr: SkillManager) -> set[str]:
    return {s["id"] for s in await mgr.get_enabled_summaries()}


def _cached_on(mgr: SkillManager) -> set[str]:
    """The skills that the system prompt's index lists (the engine reads the
    cache)."""
    return {sid for sid, meta in mgr._cache.items() if meta.enabled}


class TestOffStateHolds:
    @pytest.mark.asyncio
    async def test_off_holds_when_a_platform_skill_is_missing_for_one_scan(
        self, dirs, mgr, db,
    ):
        skill_dir = _skill(dirs.platform_skills, "beta")
        await mgr.discover()
        assert await mgr.toggle_skill("beta", False)

        parked = dirs.tmp / "parked-beta"
        skill_dir.rename(parked)
        await mgr.discover()
        assert await db.get_skill_row("beta") is None
        parked.rename(skill_dir)
        await mgr.discover()

        assert not (await db.get_skill_row("beta"))["enabled"]
        assert mgr._cache["beta"].enabled is False
        assert "beta" not in await _summary_ids(mgr)
        assert "beta" not in _cached_on(mgr)

    @pytest.mark.asyncio
    async def test_off_holds_across_a_scan_in_lockdown(self, dirs, mgr, db, monkeypatch):
        _skill(dirs.platform_skills, "beta")
        await mgr.discover()
        await mgr.toggle_skill("beta", False)

        monkeypatch.setattr(cfg, "_config", NerveConfig(lockdown=True))
        await mgr.discover()
        monkeypatch.setattr(cfg, "_config", NerveConfig(lockdown=False))
        await mgr.discover()

        assert not (await db.get_skill_row("beta"))["enabled"]
        assert "beta" not in _cached_on(mgr)

    @pytest.mark.asyncio
    async def test_off_holds_across_a_restart(self, dirs, mgr, db):
        _skill(dirs.ws_skills, "alpha")
        _skill(dirs.platform_skills, "beta")
        await mgr.discover()
        await mgr.toggle_skill("alpha", False)
        await mgr.toggle_skill("beta", False)

        restarted = SkillManager(dirs.workspace, db, config_dir=dirs.config_dir)
        await restarted.discover()

        assert restarted._cache["alpha"].enabled is False
        assert restarted._cache["beta"].enabled is False
        assert _cached_on(restarted) == set()
        assert await _summary_ids(restarted) == set()
        assert not await restarted.is_enabled("beta")

    @pytest.mark.asyncio
    async def test_usage_records_stay_when_the_skill_is_missing_for_one_scan(
        self, dirs, mgr, db,
    ):
        skill_dir = _skill(dirs.platform_skills, "beta")
        await mgr.discover()
        await mgr.record_usage("beta", session_id="s1")
        await mgr.record_usage("beta", session_id="s2")

        parked = dirs.tmp / "parked-beta"
        skill_dir.rename(parked)
        await mgr.discover()
        assert len(await db.get_skill_usage("beta")) == 2
        parked.rename(skill_dir)
        await mgr.discover()

        assert {u["session_id"] for u in await db.get_skill_usage("beta")} == {"s1", "s2"}
        stats = {s["id"]: s for s in await db.get_all_skills_with_stats()}
        assert stats["beta"]["total_invocations"] == 2

    @pytest.mark.asyncio
    async def test_an_update_keeps_a_workspace_skill_off(self, dirs, mgr, db):
        _skill(dirs.ws_skills, "alpha")
        await mgr.discover()
        await mgr.toggle_skill("alpha", False)

        await mgr.update_skill("alpha", "---\nname: alpha\ndescription: New.\n---\nnew\n")

        assert not (await db.get_skill_row("alpha"))["enabled"]
        assert mgr._cache["alpha"].enabled is False
        assert "alpha" not in _cached_on(mgr)

    @pytest.mark.asyncio
    async def test_a_turned_on_skill_stays_on_after_a_scan(self, dirs, mgr, db):
        _skill(dirs.platform_skills, "beta")
        await mgr.discover()
        await mgr.toggle_skill("beta", False)
        await mgr.toggle_skill("beta", True)

        await mgr.discover()

        assert (await db.get_skill_row("beta"))["enabled"]
        assert "beta" in _cached_on(mgr)
        assert await db.get_skill_preferences() == {"beta": True}

    @pytest.mark.asyncio
    async def test_delete_removes_the_preference_and_the_usage_records(
        self, dirs, mgr, db,
    ):
        _skill(dirs.ws_skills, "alpha")
        await mgr.discover()
        await mgr.toggle_skill("alpha", False)
        await mgr.record_usage("alpha", session_id="s1")

        await mgr.delete_skill("alpha")

        assert await db.get_skill_preferences() == {}
        assert await db.get_skill_usage("alpha") == []
        assert await db.get_skill_row("alpha") is None

    @pytest.mark.asyncio
    @pytest.mark.parametrize("scan_first", [True, False])
    async def test_a_create_after_a_folder_was_removed_by_hand_is_on(
        self, dirs, mgr, db, scan_first,
    ):
        import shutil

        skill_dir = _skill(dirs.ws_skills, "alpha")
        await mgr.discover()
        await mgr.toggle_skill("alpha", False)
        shutil.rmtree(skill_dir)
        if scan_first:
            await mgr.discover()

        await mgr.create_skill("alpha", "A new skill.")

        assert (await db.get_skill_row("alpha"))["enabled"]
        assert await mgr.is_enabled("alpha")
        assert "alpha" in _cached_on(mgr)


class _NoMemory:
    available = False

    def __init__(self, *args, **kwargs):
        pass

    async def initialize(self):
        return False

    async def aclose(self):
        pass


class TestEngine:
    @pytest.mark.asyncio
    async def test_the_prompt_index_leaves_out_an_off_skill_after_a_restart(
        self, dirs, db,
    ):
        from nerve.agent.engine import AgentEngine

        _skill(dirs.ws_skills, "alpha")
        _skill(dirs.platform_skills, "beta")
        config = NerveConfig.from_dict({"workspace": str(dirs.workspace)})
        config.config_dir = dirs.config_dir

        async def _start() -> AgentEngine:
            engine = AgentEngine(config, db)
            with patch("nerve.memory.memu_bridge.MemUBridge", _NoMemory), \
                 patch("nerve.memory.xmemory_bridge.XmemoryBridge", _NoMemory), \
                 patch("nerve.config.load_claude_code_plugins"):
                await engine.initialize()
            return engine

        first = await _start()
        try:
            await first._skill_manager.toggle_skill("beta", False)
        finally:
            await first.shutdown()

        second = await _start()
        try:
            ids = {s["id"] for s in second._collect_skill_summaries()}
            assert ids == {"alpha"}
        finally:
            await second.shutdown()


class TestToolsRespectOff:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("where", ["workspace", "platform"])
    async def test_get_reference_and_script_refuse_an_off_skill(
        self, dirs, mgr, db, where,
    ):
        root = dirs.ws_skills if where == "workspace" else dirs.platform_skills
        _with_files(_skill(root, "beta"))
        await mgr.discover()
        ctx = _ctx(mgr)
        await mgr.toggle_skill("beta", False)

        off = "Skill beta is turned off. A person can turn it on in the Skills page."
        assert _text(await skill_get_handler(ctx, {"name": "beta"})) == off
        assert _text(await skill_read_reference_handler(
            ctx, {"name": "beta", "path": "guide.md"},
        )) == off
        assert _text(await skill_run_script_handler(
            ctx, {"name": "beta", "path": "hello.sh"},
        )) == off
        assert await db.get_skill_usage("beta") == []

        # The same context, as in a running session: the check is live.
        await mgr.toggle_skill("beta", True)
        assert "Do the thing." in _text(await skill_get_handler(ctx, {"name": "beta"}))
        assert _text(await skill_read_reference_handler(
            ctx, {"name": "beta", "path": "guide.md"},
        )) == "the guide"
        assert _text(await skill_run_script_handler(
            ctx, {"name": "beta", "path": "hello.sh"},
        )).strip() == "hello"

    @pytest.mark.asyncio
    async def test_the_check_reads_the_database_not_the_cache(self, dirs, mgr, db):
        """A choice that another process wrote (a second manager on the same
        database) applies at once."""
        _skill(dirs.platform_skills, "beta")
        await mgr.discover()
        other = SkillManager(dirs.workspace, db, config_dir=dirs.config_dir)
        await other.discover()

        await other.toggle_skill("beta", False)

        assert mgr._cache["beta"].enabled is True
        assert "is turned off" in _text(await skill_get_handler(_ctx(mgr), {"name": "beta"}))

    @pytest.mark.asyncio
    async def test_skill_list_leaves_out_an_off_skill(self, dirs, mgr):
        _skill(dirs.ws_skills, "alpha")
        _skill(dirs.platform_skills, "beta")
        await mgr.discover()
        await mgr.toggle_skill("beta", False)

        text = _text(await skill_list_handler(_ctx(mgr), {}))

        assert "`alpha`" in text
        assert "`beta`" not in text


class TestNoOverwrite:
    @pytest.mark.asyncio
    async def test_skill_create_refuses_an_existing_id(self, dirs, mgr):
        skill_dir = _skill(dirs.ws_skills, "alpha", body="the original")
        before = (skill_dir / "SKILL.md").read_text(encoding="utf-8")
        await mgr.discover()

        result = await skill_create_handler(
            _ctx(mgr), {"name": "alpha", "description": "A replacement."},
        )

        assert _text(result) == (
            "A skill with the id alpha exists. Use skill_update to change it, "
            "or choose another name."
        )
        assert (skill_dir / "SKILL.md").read_text(encoding="utf-8") == before

    @pytest.mark.asyncio
    async def test_create_refuses_a_folder_with_no_skill_md(self, dirs, mgr):
        folder = dirs.ws_skills / "alpha"
        folder.mkdir()
        (folder / "notes.txt").write_text("someone's notes", encoding="utf-8")

        with pytest.raises(SkillExistsError):
            await mgr.create_skill("alpha", "A new skill.")

        assert not (folder / "SKILL.md").exists()
        assert (folder / "notes.txt").read_text(encoding="utf-8") == "someone's notes"

    @pytest.mark.asyncio
    async def test_a_failed_write_leaves_no_folder(self, dirs, mgr, monkeypatch):
        real_write = Path.write_text

        def _fail_skill_md(self, *args, **kwargs):
            if self.name == "SKILL.md":
                raise OSError("disk full")
            return real_write(self, *args, **kwargs)

        monkeypatch.setattr(Path, "write_text", _fail_skill_md)
        with pytest.raises(OSError, match="disk full"):
            await mgr.create_skill("alpha", "A new skill.")
        monkeypatch.setattr(Path, "write_text", real_write)

        assert not (dirs.ws_skills / "alpha").exists()
        assert (await mgr.create_skill("alpha", "A new skill.")).id == "alpha"

    @pytest.mark.asyncio
    async def test_a_new_id_is_created(self, dirs, mgr, db):
        meta = await mgr.create_skill("Fresh Skill", "A new skill.", content="body")

        assert meta.id == "fresh-skill"
        assert "body" in (dirs.ws_skills / "fresh-skill" / "SKILL.md").read_text(
            encoding="utf-8",
        )
        assert (await db.get_skill_row("fresh-skill"))["enabled"]


class TestMigration:
    @pytest.mark.asyncio
    async def test_v074_copies_the_off_rows(self, db):
        from nerve.db.migrations.v074_skill_preferences import up

        await db.db.execute("DROP TABLE skill_preferences")
        await db.db.executemany(
            "INSERT INTO skills (id, name, description, enabled, updated_at) "
            "VALUES (?, ?, '', ?, ?)",
            [
                ("alpha", "alpha", 0, "2026-01-02T03:04:05+00:00"),
                ("beta", "beta", 1, "2026-01-02T03:04:05+00:00"),
            ],
        )
        await db.db.commit()

        await up(db.db)
        await up(db.db)

        assert await db.get_skill_preferences() == {"alpha": False}
        async with db.db.execute(
            "SELECT updated_at FROM skill_preferences WHERE skill_id = 'alpha'"
        ) as cursor:
            assert (await cursor.fetchone())[0] == "2026-01-02T03:04:05+00:00"


@asynccontextmanager
async def _no_lifespan(_app):
    yield


class TestRoutes:
    @pytest.fixture
    def client(self, dirs, mgr, db, monkeypatch, bypass_auth):
        from nerve.gateway import server
        from nerve.gateway.routes import _deps as deps_module

        config = NerveConfig(lockdown=False)
        config.workspace = dirs.workspace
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
    async def test_off_holds_across_a_sync_and_the_page_still_shows_it(
        self, dirs, mgr, client,
    ):
        _skill(dirs.platform_skills, "beta")
        await mgr.discover()

        async with client as http:
            toggled = await http.patch("/api/skills/beta/toggle", json={"enabled": False})
            synced = await http.post("/api/skills/sync")
            listed = (await http.get("/api/skills")).json()["skills"]
            detail = await http.get("/api/skills/beta")

        assert toggled.status_code == 200
        assert synced.status_code == 200
        assert {s["id"]: bool(s["enabled"]) for s in listed} == {"beta": False}
        assert detail.status_code == 200
        assert not detail.json()["enabled"]
        assert "Do the thing." in detail.json()["content"]

    @pytest.mark.asyncio
    async def test_create_answers_409_for_an_existing_id(self, dirs, mgr, client):
        skill_dir = _skill(dirs.ws_skills, "alpha", body="the original")
        before = (skill_dir / "SKILL.md").read_text(encoding="utf-8")
        await mgr.discover()

        async with client as http:
            resp = await http.post(
                "/api/skills", json={"name": "alpha", "description": "A replacement."},
            )

        assert resp.status_code == 409
        assert resp.json()["detail"] == (
            "A skill with the id 'alpha' exists. Choose another name."
        )
        assert (skill_dir / "SKILL.md").read_text(encoding="utf-8") == before

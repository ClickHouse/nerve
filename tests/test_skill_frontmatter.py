"""The frontmatter of a SKILL.md of the workspace.

The block that Nerve reads (also after a byte-order mark), the problems
that refuse ``update_skill`` before it writes, and what the tool
``skill_update`` and ``PUT /api/skills/{id}`` answer for them.
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest

import nerve.config as cfg
from nerve.agent.tools.handlers.skills import skill_update_handler
from nerve.agent.tools.registry import ToolContext
from nerve.config import NerveConfig
from nerve.skills.manager import (
    SkillContentError,
    SkillManager,
    _parse_skill_md,
    frontmatter_problem,
)

VALID = "---\nname: Shift checklist\ndescription: Check the shift.\nversion: 2.0.0\n---\n\nNew body.\n"

# Each SKILL.md text with a problem, and the words that its sentence has.
BROKEN = [
    ("---\n- name: Shift checklist\n- description: Check the shift.\n---\n\nBody.\n",
     "is not a YAML mapping: YAML reads it as a list."),
    ("---\nname: Shift checklist\ndescription: Check: the shift.\n---\n\nBody.\n",
     "is not valid YAML: look at line 3 of the file."),
    ("\n\n---\nname: [Shift checklist\n---\n", "is not valid YAML: look at line 4 of the file."),
    ("---\nname: Shift checklist\n\nBody.\n", "opens with --- and has no closing --- line."),
    ("---\nname: [Shift, checklist]\n---\n", "has a name that is not text: YAML reads it as a list."),
    ("---\nname: 2024\n---\n", "has a name that is not text: YAML reads it as a number."),
    ("---\nname: yes\n---\n", "has a name that is not text: YAML reads it as true or false."),
    ("---\nname:\n---\n", "has a name that is not text: YAML reads it as null (no value)."),
    ("---\nname: 2024-01-31\n---\n", "has a name that is not text: YAML reads it as a date."),
    ("---\nname: '  '\n---\n", "has an empty name."),
    ("---\nname: Shift checklist\ndescription: {a: b}\n---\n",
     "has a description that is not text: YAML reads it as a mapping."),
    ("---\nname: Shift checklist\ndescription:\n---\n",
     "has a description that is not text: YAML reads it as null (no value)."),
    ("---\nname: " + "[" * 5000 + "\n---\n", "is not valid YAML"),
]
BROKEN_IDS = [
    "a list", "invalid YAML", "invalid YAML after blank lines", "no closing line", "a list name",
    "a number name", "a true or false name", "a null name", "a date name", "an empty name",
    "a mapping description", "a null description", "too deep",
]


@pytest.fixture
def unlocked(monkeypatch):
    monkeypatch.setattr(cfg, "_config", NerveConfig(lockdown=False))


@pytest.fixture
def workspace(tmp_path, unlocked) -> Path:
    workspace = tmp_path / "ws"
    (workspace / "skills").mkdir(parents=True)
    return workspace


@pytest.fixture
def mgr(workspace, db) -> SkillManager:
    return SkillManager(workspace, db)


async def _skill(mgr: SkillManager) -> Path:
    """The workspace skill ``shift-checklist``; the path of its SKILL.md."""
    meta = await mgr.create_skill("shift-checklist", "Check the shift.", "Old body.")
    return mgr.skills_dir / meta.id / "SKILL.md"


class TestTheBlock:
    @pytest.mark.parametrize(("raw", "says"), BROKEN, ids=BROKEN_IDS)
    def test_each_problem_has_a_sentence(self, raw, says):
        problem = frontmatter_problem(raw)
        assert problem is not None and problem.startswith("The frontmatter ") and says in problem
        assert "Error" not in problem and "line 1, column" not in problem

    @pytest.mark.parametrize("raw", [
        VALID,
        "# Shift checklist\n\nNo frontmatter.\n",
        "---\n---\n\nBody.\n",
        "---\n# only a comment\n---\n",
        "---\nname: Shift checklist\ndescription: ''\n---\n",
        "---\nname: '2024'\ndescription: 'yes'\n---\n",
        "---\nname: Quiet\n--- # end metadata\n\nBody.\n",
    ], ids=["valid", "no block", "an empty block", "a comment", "an empty description", "quoted values",
            "a comment after the closing line"])
    def test_a_frontmatter_without_a_problem(self, raw):
        assert frontmatter_problem(raw) is None

    def test_the_subject_starts_the_sentence(self):
        problem = frontmatter_problem("---\nname: [x]\n---\n", subject="The frontmatter of SKILL.md")
        assert problem.startswith("The frontmatter of SKILL.md has a name that is not text")

    def test_a_byte_order_mark_is_skipped(self):
        fm, body = _parse_skill_md("\ufeff" + VALID)
        assert (fm["name"], fm["description"], body) == ("Shift checklist", "Check the shift.", "New body.")
        assert frontmatter_problem("\ufeff---\nname: [x]\n---\n") is not None
        assert _parse_skill_md("\ufeff# Title\n") == ({}, "# Title\n")

    @pytest.mark.parametrize("raw", [
        "---\n- name\n- description\n---\nBody.\n",
        "---\nJust a sentence.\n---\nBody.\n",
        "---\n42\n---\nBody.\n",
        "---\nname: [x\n---\nBody.\n",
    ], ids=["a list", "a text", "a number", "invalid YAML"])
    def test_a_frontmatter_that_is_not_a_mapping_reads_as_empty(self, raw):
        assert _parse_skill_md(raw) == ({}, "Body.")


class TestTheUpdate:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(("raw", "says"), BROKEN, ids=BROKEN_IDS)
    async def test_a_problem_refuses_the_update_before_it_writes(self, mgr, db, raw, says):
        skill_md = await _skill(mgr)
        before = skill_md.read_bytes()
        with pytest.raises(SkillContentError) as raised:
            await mgr.update_skill("shift-checklist", raw)
        assert says in str(raised.value)
        assert skill_md.read_bytes() == before
        row = await db.get_skill_row("shift-checklist")
        assert (row["name"], row["description"]) == ("shift-checklist", "Check the shift.")
        assert (await mgr.get_skill("shift-checklist")).content == "Old body."

    @pytest.mark.asyncio
    async def test_a_valid_update_is_written(self, mgr, db):
        skill_md = await _skill(mgr)
        meta = await mgr.update_skill("shift-checklist", VALID)
        assert (meta.name, meta.description, meta.version) == ("Shift checklist", "Check the shift.", "2.0.0")
        assert skill_md.read_text(encoding="utf-8") == VALID
        row = await db.get_skill_row("shift-checklist")
        assert (row["name"], row["description"]) == ("Shift checklist", "Check the shift.")

    @pytest.mark.asyncio
    async def test_a_text_without_frontmatter_takes_the_id_as_its_name(self, mgr):
        skill_md = await _skill(mgr)
        meta = await mgr.update_skill("shift-checklist", "# Shift checklist\n\nNo frontmatter.\n")
        assert (meta.name, meta.description) == ("shift-checklist", "")
        assert skill_md.read_text(encoding="utf-8").startswith("# Shift checklist")

    @pytest.mark.asyncio
    async def test_a_file_with_a_byte_order_mark_has_its_name(self, mgr):
        await _skill(mgr)
        meta = await mgr.update_skill("shift-checklist", "\ufeff" + VALID)
        assert meta.name == "Shift checklist"
        [found] = await mgr.discover()
        assert (found.name, found.description) == ("Shift checklist", "Check the shift.")
        assert (await mgr.get_skill("shift-checklist")).content == "New body."

    @pytest.mark.asyncio
    async def test_the_scan_reads_a_list_frontmatter_as_empty(self, mgr, workspace):
        folder = workspace / "skills" / "listed"
        folder.mkdir()
        (folder / "SKILL.md").write_text("---\n- name: x\n---\n\nThe body.\n", encoding="utf-8")
        [found] = await mgr.discover()
        assert (found.id, found.name, found.description) == ("listed", "listed", "The body.")
        assert (await mgr.get_skill("listed")).name == "listed"


class TestTheAnswers:
    @pytest.mark.asyncio
    async def test_the_tool_says_what_to_fix_without_a_python_error(self, mgr):
        skill_md = await _skill(mgr)
        before = skill_md.read_bytes()
        result = await skill_update_handler(
            ToolContext(session_id="test-session", skill_manager=mgr),
            {"name": "shift-checklist", "content": "---\n- name: x\n---\n"},
        )
        text = result.content[0]["text"]
        assert text == (
            "The skill was not updated. The frontmatter is not a YAML mapping: YAML reads it as a list. "
            "Write it as lines of key: value, for example name: and description:. Fix the frontmatter "
            "and call skill_update again."
        )
        assert result.is_error
        assert "object has no attribute" not in text and "Error" not in text
        assert skill_md.read_bytes() == before

    @pytest.mark.asyncio
    async def test_the_route_answers_400_with_the_sentence(self, mgr, db, workspace, monkeypatch, bypass_auth):
        from nerve.gateway import server
        from nerve.gateway.routes import _deps as deps_module

        @asynccontextmanager
        async def no_lifespan(_app):
            yield

        config = NerveConfig(lockdown=False)
        config.workspace = workspace
        monkeypatch.setattr(cfg, "_config", config)
        monkeypatch.setattr(
            deps_module, "_deps",
            deps_module.RouteDeps(engine=SimpleNamespace(_skill_manager=mgr), db=db),
        )
        monkeypatch.setattr(server, "lifespan", no_lifespan)
        app = bypass_auth(server.create_app())
        skill_md = await _skill(mgr)
        before = skill_md.read_bytes()
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://nerve-test",
        ) as http:
            refused = await http.put("/api/skills/shift-checklist", json={"content": "---\nname: [x]\n---\n"})
            assert skill_md.read_bytes() == before
            taken = await http.put("/api/skills/shift-checklist", json={"content": VALID})
        assert refused.status_code == 400
        assert refused.json() == {"detail": (
            "The frontmatter has a name that is not text: YAML reads it as a list. Write the name as "
            "text, in quotes if necessary."
        )}
        assert taken.status_code == 200
        assert taken.json() == {"id": "shift-checklist", "name": "Shift checklist", "updated": True}

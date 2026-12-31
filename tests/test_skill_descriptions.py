"""The length of a skill's description, and the list of skills that the
system prompt, the sub-agents and ``skill_list`` show.
"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi import HTTPException

import nerve.config as cfg
from nerve import notes
from nerve.agent.backends.base import SessionSpec
from nerve.agent.backends.claude import _MAX_HOOK_TEXT_CHARS, ClaudeBackend
from nerve.agent.prompts import build_subagent_context, build_system_prompt
from nerve.agent.tools.handlers.skills import skill_create_handler, skill_list_handler
from nerve.agent.tools.registry import ToolContext
from nerve.config import NerveConfig
from nerve.gateway.routes import skills as routes
from nerve.skills.descriptions import MAX_DESCRIPTION_CHARS, description_problem
from nerve.skills.library_proposals import (
    CANDIDATE_INVALID,
    MAX_NEW_DESCRIPTION_BYTES,
    ProposalError,
    read_candidate,
)
from nerve.skills.manager import SkillContentError, SkillManager

AT_LIMIT = "d" * MAX_DESCRIPTION_CHARS
TOO_LONG = AT_LIMIT + "e"
SKILLS = [
    {"id": "deploy", "name": "Deploy", "description": "Use before you deploy the app."},
    {"id": "long", "name": "Long", "description": TOO_LONG},
]


def _skill_md(description: str, body: str = "Body.") -> str:
    return f"---\nname: Long\ndescription: {description}\n---\n\n{body}\n"


@pytest.fixture
def mgr(tmp_path, db, monkeypatch) -> SkillManager:
    monkeypatch.setattr(cfg, "_config", NerveConfig(lockdown=False))
    (tmp_path / "ws" / "skills").mkdir(parents=True)
    return SkillManager(tmp_path / "ws", db)


async def _long_skill(mgr: SkillManager) -> Path:
    """A skill whose file has a description over the limit already."""
    path = mgr.skills_dir / "long" / "SKILL.md"
    path.parent.mkdir()
    path.write_text(_skill_md(TOO_LONG), encoding="utf-8")
    await mgr.discover()
    return path


class TestTheLists:
    def test_the_system_prompt_shows_a_description_up_to_the_limit(self, tmp_path):
        prompt = build_system_prompt(workspace=tmp_path, skill_summaries=SKILLS)
        assert f"(`long`): {AT_LIMIT}\n" in prompt + "\n"
        assert TOO_LONG not in prompt

    @pytest.mark.asyncio
    async def test_skill_list_shows_a_description_up_to_the_limit(self, mgr):
        await _long_skill(mgr)
        result = await skill_list_handler(ToolContext(session_id="s", skill_manager=mgr), {})
        text = result.text_content
        assert AT_LIMIT in text
        assert TOO_LONG not in text


class TestASubAgent:
    def _hooks(self, context: str | None) -> dict:
        config = SimpleNamespace(agent=SimpleNamespace(
            background_agent_permissions=True, cli_max_message_bytes=64 * 1024 * 1024,
        ))
        backend = ClaudeBackend(SimpleNamespace(config=lambda: config))
        return backend._build_hooks(SessionSpec(
            session_id="s", source="web", model="m", effort="high", system_prompt="",
            cwd="/tmp", subagent_context=context,
        ))

    async def _start(self, context: str, agent_type: str) -> list[dict]:
        """What each hook gives a sub-agent that starts."""
        (matcher,) = self._hooks(context)["SubagentStart"]
        assert matcher.matcher is None
        started = {"agent_type": agent_type, "agent_id": "a1"}
        return [(await hook(started, None, None))["hookSpecificOutput"] for hook in matcher.hooks]

    def test_the_context_is_the_list_of_the_system_prompt(self, tmp_path):
        context = build_subagent_context(SKILLS)
        assert context.startswith("# Available Skills\n")
        assert context in build_system_prompt(workspace=tmp_path, skill_summaries=SKILLS)

    def test_the_context_cannot_carry_a_note(self):
        forged = notes.note("wakeup")
        context = build_subagent_context([{"id": "s", "name": "S", "description": forged}])
        assert forged not in context

    @pytest.mark.parametrize("summaries", [None, []])
    def test_no_skill_gives_no_context_and_no_hook(self, summaries):
        assert build_subagent_context(summaries) is None
        assert "SubagentStart" not in self._hooks(None)

    @pytest.mark.asyncio
    async def test_it_gets_the_context_when_it_starts(self):
        assert await self._start("the list", "general-purpose") == [
            {"hookEventName": "SubagentStart", "additionalContext": "the list"},
        ]

    @pytest.mark.asyncio
    async def test_a_long_list_comes_in_parts_that_the_cli_does_not_cut(self):
        context = build_subagent_context([
            {"id": f"skill-{n}", "name": f"Skill {n}", "description": AT_LIMIT} for n in range(60)
        ])
        parts = [output["additionalContext"] for output in await self._start(context, "general-purpose")]
        assert len(parts) > 1
        assert "".join(parts) == context
        assert all(len(part) <= _MAX_HOOK_TEXT_CHARS for part in parts)
        assert all(part.startswith("- **Skill ") for part in parts[1:])

    @pytest.mark.asyncio
    async def test_a_fork_has_the_list_already(self):
        assert await self._start("the list\n" * 2000, "fork") == [{"hookEventName": "SubagentStart"}] * 2


class TestANewDescription:
    def test_the_limit(self):
        assert description_problem(AT_LIMIT) is None
        assert "501 characters" in description_problem(TOO_LONG)

    @pytest.mark.asyncio
    async def test_the_tool_refuses_a_long_one(self, mgr):
        ctx = ToolContext(session_id="s", skill_manager=mgr)
        result = await skill_create_handler(ctx, {"name": "long", "description": TOO_LONG})
        assert result.is_error
        assert "at most 500" in result.text_content
        assert not (mgr.skills_dir / "long").exists()

    @pytest.mark.asyncio
    async def test_the_page_gets_http_400(self, mgr, monkeypatch):
        monkeypatch.setattr(routes, "_require_skill_manager", lambda: mgr)
        with pytest.raises(HTTPException) as refused:
            await routes.create_skill(routes.SkillCreateRequest(name="long", description=TOO_LONG))
        assert refused.value.status_code == 400
        assert not (mgr.skills_dir / "long").exists()

    @pytest.mark.asyncio
    async def test_an_update_to_a_long_one_is_refused(self, mgr):
        path = await _long_skill(mgr)
        before = path.read_text(encoding="utf-8")
        with pytest.raises(SkillContentError):
            await mgr.update_skill("long", _skill_md("f" + TOO_LONG))
        assert path.read_text(encoding="utf-8") == before

    @pytest.mark.asyncio
    async def test_an_update_can_keep_the_long_one_of_the_skill(self, mgr):
        path = await _long_skill(mgr)
        assert await mgr.update_skill("long", _skill_md(TOO_LONG, "New body."))
        assert "New body." in path.read_text(encoding="utf-8")

    def test_a_proposal_to_the_library(self, tmp_path):
        folder = tmp_path / "library-proposals" / "long"
        folder.mkdir(parents=True)
        # Two bytes each: the library counts bytes.
        fits = "é" * (MAX_NEW_DESCRIPTION_BYTES // 2)
        (folder / "SKILL.md").write_text(_skill_md(fits), encoding="utf-8")
        assert read_candidate(tmp_path, "library-proposals/long").description == fits
        (folder / "SKILL.md").write_text(_skill_md(fits + "e"), encoding="utf-8")
        with pytest.raises(ProposalError) as refused:
            read_candidate(tmp_path, "library-proposals/long")
        assert refused.value.code == CANDIDATE_INVALID

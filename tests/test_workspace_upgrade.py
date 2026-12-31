"""The parts of TOOLS.md and AGENTS.md that an earlier release wrote get this
release's text at start (nerve.workspace_upgrade). The fixtures are the
worker templates of the last release with the grouped tool list."""

from __future__ import annotations

from pathlib import Path

import pytest

from nerve.config import NerveConfig
from nerve.workspace import initialize_workspace
from nerve.workspace_upgrade import (
    EXTRACTOR_LIBRARY_STEP,
    REVISER_LIBRARY_STEP,
    SHIPPED_LIBRARY_STEPS,
    SHIPPED_NERVE_PLATFORM,
    current_library_step,
    current_nerve_platform,
    has_tool_list,
    nerve_platform_section,
    section_digest,
    tool_list_warning,
    upgrade_workspace_files,
)

FIXTURES = Path(__file__).parent / "fixtures" / "workspace_upgrade"
OLD_TOOLS = (FIXTURES / "worker-TOOLS.md").read_text(encoding="utf-8")
OLD_AGENTS = (FIXTURES / "worker-AGENTS.md").read_text(encoding="utf-8")
LOCAL_NOTE = "- 2026-01-02: the build host is `build.example.com`, key in `~/.ssh/build`.\n"
MEMU_SENTENCE = "Tools are listed in `TOOLS.md`; call them as `mcp__nerve__<name>`."
LOOM_SENTENCE = (
    "Tools are listed in `TOOLS.md`; call Nerve's as `mcp__nerve__<name>` "
    "and Loom's as `mcp__loom__<name>`."
)


def _old_workspace(tmp_path: Path, tools: str = OLD_TOOLS + LOCAL_NOTE) -> Path:
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / "TOOLS.md").write_text(tools, encoding="utf-8")
    (workspace / "AGENTS.md").write_text(OLD_AGENTS, encoding="utf-8")
    return workspace


@pytest.mark.parametrize("mode", ["personal", "worker"])
@pytest.mark.parametrize("backend", ["memu", "loom"])
def test_this_release_section_is_listed_as_shipped(mode, backend):
    """A template change that is not listed would leave every workspace made
    with it as it is after the next change."""
    digest = section_digest(current_nerve_platform(mode, backend))
    assert digest in SHIPPED_NERVE_PLATFORM[mode], (
        f"add {digest!r} to SHIPPED_NERVE_PLATFORM[{mode!r}] in nerve/workspace_upgrade.py "
        "(uv run python scripts/shipped_tools_md_sections.py prints the whole set)"
    )


def test_the_last_release_with_the_tool_list_is_listed_as_shipped():
    assert section_digest(nerve_platform_section(OLD_TOOLS)) in SHIPPED_NERVE_PLATFORM["worker"]


@pytest.mark.parametrize("backend", ["memu", "loom"])
def test_an_unedited_section_gets_this_release_text(tmp_path, backend):
    workspace = _old_workspace(tmp_path)

    assert upgrade_workspace_files(workspace, backend) == ["TOOLS.md", "AGENTS.md"]

    tools = (workspace / "TOOLS.md").read_text(encoding="utf-8")
    assert nerve_platform_section(tools) == current_nerve_platform("worker", backend)
    assert not has_tool_list(tools)
    # What is outside the section stays as it was.
    old_section = nerve_platform_section(OLD_TOOLS)
    head, _, tail = OLD_TOOLS.partition(old_section)
    assert tools.startswith(head)
    assert tools.endswith(tail + LOCAL_NOTE)
    agents = (workspace / "AGENTS.md").read_text(encoding="utf-8")
    assert MEMU_SENTENCE not in agents
    assert agents == OLD_AGENTS.replace(MEMU_SENTENCE, "Call Nerve's tools as `mcp__nerve__<name>`.")
    assert tool_list_warning(workspace) is None


def test_a_second_start_writes_nothing(tmp_path):
    workspace = _old_workspace(tmp_path)
    upgrade_workspace_files(workspace, "memu")
    before = {name: (workspace / name).read_bytes() for name in ("TOOLS.md", "AGENTS.md")}

    assert upgrade_workspace_files(workspace, "memu") == []
    assert {name: (workspace / name).read_bytes() for name in before} == before


@pytest.mark.parametrize("mode", ["personal", "worker"])
@pytest.mark.parametrize("backend", ["memu", "loom"])
def test_a_workspace_of_this_release_is_left_as_it_is(tmp_path, mode, backend):
    workspace = tmp_path / "ws"
    initialize_workspace(workspace, mode, memory_backend=backend)
    before = {p.name: p.read_bytes() for p in workspace.iterdir() if p.is_file()}

    assert upgrade_workspace_files(workspace, backend) == []
    assert {p.name: p.read_bytes() for p in workspace.iterdir() if p.is_file()} == before
    assert tool_list_warning(workspace) is None


def test_an_edited_section_stays_and_so_does_the_agents_sentence(tmp_path):
    edited = OLD_TOOLS.replace("### Features\n", "- `my_tool`: my own note\n\n### Features\n", 1)
    workspace = _old_workspace(tmp_path, edited)

    assert upgrade_workspace_files(workspace, "memu") == []
    assert (workspace / "TOOLS.md").read_text(encoding="utf-8") == edited
    assert (workspace / "AGENTS.md").read_text(encoding="utf-8") == OLD_AGENTS
    warning = tool_list_warning(workspace)
    assert warning is not None and warning.strip().startswith("[WARN] TOOLS.md has a grouped tool list")


@pytest.mark.parametrize(
    ("old", "new"),
    [
        (MEMU_SENTENCE, "Call Nerve's tools as `mcp__nerve__<name>`."),
        (LOOM_SENTENCE, "Call Nerve's tools as `mcp__nerve__<name>` and Loom's as `mcp__loom__<name>`."),
    ],
)
def test_the_agents_sentence_changes_once_tools_md_has_no_list(tmp_path, old, new):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / "TOOLS.md").write_text("# TOOLS.md\n\n## Local notes\n", encoding="utf-8")
    (workspace / "AGENTS.md").write_text(f"How you operate. {old} More.\n", encoding="utf-8")

    assert upgrade_workspace_files(workspace, "memu") == ["AGENTS.md"]
    assert (workspace / "AGENTS.md").read_text(encoding="utf-8") == f"How you operate. {new} More.\n"
    assert (workspace / "TOOLS.md").read_text(encoding="utf-8") == "# TOOLS.md\n\n## Local notes\n"


@pytest.mark.parametrize("where", ["lockdown", "git"])
def test_nothing_is_written_under_lockdown_or_in_a_git_workspace(tmp_path, where):
    workspace = _old_workspace(tmp_path)
    if where == "git":
        (workspace / ".git").mkdir()

    assert upgrade_workspace_files(workspace, "memu", lockdown=where == "lockdown") == []
    assert (workspace / "TOOLS.md").read_text(encoding="utf-8") == OLD_TOOLS + LOCAL_NOTE
    assert (workspace / "AGENTS.md").read_text(encoding="utf-8") == OLD_AGENTS
    assert tool_list_warning(workspace) is not None


def test_a_workspace_without_the_files_is_left_alone(tmp_path):
    assert upgrade_workspace_files(tmp_path, "memu") == []
    assert list(tmp_path.iterdir()) == []


def test_the_doctor_report_carries_the_warning(tmp_path):
    from nerve.cli import doctor_report

    workspace = _old_workspace(tmp_path)
    config = NerveConfig.from_dict({"workspace": str(workspace)})
    assert "TOOLS.md has a grouped tool list (### Tools)" in doctor_report(config)


# --- The library steps of skill-extractor and skill-reviser ------------------

STEPS = [EXTRACTOR_LIBRARY_STEP, REVISER_LIBRARY_STEP]


def _set_up_workspace(tmp_path: Path) -> Path:
    (tmp_path / "config" / "cron").mkdir(parents=True)
    return tmp_path


def _texts(workspace: Path) -> list[str]:
    return [(workspace / step).read_text(encoding="utf-8") for step in STEPS]


@pytest.mark.parametrize("step", STEPS)
def test_this_release_library_step_is_listed_as_shipped(step):
    digest = section_digest(current_library_step(step))
    assert digest in SHIPPED_LIBRARY_STEPS[step], (
        f"add {digest!r} to SHIPPED_LIBRARY_STEPS[{step!r}] in nerve/workspace_upgrade.py"
    )


def test_an_agent_with_a_library_gets_the_library_steps_once(tmp_path):
    workspace = _set_up_workspace(tmp_path)

    assert upgrade_workspace_files(workspace, "memu", library=True) == STEPS
    assert _texts(workspace) == [current_library_step(step) for step in STEPS]
    assert upgrade_workspace_files(workspace, "memu", library=True) == []


@pytest.mark.parametrize("step", STEPS)
def test_an_earlier_library_step_is_replaced(tmp_path, monkeypatch, step):
    workspace = _set_up_workspace(tmp_path)
    upgrade_workspace_files(workspace, "memu", library=True)
    (workspace / step).write_text("An earlier release.\n", encoding="utf-8")
    monkeypatch.setitem(
        SHIPPED_LIBRARY_STEPS, step,
        SHIPPED_LIBRARY_STEPS[step] | {section_digest("An earlier release.\n")},
    )

    assert upgrade_workspace_files(workspace, "memu", library=True) == [step]
    assert _texts(workspace) == [current_library_step(s) for s in STEPS]


@pytest.mark.parametrize("step", STEPS)
@pytest.mark.parametrize("text", ["Only look for duplicates.\n", ""])
def test_an_edited_or_empty_library_step_stays(tmp_path, text, step):
    workspace = _set_up_workspace(tmp_path)
    upgrade_workspace_files(workspace, "memu", library=True)
    (workspace / step).write_text(text, encoding="utf-8")

    assert upgrade_workspace_files(workspace, "memu", library=True) == []
    assert (workspace / step).read_text(encoding="utf-8") == text


@pytest.mark.parametrize("where", ["no library", "lockdown", "git", "not set up"])
def test_the_library_steps_are_not_written(tmp_path, where):
    workspace = tmp_path if where == "not set up" else _set_up_workspace(tmp_path)
    if where == "git":
        (workspace / ".git").mkdir()

    assert upgrade_workspace_files(
        workspace, "memu", lockdown=where == "lockdown", library=where != "no library",
    ) == []
    assert not any((workspace / step).exists() for step in STEPS)

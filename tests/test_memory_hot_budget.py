"""The size MEMORY.md should keep to (memory.hot_budget_bytes): the line the
system prompt gets when the file is larger, and the doctor warning. The file
itself always loads whole."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest

from nerve.agent.prompts import build_system_prompt, memory_budget_note
from nerve.cli import _memory_budget_warning
from nerve.config import NerveConfig


def _memory(tmp_path: Path, size: int) -> str:
    text = "# MEMORY.md\n" + "x" * (size - len("# MEMORY.md\n"))
    (tmp_path / "MEMORY.md").write_text(text, encoding="utf-8")
    return text


def test_the_default_budget_is_16_kb():
    assert NerveConfig.from_dict({}).memory.hot_budget_bytes == 16384
    assert NerveConfig.from_dict({"memory": {"hot_budget_bytes": 0}}).memory.hot_budget_bytes == 0


def test_a_value_that_is_no_number_falls_back_to_the_default():
    for value in ("", None, "big"):
        config = NerveConfig.from_dict({"memory": {"hot_budget_bytes": value}})
        assert config.memory.hot_budget_bytes == 16384, value
    assert NerveConfig.from_dict({"memory": {"hot_budget_bytes": "8192"}}).memory.hot_budget_bytes == 8192


def test_the_job_sends_no_notice_about_a_file_it_cannot_trim():
    """What stays over the budget is directives and lessons, which the job
    may not shorten: a notice would come every day the agent works."""
    from nerve import setup_writer
    from nerve.memory import loom_prompts

    memu = setup_writer.CORE_CRONS[0]["prompt"]
    phase = memu[memu.index("## Phase 4: MEMORY.md"):]
    loom = loom_prompts.MAINTENANCE_PROMPT[loom_prompts.MAINTENANCE_PROMPT.index("6. "):]
    for text in (phase, loom):
        assert "leave it and notify no one" in text
        assert "notify once" not in text


def test_no_line_within_the_budget_or_without_one():
    assert memory_budget_note(16384, 16384) is None
    assert memory_budget_note(10, 0) is None
    assert memory_budget_note(10**6, 0) is None


def test_the_line_names_both_sizes():
    note = memory_budget_note(157_696, 16384)
    assert note is not None
    assert note.startswith("MEMORY.md is 154 KB, over its budget of 16 KB.")
    assert "memory-maintenance" in note


def test_a_file_over_the_budget_loads_whole_with_the_line_after_it(tmp_path):
    text = _memory(tmp_path, 20_000)
    prompt = build_system_prompt(tmp_path, memory_budget_bytes=16384)
    assert text in prompt
    note = memory_budget_note(20_000, 16384)
    assert f"{text}\n\n---\n\n{note}" in prompt
    # Without a budget, the same prompt has no line.
    assert build_system_prompt(tmp_path) == prompt.replace(f"\n\n---\n\n{note}", "")


def test_the_size_counts_bytes(tmp_path):
    # 6,000 characters of two bytes each: over a budget of 10,000 bytes.
    (tmp_path / "MEMORY.md").write_text("é" * 6000, encoding="utf-8")
    assert "over its budget" in build_system_prompt(tmp_path, memory_budget_bytes=10_000)


def test_the_line_is_the_same_for_every_session(tmp_path):
    _memory(tmp_path, 20_000)
    one = build_system_prompt(tmp_path, session_id="a", memory_budget_bytes=16384)
    two = build_system_prompt(tmp_path, session_id="b", memory_budget_bytes=16384)
    assert one == two


def _doctor_config(tmp_path: Path, budget: int) -> SimpleNamespace:
    return SimpleNamespace(workspace=tmp_path, memory=SimpleNamespace(hot_budget_bytes=budget))


def test_doctor_warns_over_the_budget(tmp_path):
    _memory(tmp_path, 20_000)
    warning = _memory_budget_warning(_doctor_config(tmp_path, 16384))
    assert warning is not None and warning.strip().startswith("[WARN] MEMORY.md is 20 KB")
    assert "memory.hot_budget_bytes" in warning


def test_doctor_is_quiet_within_the_budget_without_one_or_without_a_file(tmp_path):
    assert _memory_budget_warning(_doctor_config(tmp_path, 16384)) is None
    _memory(tmp_path, 1000)
    assert _memory_budget_warning(_doctor_config(tmp_path, 16384)) is None
    _memory(tmp_path, 20_000)
    assert _memory_budget_warning(_doctor_config(tmp_path, 0)) is None


def test_the_doctor_report_carries_the_warning(tmp_path):
    from nerve.cli import doctor_report

    workspace = tmp_path / "ws"
    workspace.mkdir()
    _memory(workspace, 20_000)
    config = NerveConfig.from_dict({"workspace": str(workspace)})
    assert "MEMORY.md is 20 KB, over its budget of 16 KB" in doctor_report(config)


@pytest.mark.asyncio
@pytest.mark.parametrize("budget", [16384, 0])
async def test_the_engine_builds_the_prompt_with_the_configured_budget(tmp_path, db, budget):
    from nerve.agent.engine import AgentEngine
    from tests.test_widget_state import _Backend

    workspace = tmp_path / "ws"
    workspace.mkdir()
    _memory(workspace, 20_000)
    config = NerveConfig.from_dict({
        "workspace": str(workspace), "gateway": {"port": 8900},
        "agent": {"backend": "claude"}, "memory": {"hot_budget_bytes": budget},
    })
    engine = AgentEngine(config, db)
    backend = _Backend(config)
    engine._backends["claude"] = backend

    await engine.run("s-web", "hello", source="web", channel="web", actor=None)
    prompt = backend.specs[-1].system_prompt
    assert ("MEMORY.md is 20 KB, over its budget of 16 KB." in prompt) is bool(budget)

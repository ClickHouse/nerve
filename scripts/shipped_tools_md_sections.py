"""Print SHIPPED_NERVE_PLATFORM for nerve/workspace_upgrade.py.

For each commit that changed a TOOLS.md template or nerve/memory/loom_prompts.py,
and for the working tree, this takes the "## Nerve platform" section of each
mode's TOOLS.md template as `nerve init` wrote it: the template as it is (memU)
and its Loom wording, made with the loom_prompts.py of the same commit. It
prints the SHA-256 of each distinct section, by mode, as a Python literal to
paste into nerve/workspace_upgrade.py.

Run from the repository root:

    uv run python scripts/shipped_tools_md_sections.py [REV]

REV is the commit whose history is read (default HEAD).
"""

from __future__ import annotations

import importlib.util
import logging
import subprocess
import sys
import tempfile
from pathlib import Path

from nerve.workspace_upgrade import nerve_platform_section, section_digest

MODES = ("personal", "worker")
LOOM_PROMPTS = "nerve/memory/loom_prompts.py"


def _git(*args: str) -> str:
    return subprocess.run(
        ["git", *args], check=True, capture_output=True, text=True,
    ).stdout


def _show(rev: str, path: str) -> str | None:
    result = subprocess.run(
        ["git", "show", f"{rev}:{path}"], capture_output=True, text=True,
    )
    return result.stdout if result.returncode == 0 else None


def _load_loom_prompts(source: str, name: str):
    """loom_prompts.py imports only the standard library, so one version of
    it loads from a file of its own."""
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / f"{name}.py"
        path.write_text(source, encoding="utf-8")
        spec = importlib.util.spec_from_file_location(name, path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    return module


def _sections(templates: dict[str, str | None], loom_source: str | None, name: str):
    loom = None
    if loom_source is not None:
        loom = _load_loom_prompts(loom_source, name)
        if not hasattr(loom, "template_text"):
            loom = None
    for mode, text in templates.items():
        if text is None:
            continue
        renderings = [text]
        if loom is not None:
            renderings.append(loom.template_text(f"{mode}/TOOLS.md", text))
        for rendering in renderings:
            section = nerve_platform_section(rendering)
            if section is not None:
                yield mode, section_digest(section)


def main(rev: str) -> None:
    # An edit that does not apply logs a warning; that version wrote the text
    # without it, which is what counts here.
    logging.disable(logging.WARNING)
    paths = [f"nerve/templates/{mode}/TOOLS.md" for mode in MODES] + [LOOM_PROMPTS]
    digests: dict[str, set[str]] = {mode: set() for mode in MODES}
    commits = _git("rev-list", rev, "--", *paths).split()
    for i, commit in enumerate(commits):
        templates = {mode: _show(commit, f"nerve/templates/{mode}/TOOLS.md") for mode in MODES}
        for mode, digest in _sections(templates, _show(commit, LOOM_PROMPTS), f"_lp_{i}"):
            digests[mode].add(digest)
    tree = {mode: Path(f"nerve/templates/{mode}/TOOLS.md").read_text(encoding="utf-8") for mode in MODES}
    for mode, digest in _sections(tree, Path(LOOM_PROMPTS).read_text(encoding="utf-8"), "_lp_tree"):
        digests[mode].add(digest)

    print("SHIPPED_NERVE_PLATFORM: dict[str, frozenset[str]] = {")
    for mode in MODES:
        print(f'    "{mode}": frozenset({{')
        for digest in sorted(digests[mode]):
            print(f'        "{digest}",')
        print("    }),")
    print("}")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "HEAD")

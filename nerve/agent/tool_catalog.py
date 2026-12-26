"""The tools that ``tools_only`` can name, each with a line on what it is for.

``tools_only`` (of a cron job, or the ``tool_access`` of a chat) names built-in
tools by the names of Claude Code, and the tools of Nerve by their names in the
registry (:mod:`nerve.agent.mcp_selection`). The strict mode of the Cron page and
of a chat's tools dialog offers these to pick from.

The built-in tools are a fixed list: the ones that make sense in a limited
session of Nerve. The CLI has more (plan mode, worktrees, ...), and a name that
is no tool of the runtime has no effect. Each line says on which backends the
tool exists, since every backend reads ``tools_only`` with these names.
"""

from __future__ import annotations

import re
from collections.abc import Iterable
from typing import Any

#: The built-in tools to choose from, as (name, what it is for).
BUILTIN_TOOLS: tuple[tuple[str, str], ...] = (
    ("Bash", (
        "Runs shell commands: scripts, git and gh, network tools. It reaches nearly "
        "everything on the machine. On Codex it is also how files are read and edited."
    )),
    ("Read", (
        "Reads files, images and PDFs. Claude and Antigravity; Codex reads files "
        "through Bash."
    )),
    ("Write", (
        "Creates or overwrites a file. Claude and Antigravity; Codex writes files "
        "through Bash."
    )),
    ("Edit", (
        "Changes a part of a file. Claude and Antigravity; Codex edits files "
        "through Bash."
    )),
    ("NotebookEdit", "Edits the cells of a Jupyter notebook. Claude only."),
    ("WebFetch", "Fetches a web page and reads it. Claude and Antigravity."),
    ("WebSearch", "Searches the web. Every backend."),
    ("Agent", "Starts sub-agents, which keep to the same limits. Claude only."),
    ("ToolSearch", (
        "Loads a tool that the model is offered by name only (a deferred tool) "
        "before its first call. Claude only."
    )),
)

BUILT_IN = "built-in"
NERVE = "nerve"

#: Where a sentence ends: a stop, then a space or the end, but not after "e.g"
#: or "i.e".
_SENTENCE_END = re.compile(r"(?<!\be\.g)(?<!\bi\.e)[.!?](?=\s|$)")

#: The longest line that the picker shows for a tool of Nerve.
MAX_LINE = 200


def first_sentence(text: str, limit: int = MAX_LINE) -> str:
    """The first sentence of a tool's description, on one line, at most
    *limit* characters long."""
    paragraph = " ".join(text.strip().split("\n\n", 1)[0].split())
    end = _SENTENCE_END.search(paragraph)
    line = paragraph[: end.end()] if end else paragraph
    if len(line) > limit:
        line = line[: limit - 1].rstrip() + "…"
    return line


def limitable_tools(nerve_tools: Iterable[Any], excluded: Iterable[str] = ()) -> list[dict]:
    """The tools that ``tools_only`` can name: the built-in ones in the order of
    :data:`BUILTIN_TOOLS`, then the tools of Nerve by name. *nerve_tools* are
    the registry's specs (``name``, ``description``); *excluded* are the ones
    that the configuration leaves nothing to serve, which no session gets."""
    left_out = set(excluded)
    built_in = [
        {"name": name, "source": BUILT_IN, "description": line}
        for name, line in BUILTIN_TOOLS
    ]
    nerve = sorted(
        (
            {"name": spec.name, "source": NERVE, "description": first_sentence(spec.description)}
            for spec in nerve_tools if spec.name not in left_out
        ),
        key=lambda tool: tool["name"],
    )
    return built_in + nerve

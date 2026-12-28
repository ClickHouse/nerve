"""Antigravity tool calls in Nerve's tool vocabulary.

The web UI keys its tool chips and the file-diff panel on the Claude tool
names (``Bash``, ``Read``, ``Write``, ``Edit``, ``WebSearch``, ``WebFetch``,
``mcp__<server>__<tool>``) and on ``input.file_path``. The Antigravity harness
reports its built-in tools by its own names, in two spellings: the SDK names
(``create_file``, ``edit_file``) and the names the model calls
(``write_to_file``, ``replace_file_content``). The arguments come with the
model's field names (``TargetFile``, ``CommandLine``) or, on some paths, with
the harness's proto names (``file_path``, ``command_line``). Both are mapped.
An input also keeps the native arguments that it does not map, so nothing
is lost.
"""

from __future__ import annotations

import json
from typing import Any

# The built-in tools that a Nerve session enables (BuiltinTools values).
ENABLED_BUILTINS: tuple[str, ...] = (
    "run_command",
    "view_file",
    "create_file",
    "edit_file",
    "read_url_content",
)
# Enabled only for a Google endpoint: the inference gateway refuses the
# googleSearch tool that the harness's search_web sends.
SEARCH_BUILTIN = "search_web"

_NAME_MAP: dict[str, str] = {
    "run_command": "Bash",
    "view_file": "Read",
    "create_file": "Write",
    "write_to_file": "Write",
    "edit_file": "Edit",
    "replace_file_content": "Edit",
    "multi_replace_file_content": "Edit",
    "search_web": "WebSearch",
    "read_url_content": "WebFetch",
}


def nerve_name(name: str) -> str:
    """The Nerve name of a built-in tool; its own name when it has none."""
    return _NAME_MAP.get(name, name)


def _first(args: dict[str, Any], used: set[str], *keys: str) -> Any:
    """The first set value of *keys*; all of *keys* count as used."""
    used.update(keys)
    for key in keys:
        value = args.get(key)
        if value not in (None, ""):
            return value
    return None


def _path(value: Any) -> str | None:
    """A file path; a ``file://`` URI loses its scheme."""
    if not isinstance(value, str) or not value:
        return None
    if value.startswith("file://"):
        return value[len("file://"):] or None
    return value


def _int(value: Any) -> int | None:
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def nerve_tool(
    name: str, server: str | None, args: dict[str, Any] | None,
) -> tuple[str, dict[str, Any]]:
    """The Nerve name and input of one Antigravity tool call."""
    args = dict(args or {})
    name = str(getattr(name, "value", name) or "")
    if server:
        return f"mcp__{server}__{name}", args
    nerve_name = _NAME_MAP.get(name)
    if nerve_name is None:
        return name or "tool", args
    used: set[str] = set()
    summary = _first(args, used, "toolSummary", "toolAction")
    shaped: dict[str, Any] = {}
    if nerve_name == "Bash":
        shaped["command"] = _first(args, used, "CommandLine", "command_line", "command") or ""
        cwd = _first(args, used, "Cwd", "working_dir", "cwd")
        if cwd:
            shaped["cwd"] = cwd
        if summary:
            shaped["description"] = summary
    elif nerve_name == "Read":
        shaped["file_path"] = _path(_first(args, used, "AbsolutePath", "file_path", "path")) or ""
        start = _int(_first(args, used, "StartLine", "start_line"))
        end = _int(_first(args, used, "EndLine", "end_line"))
        if start is not None:
            shaped["offset"] = start
            if end is not None and end >= start:
                shaped["limit"] = end - start + 1
    elif nerve_name == "Write":
        shaped["file_path"] = _path(_first(args, used, "TargetFile", "file_path", "path")) or ""
        content = _first(args, used, "CodeContent", "contents", "content")
        shaped["content"] = content if isinstance(content, str) else ""
    elif nerve_name == "Edit":
        shaped["file_path"] = _path(_first(args, used, "TargetFile", "file_path", "path")) or ""
        old = _first(args, used, "TargetContent", "old_string")
        new = _first(args, used, "ReplacementContent", "new_string")
        # multi_replace_file_content: several (TargetContent,
        # ReplacementContent) chunks; the first one is shown, all stay in
        # native_ReplacementChunks.
        chunks = args.get("ReplacementChunks")
        if old is None and isinstance(chunks, list) and chunks and isinstance(chunks[0], dict):
            old = chunks[0].get("TargetContent")
            new = chunks[0].get("ReplacementContent")
        if isinstance(old, str):
            shaped["old_string"] = old
        if isinstance(new, str):
            shaped["new_string"] = new
    elif nerve_name == "WebSearch":
        shaped["query"] = _first(args, used, "query", "Query") or ""
    elif nerve_name == "WebFetch":
        shaped["url"] = _first(args, used, "Url", "url") or ""
    # The native arguments that no field above took stay, under names that
    # cannot collide.
    for key, value in args.items():
        if key not in used:
            shaped.setdefault(f"native_{key}", value)
    return nerve_name, shaped


# The argument names of a file that a built-in tool writes.
_WRITE_PATH_KEYS = ("TargetFile", "target_file", "output_path")


def written_path(name: str, server: str | None, args: dict[str, Any] | None) -> str | None:
    """The file that a built-in tool call writes, for a tool that
    :func:`nerve_tool` does not map to ``Write`` or ``Edit``: a tool of a
    newer harness, which the lockdown check must still see. ``None`` for an
    MCP tool and for a tool without such an argument."""
    if server or not args:
        return None
    if _NAME_MAP.get(str(getattr(name, "value", name) or "")) in ("Write", "Edit"):
        return None
    for key in _WRITE_PATH_KEYS:
        path = _path(args.get(key))
        if path:
            return path
    return None


def result_text(value: Any) -> str:
    """The content of a ToolResult event from a tool's result value."""
    if value is None:
        return ""
    if isinstance(value, str):
        return value
    dump = getattr(value, "model_dump", None)
    if callable(dump):
        try:
            value = dump(mode="json")
        except Exception:  # noqa: BLE001 - fall back to str()
            return str(value)
        if isinstance(value, dict) and set(value) == {"output"}:
            return str(value["output"])
    try:
        return json.dumps(value, ensure_ascii=False, default=str)
    except (TypeError, ValueError):
        return str(value)

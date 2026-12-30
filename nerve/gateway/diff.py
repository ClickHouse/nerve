"""Compute unified diffs for session file changes.

Primary approach: compare a stored snapshot (original content before agent
touched the file) against the current file on disk using Python's difflib.
Works without git — no external dependencies.

Optional optimization: use ``git diff`` when the file lives in a git repo.

The line rules of every diff:

- A text is split on universal newlines only: ``\n``, ``\r\n`` and
  ``\r`` (:func:`split_lines`). U+2028, U+0085 and the other separators of
  ``str.splitlines`` stay in their line. A line end is not part of the
  content of a line, and a text that ends with a line end has no empty line
  after it.
- Only the two file header lines before the first hunk are skipped. A line
  of a hunk that starts with ``---`` or ``+++`` (a removed ``--`` line, an
  added ``++`` line) is content.
- The counts are those of the whole change. Only the shown hunks and the
  patch stop at :data:`MAX_DIFF_LINES`.
"""

from __future__ import annotations

import difflib
import io
import logging
import re
import subprocess
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

# Truncate diffs beyond this many output lines to keep payloads bounded.
MAX_DIFF_LINES = 2000

# A hunk header: the start and the count of each side, and the section text.
_HUNK_HEADER_RE = re.compile(r"^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@(.*)")

# Files with these suffixes get a rendered-markdown preview toggle in the UI;
# their diff response carries the preview source alongside the patch.
MARKDOWN_SUFFIXES = (".md", ".markdown")


def is_markdown_file(file_path: str) -> bool:
    """True when the path looks like a markdown document."""
    return file_path.lower().endswith(MARKDOWN_SUFFIXES)


# ------------------------------------------------------------------ #
#  Public API                                                          #
# ------------------------------------------------------------------ #

def compute_file_diff(
    original_content: str | None,
    current_content: str | None,
    file_path: str,
    context_lines: int = 3,
    workspace: str | None = None,
) -> dict[str, Any]:
    """Compute a structured unified diff between original and current content.

    Args:
        original_content: File content before the session touched it.
                          ``None`` means the file didn't exist (new file).
        current_content: Current file content on disk.
                         ``None`` means the file no longer exists (deleted).
        file_path: Absolute path — used only for display / path shortening.
        context_lines: Number of surrounding context lines per hunk.
        workspace: If provided, paths are shortened relative to this prefix.

    Returns:
        Structured diff dict ready for JSON serialization.
    """
    short = _shorten_path(file_path, workspace)

    # New file
    if original_content is None and current_content is not None:
        diff = _make_new_file_diff(current_content, file_path, short)

    # Deleted file
    elif current_content is None and original_content is not None:
        diff = _make_deleted_file_diff(original_content, file_path, short)

    # Both missing — shouldn't happen, treat as unchanged
    elif original_content is None and current_content is None:
        diff = _empty_diff(file_path, short, "unchanged")

    # Both exist — real diff
    elif original_content == current_content:
        diff = _empty_diff(file_path, short, "unchanged")

    else:
        assert original_content is not None and current_content is not None
        diff = _compute_difflib(original_content, current_content, file_path, short, context_lines)

    _attach_markdown_preview(diff, file_path, original_content, current_content)
    return diff


def compute_binary_file_diff(
    original_content: bytes | None,
    current_content: bytes | None,
    file_path: str,
    workspace: str | None = None,
) -> dict[str, Any]:
    """The diff of a binary file: the status of
    :func:`compute_file_diff` and ``binary`` true, with no lines, no counts
    and no patch. ``None`` is a file that does not exist on that side."""
    short = _shorten_path(file_path, workspace)
    if original_content is None and current_content is not None:
        status = "created"
    elif current_content is None and original_content is not None:
        status = "deleted"
    elif original_content == current_content:
        status = "unchanged"
    else:
        status = "modified"
    return {**_empty_diff(file_path, short, status), "binary": True}


def compute_quick_stats(
    original_content: str | None,
    current_content: str | None,
) -> dict[str, int]:
    """Fast +/- counts without full hunk parsing. They are the counts of
    :func:`compute_file_diff`."""
    if original_content is None and current_content is not None:
        return {"additions": _line_count(current_content), "deletions": 0}
    if current_content is None and original_content is not None:
        return {"additions": 0, "deletions": _line_count(original_content)}
    if original_content is None and current_content is None:
        return {"additions": 0, "deletions": 0}
    assert original_content is not None and current_content is not None
    if original_content == current_content:
        return {"additions": 0, "deletions": 0}

    # Use difflib to count — cheaper than full parse
    adds = dels = 0
    in_hunk = False
    for line in difflib.unified_diff(
        split_lines(original_content),
        split_lines(current_content),
        n=0,
    ):
        if line.startswith("@@"):
            in_hunk = True
        elif not in_hunk:
            continue  # the file header lines
        elif line.startswith("+"):
            adds += 1
        elif line.startswith("-"):
            dels += 1
    return {"additions": adds, "deletions": dels}


def split_lines(content: str) -> list[str]:
    """The lines of ``content``, each with its line end. The line ends are
    the universal newlines ``\n``, ``\r\n`` and ``\r``; no other
    character ends a line. A text that ends with a line end has no empty
    line after it."""
    # newline="": universal newlines, with each line end as it is.
    return io.StringIO(content, newline="").readlines()


def _line_count(content: str) -> int:
    """The number of lines of :func:`split_lines`, without the list: each
    line end, and a last line that has none."""
    ends = content.count("\n") + content.count("\r") - content.count("\r\n")
    return ends + (1 if content and not content.endswith(("\n", "\r")) else 0)


def _line_content(line: str) -> str:
    """A line of :func:`split_lines` without its line end."""
    return line.rstrip("\r\n")


def shorten_path(file_path: str, workspace: str | None = None) -> str:
    """Public version of path shortener."""
    return _shorten_path(file_path, workspace)


# ------------------------------------------------------------------ #
#  Internal helpers                                                    #
# ------------------------------------------------------------------ #

def _attach_markdown_preview(
    diff: dict[str, Any],
    file_path: str,
    original_content: str | None,
    current_content: str | None,
) -> None:
    """Add the rendered-preview source for markdown files.

    ``markdown_content`` is the post-change content (what the file looks like
    now), falling back to the original for deleted files so the preview can
    still show what was removed. Always ``None`` for non-markdown files.
    Truncated at ``MAX_DIFF_LINES`` lines to keep payloads bounded, mirroring
    the patch truncation.
    """
    content: str | None = None
    truncated = False
    if is_markdown_file(file_path):
        content = current_content if current_content is not None else original_content
        if content is not None:
            lines = split_lines(content)
            if len(lines) > MAX_DIFF_LINES:
                content = "\n".join(_line_content(line) for line in lines[:MAX_DIFF_LINES])
                truncated = True
    diff["markdown_content"] = content
    diff["markdown_truncated"] = truncated


def _shorten_path(file_path: str, workspace: str | None = None) -> str:
    """Strip workspace prefix for display."""
    if workspace:
        ws = workspace.rstrip("/") + "/"
        if file_path.startswith(ws):
            return file_path[len(ws):]
    # Try common prefixes
    for prefix in ("/home/", "/root/", "/tmp/"):
        if file_path.startswith(prefix):
            parts = file_path[len(prefix):].split("/", 1)
            if len(parts) == 2:
                return parts[1]
    return file_path


def _compute_difflib(
    original: str,
    current: str,
    file_path: str,
    short_path: str,
    context_lines: int,
) -> dict[str, Any]:
    """Run difflib.unified_diff and parse into structured hunks."""
    orig_lines = split_lines(original)
    curr_lines = split_lines(current)

    raw = list(difflib.unified_diff(
        orig_lines,
        curr_lines,
        fromfile=f"a/{short_path}",
        tofile=f"b/{short_path}",
        n=context_lines,
    ))

    if not raw:
        return _empty_diff(file_path, short_path, "unchanged")

    return _parse_unified_diff(raw, file_path, short_path)


def _parse_unified_diff(
    lines: list[str],
    file_path: str,
    short_path: str,
) -> dict[str, Any]:
    """Parse unified diff lines into structured hunks with line numbers.

    The lines before the first hunk are the file header lines. The counts
    take every line of the change; the hunks stop at
    :data:`MAX_DIFF_LINES` lines.
    """
    hunks: list[dict] = []
    current_hunk: dict | None = None
    additions = 0
    deletions = 0
    old_line = 0
    new_line = 0
    total_output = 0
    truncated = False

    for raw_line in lines:
        line = _line_content(raw_line)

        # Hunk header
        m = _HUNK_HEADER_RE.match(line)
        if m:
            if truncated:
                continue
            if current_hunk:
                hunks.append(current_hunk)
            old_line = int(m.group(1))
            new_line = int(m.group(3))
            current_hunk = {
                "old_start": old_line,
                "old_count": int(m.group(2) or 1),
                "new_start": new_line,
                "new_count": int(m.group(4) or 1),
                "header": m.group(5).strip(),
                "lines": [],
            }
            continue

        if current_hunk is None:
            continue  # the file header lines

        if line.startswith("+"):
            additions += 1
        elif line.startswith("-"):
            deletions += 1
        if truncated:
            continue

        total_output += 1
        if total_output > MAX_DIFF_LINES:
            truncated = True
            continue

        if line.startswith("+"):
            current_hunk["lines"].append({
                "type": "addition",
                "content": line[1:],
                "new_line": new_line,
            })
            new_line += 1
        elif line.startswith("-"):
            current_hunk["lines"].append({
                "type": "deletion",
                "content": line[1:],
                "old_line": old_line,
            })
            old_line += 1
        elif line.startswith(" "):
            current_hunk["lines"].append({
                "type": "context",
                "content": line[1:],
                "old_line": old_line,
                "new_line": new_line,
            })
            old_line += 1
            new_line += 1
        elif line.startswith("\\"):
            current_hunk["lines"].append({
                "type": "info",
                "content": line[2:].strip() if len(line) > 2 else "No newline at end of file",
            })

    if current_hunk:
        hunks.append(current_hunk)

    # Raw git-style patch string for the @pierre/diffs renderer, built from
    # the same difflib output (_build_patch gives its bound).
    patch, patch_truncated = _build_patch(lines, short_path, MAX_DIFF_LINES)

    return {
        "path": file_path,
        "short_path": short_path,
        "status": "modified",
        "binary": False,
        "stats": {"additions": additions, "deletions": deletions},
        "hunks": hunks,
        "patch": patch,
        "truncated": truncated or patch_truncated,
    }


def _build_patch(
    raw_lines: list[str],
    short_path: str,
    max_content_lines: int,
) -> tuple[str, bool]:
    """Assemble a git-style unified-diff patch from raw difflib output.

    difflib's own ``---``/``+++`` header lines are regenerated as git-style
    headers (with a leading ``diff --git`` line) so the @pierre/diffs parser
    strips the ``a/``/``b/`` prefixes and detects the file correctly. The
    patch has at most ``max_content_lines`` hunk lines. A later hunk is
    emitted whole or not at all; a first hunk that is longer than the limit
    is cut, and its header gives the counts of the lines that it keeps, so
    the result is always a valid, parseable patch.

    Returns ``(patch_text, truncated)``.
    """
    hunks: list[list[str]] = []
    current: list[str] | None = None
    for raw in raw_lines:
        if raw.startswith("@@"):
            current = [raw]
            hunks.append(current)
        elif current is not None:
            current.append(raw)
        # Before the first hunk: difflib's file header lines, regenerated
        # below.

    if not hunks:
        return "", False

    out: list[str] = [
        f"diff --git a/{short_path} b/{short_path}\n",
        f"--- a/{short_path}\n",
        f"+++ b/{short_path}\n",
    ]
    total = 0
    truncated = False
    for hunk in hunks:
        body = hunk[1:]
        if total > 0 and total + len(body) > max_content_lines:
            truncated = True
            break
        if len(body) > max_content_lines:
            body = body[:max_content_lines]
            hunk = [_cut_hunk_header(hunk[0], body), *body]
            truncated = True
        for line in hunk:
            out.append(line if line.endswith("\n") else line + "\n")
        total += len(body)
        if truncated:
            break
    return "".join(out), truncated


def _hunk_range(start: int, count: int, length: int) -> str:
    """One side of a hunk header for the first ``length`` lines of a side
    with ``start`` and ``count``. As in difflib, an empty side names the
    line before it, and a count of 1 is left out."""
    first = start if count else start + 1
    if length == 1:
        return str(first)
    if length == 0:
        return f"{first - 1},0"
    return f"{first},{length}"


def _cut_hunk_header(header: str, body: list[str]) -> str:
    """The header of a hunk cut to the lines ``body``: the same starts, and
    the counts of the old and the new lines in ``body``."""
    m = _HUNK_HEADER_RE.match(_line_content(header))
    assert m is not None
    old_lines = sum(1 for line in body if line[:1] in (" ", "-"))
    new_lines = sum(1 for line in body if line[:1] in (" ", "+"))
    old = _hunk_range(int(m.group(1)), int(m.group(2) or 1), old_lines)
    new = _hunk_range(int(m.group(3)), int(m.group(4) or 1), new_lines)
    return f"@@ -{old} +{new} @@{m.group(5)}\n"


def _patch_lines(prefix: str, lines: list[str]) -> list[str]:
    """Lines of :func:`split_lines` as lines of a patch: each with its line
    end, and ``\n`` after a line that does not end with one, as the patch of
    a changed file has them."""
    return [prefix + (line if line.endswith("\n") else line + "\n") for line in lines]


def _new_file_patch(short_path: str, lines: list[str]) -> str:
    """git-style patch for a created file — every line is an addition."""
    if not lines:
        return ""
    out = [
        f"diff --git a/{short_path} b/{short_path}\n",
        "new file mode 100644\n",
        "--- /dev/null\n",
        f"+++ b/{short_path}\n",
        f"@@ -0,0 +1,{len(lines)} @@\n",
    ]
    out.extend(_patch_lines("+", lines))
    return "".join(out)


def _deleted_file_patch(short_path: str, lines: list[str]) -> str:
    """git-style patch for a deleted file — every line is a deletion."""
    if not lines:
        return ""
    out = [
        f"diff --git a/{short_path} b/{short_path}\n",
        "deleted file mode 100644\n",
        f"--- a/{short_path}\n",
        "+++ /dev/null\n",
        f"@@ -1,{len(lines)} +0,0 @@\n",
    ]
    out.extend(_patch_lines("-", lines))
    return "".join(out)


def _make_new_file_diff(
    content: str,
    file_path: str,
    short_path: str,
) -> dict[str, Any]:
    """Diff for a newly created file: all lines are additions. The count
    is of the whole file; the hunk and the patch stop at the limit."""
    lines = split_lines(content)
    total = len(lines)
    truncated = total > MAX_DIFF_LINES
    if truncated:
        lines = lines[:MAX_DIFF_LINES]

    return {
        "path": file_path,
        "short_path": short_path,
        "status": "created",
        "binary": False,
        "stats": {"additions": total, "deletions": 0},
        "hunks": [{
            "old_start": 0,
            "old_count": 0,
            "new_start": 1,
            "new_count": len(lines),
            "header": "",
            "lines": [
                {"type": "addition", "content": _line_content(l), "new_line": i + 1}
                for i, l in enumerate(lines)
            ],
        }] if lines else [],
        "patch": _new_file_patch(short_path, lines),
        "truncated": truncated,
    }


def _make_deleted_file_diff(
    content: str,
    file_path: str,
    short_path: str,
) -> dict[str, Any]:
    """Diff for a deleted file: all lines are deletions. The count is of
    the whole file; the hunk and the patch stop at the limit."""
    lines = split_lines(content)
    total = len(lines)
    truncated = total > MAX_DIFF_LINES
    if truncated:
        lines = lines[:MAX_DIFF_LINES]

    return {
        "path": file_path,
        "short_path": short_path,
        "status": "deleted",
        "binary": False,
        "stats": {"additions": 0, "deletions": total},
        "hunks": [{
            "old_start": 1,
            "old_count": len(lines),
            "new_start": 0,
            "new_count": 0,
            "header": "",
            "lines": [
                {"type": "deletion", "content": _line_content(l), "old_line": i + 1}
                for i, l in enumerate(lines)
            ],
        }] if lines else [],
        "patch": _deleted_file_patch(short_path, lines),
        "truncated": truncated,
    }


def _empty_diff(
    file_path: str,
    short_path: str,
    status: str,
) -> dict[str, Any]:
    return {
        "path": file_path,
        "short_path": short_path,
        "status": status,
        "binary": False,
        "stats": {"additions": 0, "deletions": 0},
        "hunks": [],
        "patch": "",
        "truncated": False,
    }

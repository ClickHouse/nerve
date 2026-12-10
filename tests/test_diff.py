"""Tests for unified-diff computation, including the git-style ``patch`` string
consumed by the @pierre/diffs frontend renderer."""

from __future__ import annotations

import difflib
import re

import pytest

from nerve.gateway.diff import (
    MAX_DIFF_LINES,
    _build_patch,
    compute_binary_file_diff,
    compute_file_diff,
    compute_quick_stats,
)


def test_modified_file_patch_is_git_style():
    orig = "line1\nline2\nline3\nline4\n"
    curr = "line1\nline2 changed\nline3\nline4\nline5\n"
    d = compute_file_diff(orig, curr, "/ws/src/app.py", workspace="/ws")

    assert d["status"] == "modified"
    assert d["short_path"] == "src/app.py"
    patch = d["patch"]
    # git-style header lets the parser strip a/ b/ prefixes
    assert patch.startswith("diff --git a/src/app.py b/src/app.py\n")
    assert "--- a/src/app.py\n" in patch
    assert "+++ b/src/app.py\n" in patch
    # hunk + the actual change
    assert "@@ -1,4 +1,5 @@" in patch
    assert "-line2\n" in patch
    assert "+line2 changed\n" in patch
    assert "+line5\n" in patch
    assert not d["truncated"]


def test_created_file_patch():
    d = compute_file_diff(None, "a\nb\nc\n", "/ws/new.ts", workspace="/ws")

    assert d["status"] == "created"
    patch = d["patch"]
    assert "diff --git a/new.ts b/new.ts\n" in patch
    assert "new file mode 100644\n" in patch
    assert "--- /dev/null\n" in patch
    assert "+++ b/new.ts\n" in patch
    assert patch.count("\n+") >= 3  # additions present


def test_deleted_file_patch():
    d = compute_file_diff("x\ny\n", None, "/ws/gone.go", workspace="/ws")

    assert d["status"] == "deleted"
    patch = d["patch"]
    assert "diff --git a/gone.go b/gone.go\n" in patch
    assert "deleted file mode 100644\n" in patch
    assert "--- a/gone.go\n" in patch
    assert "+++ /dev/null\n" in patch
    assert "-x\n" in patch and "-y\n" in patch


def test_unchanged_file_has_empty_patch():
    d = compute_file_diff("same\n", "same\n", "/ws/same.py", workspace="/ws")
    assert d["status"] == "unchanged"
    assert d["patch"] == ""
    assert d["hunks"] == []


@pytest.mark.parametrize(("original", "current", "status"), [
    (None, b"\x89PNG", "created"),
    (b"\x89PNG", None, "deleted"),
    (b"\x89PNG", b"\x89PNG", "unchanged"),
    (b"\x89PNG", b"\x89PNG\x00", "modified"),
    (None, None, "unchanged"),
])
def test_a_binary_file_has_a_status_and_no_lines(original, current, status):
    d = compute_binary_file_diff(original, current, "/ws/assets/dot.png", workspace="/ws")
    assert d == {
        "path": "/ws/assets/dot.png", "short_path": "assets/dot.png", "status": status,
        "binary": True, "stats": {"additions": 0, "deletions": 0}, "hunks": [], "patch": "",
        "truncated": False,
    }


def test_patch_filename_carries_extension_for_language_inference():
    # Language inference in the renderer relies on the extension surviving in
    # the patch header.
    d = compute_file_diff("import x\n", "import y\n", "/ws/a/b/Component.tsx", workspace="/ws")
    assert "b/a/b/Component.tsx\n" in d["patch"]


def test_build_patch_truncates_on_hunk_boundary():
    # Two well-separated hunks; budget admits only the first.
    orig = "".join(f"{c}\n" for c in "abcdefghij")
    curr = orig.replace("b\n", "B\n").replace("i\n", "I\n")
    raw = list(
        difflib.unified_diff(
            orig.splitlines(keepends=True),
            curr.splitlines(keepends=True),
            fromfile="a/x.py",
            tofile="b/x.py",
            n=1,
        )
    )
    patch, truncated = _build_patch(raw, "x.py", max_content_lines=3)

    assert truncated is True
    # first hunk (b -> B) kept, second hunk (i -> I) dropped
    assert "+B\n" in patch
    assert "+I\n" not in patch
    # still a valid patch: header + exactly one hunk
    assert patch.startswith("diff --git a/x.py b/x.py\n")
    assert patch.count("@@ -") == 1


def test_build_patch_cuts_a_first_hunk_that_is_over_budget():
    """A first hunk longer than the budget is cut, never dropped: the patch
    has the budget of lines, and its header gives their counts."""
    orig = "".join(f"{i}\n" for i in range(20))
    curr = "".join(f"X{i}\n" for i in range(20))
    raw = list(
        difflib.unified_diff(
            orig.splitlines(keepends=True),
            curr.splitlines(keepends=True),
            fromfile="a/x.py",
            tofile="b/x.py",
            n=3,
        )
    )
    patch, truncated = _build_patch(raw, "x.py", max_content_lines=1)
    assert truncated is True
    assert "@@ -1 +0,0 @@\n-0\n" in patch
    assert _patch_counts(patch) == (1, 0, 1, 0)
    patch, _ = _build_patch(raw, "x.py", max_content_lines=25)
    assert "@@ -1,20 +1,5 @@\n" in patch
    assert _patch_counts(patch) == (20, 5, 20, 5)


@pytest.mark.parametrize(("start", "count", "length", "expected"), [
    (5, 3, 2, "5,2"), (5, 3, 1, "5"), (5, 3, 0, "4,0"), (5, 0, 0, "5,0"), (5, 0, 2, "6,2"),
])
def test_the_range_of_a_cut_hunk(start, count, length, expected):
    """As difflib writes a range: an empty side names the line before it."""
    from nerve.gateway.diff import _hunk_range

    assert _hunk_range(start, count, length) == expected


def test_large_created_file_truncated_flag():
    content = "".join(f"line {i}\n" for i in range(MAX_DIFF_LINES + 50))
    d = compute_file_diff(None, content, "/ws/big.txt", workspace="/ws")
    assert d["truncated"] is True
    assert d["patch"]  # still produced


# ------------------------------------------------------------------ #
#  Markdown preview content (rendered-view toggle in the diff panel)   #
# ------------------------------------------------------------------ #

def test_markdown_file_carries_preview_content():
    curr = "# Title\n\nSome **bold** text.\n"
    d = compute_file_diff("# Old title\n", curr, "/ws/notes.md", workspace="/ws")
    assert d["markdown_content"] == curr
    assert d["markdown_truncated"] is False


def test_markdown_suffix_is_case_insensitive():
    d = compute_file_diff(None, "# New\n", "/ws/README.MD", workspace="/ws")
    assert d["markdown_content"] == "# New\n"


def test_deleted_markdown_previews_original_content():
    d = compute_file_diff("# Gone\n\nbye\n", None, "/ws/gone.md", workspace="/ws")
    assert d["status"] == "deleted"
    assert d["markdown_content"] == "# Gone\n\nbye\n"


def test_non_markdown_file_has_no_preview_content():
    d = compute_file_diff("a\n", "b\n", "/ws/app.py", workspace="/ws")
    assert d["markdown_content"] is None
    assert d["markdown_truncated"] is False


def test_markdown_preview_truncated_at_max_lines():
    curr = "\n".join(f"line {i}" for i in range(MAX_DIFF_LINES + 100))
    d = compute_file_diff("old\n", curr, "/ws/big.md", workspace="/ws")
    assert d["markdown_truncated"] is True
    expected = "\n".join(f"line {i}" for i in range(MAX_DIFF_LINES))
    assert d["markdown_content"] == expected


# ------------------------------------------------------------------ #
#  The line rules of every diff                                        #
# ------------------------------------------------------------------ #

def _contents(diff: dict, kind: str) -> list[str]:
    """The content of the hunk lines of one side: ``old`` (context and
    deletions) or ``new`` (context and additions)."""
    other = "addition" if kind == "old" else "deletion"
    return [
        line["content"] for hunk in diff["hunks"] for line in hunk["lines"]
        if line["type"] != other
    ]


def _patch_counts(patch: str) -> tuple[int, int, int, int]:
    """The old and new line counts of the hunk headers of a patch, and the
    old and new lines of its hunk bodies."""
    old_count = new_count = old_lines = new_lines = 0
    in_hunk = False
    for line in patch.split("\n")[:-1]:
        header = re.match(r"@@ -\d+(?:,(\d+))? \+\d+(?:,(\d+))? @@", line)
        if header:
            in_hunk = True
            old_count += int(header.group(1) or 1)
            new_count += int(header.group(2) or 1)
        elif in_hunk:
            old_lines += line[:1] in "- "
            new_lines += line[:1] in "+ "
    return old_count, new_count, old_lines, new_lines


def test_hunk_lines_that_start_with_dashes_or_pluses_are_content():
    """A removed "---" divider, a removed "--" line and an added "++" line
    give hunk lines that start with "----", "---" and "+++". The parser,
    the patch and the quick stats keep them."""
    orig = "---\ntitle: x\n---\n\nText.\n\n--\n"
    curr = "Text.\n\n++ more\n"
    d = compute_file_diff(orig, curr, "/ws/notes.md", workspace="/ws")

    assert _contents(d, "old") == ["---", "title: x", "---", "", "Text.", "", "--"]
    assert _contents(d, "new") == ["Text.", "", "++ more"]
    assert d["stats"] == {"additions": 1, "deletions": 5}
    assert compute_quick_stats(orig, curr) == d["stats"]
    old_count, new_count, old_lines, new_lines = _patch_counts(d["patch"])
    assert (old_lines, new_lines) == (old_count, new_count) == (7, 3)
    assert "\n----\n" in d["patch"] and "\n---\n" in d["patch"] and "\n+++ more\n" in d["patch"]
    # The file header lines are there once each.
    assert d["patch"].count("--- a/notes.md\n") == 1
    assert d["patch"].count("+++ b/notes.md\n") == 1


def test_crlf_and_lf_files_give_the_same_hunks():
    lf = compute_file_diff("a\nb\nc\n", "a\nB\nc\nd\n", "/ws/x.txt", workspace="/ws")
    crlf_orig, crlf_curr = "a\r\nb\r\nc\r\n", "a\r\nB\r\nc\r\nd\r\n"
    crlf = compute_file_diff(crlf_orig, crlf_curr, "/ws/x.txt", workspace="/ws")

    assert crlf["hunks"] == lf["hunks"]
    assert crlf["stats"] == lf["stats"] == {"additions": 2, "deletions": 1}
    assert compute_quick_stats(crlf_orig, crlf_curr) == crlf["stats"]
    # The patch keeps the line ends of the file.
    assert "+B\r\n" in crlf["patch"]
    assert crlf["patch"].replace("\r\n", "\n") == lf["patch"]


def test_a_cr_ends_a_line():
    d = compute_file_diff("a\rb\rc\r", "a\rB\rc\r", "/ws/x.txt", workspace="/ws")
    assert _contents(d, "old") == ["a", "b", "c"]
    assert _contents(d, "new") == ["a", "B", "c"]
    assert d["stats"] == compute_quick_stats("a\rb\rc\r", "a\rB\rc\r") == {"additions": 1, "deletions": 1}
    created = compute_file_diff(None, "a\rb", "/ws/y.txt", workspace="/ws")
    assert created["stats"] == compute_quick_stats(None, "a\rb") == {"additions": 2, "deletions": 0}
    assert [line["content"] for line in created["hunks"][0]["lines"]] == ["a", "b"]
    # Each line of the patch ends with a line feed.
    assert created["patch"].endswith("+a\r\n+b\n")



@pytest.mark.parametrize("separator", [" ", " ", "\x85", "\x0b", "\x0c", "\x1c"])
def test_other_separators_stay_in_their_line(separator):
    orig = f"alpha{separator}omega\nz\n"
    curr = f"alpha{separator}omega\nZ\n"
    d = compute_file_diff(orig, curr, "/ws/u.md", workspace="/ws")
    assert _contents(d, "old") == [f"alpha{separator}omega", "z"]
    assert d["stats"] == compute_quick_stats(orig, curr) == {"additions": 1, "deletions": 1}
    created = compute_file_diff(None, orig, "/ws/u.md", workspace="/ws")
    assert created["stats"] == compute_quick_stats(None, orig) == {"additions": 2, "deletions": 0}
    assert created["markdown_content"] == orig


@pytest.mark.parametrize("content,lines", [
    ("a\nb\n", ["a", "b"]),
    ("a\nb", ["a", "b"]),
    ("a\n\n", ["a", ""]),
    ("\n", [""]),
    ("", []),
])
def test_a_file_with_and_without_a_last_newline(content, lines):
    """No empty line after the last line end."""
    created = compute_file_diff(None, content, "/ws/f.txt", workspace="/ws")
    deleted = compute_file_diff(content, None, "/ws/f.txt", workspace="/ws")
    assert created["stats"] == {"additions": len(lines), "deletions": 0}
    assert deleted["stats"] == {"additions": 0, "deletions": len(lines)}
    assert compute_quick_stats(None, content) == created["stats"]
    assert compute_quick_stats(content, None) == deleted["stats"]
    assert [line["content"] for hunk in created["hunks"] for line in hunk["lines"]] == lines
    assert [line["content"] for hunk in deleted["hunks"] for line in hunk["lines"]] == lines
    assert _patch_counts(created["patch"]) == (0, len(lines), 0, len(lines))
    assert _patch_counts(deleted["patch"]) == (len(lines), 0, len(lines), 0)


def test_a_last_line_that_gets_a_newline():
    d = compute_file_diff("a\nb", "a\nb\n", "/ws/f.txt", workspace="/ws")
    assert d["stats"] == compute_quick_stats("a\nb", "a\nb\n") == {"additions": 1, "deletions": 1}
    assert _contents(d, "old") == ["a", "b"]
    assert _contents(d, "new") == ["a", "b"]


def test_the_counts_of_a_large_diff_are_the_full_counts():
    """Only the shown hunks and the patch stop at the limit."""
    big = "".join(f"line {n}\n" for n in range(MAX_DIFF_LINES + 1))
    created = compute_file_diff(None, big, "/ws/big.txt", workspace="/ws")
    assert created["stats"] == {"additions": MAX_DIFF_LINES + 1, "deletions": 0}
    assert len(created["hunks"][0]["lines"]) == MAX_DIFF_LINES
    assert created["truncated"] is True
    assert compute_quick_stats(None, big) == created["stats"]
    deleted = compute_file_diff(big, None, "/ws/big.txt", workspace="/ws")
    assert deleted["stats"] == {"additions": 0, "deletions": MAX_DIFF_LINES + 1}

    changed = big.replace("line", "row")
    d = compute_file_diff(big, changed, "/ws/big.txt", workspace="/ws")
    assert d["stats"] == {"additions": MAX_DIFF_LINES + 1, "deletions": MAX_DIFF_LINES + 1}
    assert compute_quick_stats(big, changed) == d["stats"]
    assert d["truncated"] is True
    assert sum(len(hunk["lines"]) for hunk in d["hunks"]) == MAX_DIFF_LINES
    # One hunk of 2 * (MAX + 1) lines: the patch has MAX of them, and its
    # header counts them.
    old_count, new_count, old_lines, new_lines = _patch_counts(d["patch"])
    assert (old_count, new_count) == (old_lines, new_lines) == (MAX_DIFF_LINES, 0)
    body = d["patch"].split("@@\n", 1)[1]
    assert body.count("\n") == MAX_DIFF_LINES
    for diff in (created, deleted):
        assert _patch_counts(diff["patch"])[2:] in ((0, MAX_DIFF_LINES), (MAX_DIFF_LINES, 0))


@pytest.mark.parametrize("content", [
    "", "\n", "a", "a\n", "a\nb", "a\r\nb\r\n", "a\rb", "a\r", "\r\n\r", "a\u2028b\x85c\n", "\r\r\n\n",
])
def test_the_line_count_of_the_quick_stats(content):
    from nerve.gateway.diff import _line_count, split_lines

    assert _line_count(content) == len(split_lines(content))


@pytest.mark.asyncio
class TestSessionDiffRoutes:
    """The two session routes give the same counts by the same rules."""

    async def test_modified_files_and_file_diff_agree(self, db, tmp_path, bypass_auth, monkeypatch):
        from types import SimpleNamespace

        from fastapi import FastAPI
        from fastapi.testclient import TestClient

        import nerve.config as cfg_mod
        from nerve.agent.sessions import SessionManager
        from nerve.config import NerveConfig
        from nerve.gateway.routes import _deps as deps_module
        from nerve.gateway.routes.sessions import router as sessions_router

        config = NerveConfig(workspace=tmp_path)
        sm = SessionManager(db)
        # Both globals come back after the test.
        monkeypatch.setattr(cfg_mod, "_config", config)
        monkeypatch.setattr(deps_module, "_deps", deps_module.RouteDeps(
            engine=SimpleNamespace(config=config, sessions=sm), db=db,  # type: ignore[arg-type]
        ))
        app = FastAPI()
        app.include_router(sessions_router)
        bypass_auth(app)
        await sm.get_or_create("s1", source="web", actor=None)
        notes = tmp_path / "notes.md"
        notes.write_text("Text.\n\n++ more\n", encoding="utf-8")
        await db.save_file_snapshot("s1", str(notes), "---\ntitle: x\n---\n\nText.\n\n--\n")
        client = TestClient(app)

        files = client.get("/api/sessions/s1/modified-files").json()
        diff = client.get("/api/sessions/s1/file-diff", params={"path": str(notes)}).json()

        assert files["files"][0]["stats"] == diff["stats"] == {"additions": 1, "deletions": 5}
        assert files["summary"]["total_deletions"] == 5
        assert _contents(diff, "old")[0] == "---"

"""The header of a task file: the title and the ``**Key:** value`` lines below it.

A line of this form in the text of a person is text: nothing reads it as a
field, and a change of the tags or the deadline does not touch it.
"""

import pytest

from nerve.agent.tools.handlers.tasks import task_create_handler, task_update_handler
from nerve.agent.tools.registry import ToolContext
from nerve.tasks.manager import TaskManager
from nerve.tasks.models import parse_task_frontmatter, parse_task_title, set_task_field

CODE = "\n```\n**Tags:** in, code\n```\n"
LOG = "\n## Updates\n\n- 2026-01-01: set **Deadline:** to\n**Deadline:** 2020-01-01\n"
TEXT = f"\nSee below.\n{CODE}{LOG}"


@pytest.mark.parametrize(("content", "fields"), [
    (f"# T\n{TEXT}", {}),
    (f"# T\n\n**Tags:** a, b\n{TEXT}", {"tags": "a, b"}),
    (f"# T\n**Tags:** a\n{TEXT}", {"tags": "a"}),
    # task_update put a deadline directly below the title.
    (f"# T\n**Deadline:** 2026-01-02\n\n**Source:** u\n**Tags:** a\n{TEXT}",
     {"deadline": "2026-01-02", "source": "u", "tags": "a"}),
    # A description that starts with a field, with fields above it and without.
    (f"# T\n\n**Tags:** a\n\n**Tags:** words\n{TEXT}", {"tags": "a"}),
    (f"# T\n\n\n**Tags:** words\n{TEXT}", {}),
    (f"# T\n\n**Tags:** a\n{TEXT}".replace("\n", "\r\n"), {"tags": "a"}),
    ("**Tags:** a\n\ntext", {"tags": "a"}),  # no title
    ("# T", {}),
    ("", {}),
])
def test_only_the_header_has_fields(content, fields):
    assert parse_task_frontmatter(content) == fields


def test_the_title_is_in_the_first_line():
    assert parse_task_title("# T \r\n\r\ntext") == "T"
    assert parse_task_title("#\n\ntext") == "Untitled"


@pytest.mark.parametrize("newline", ["\n", "\r\n"])
@pytest.mark.parametrize(("header", "value", "changed"), [
    ("# T\n\n**Tags:** a\n", "b, c", "# T\n\n**Tags:** b, c\n"),
    ("# T\n\n**Tags:** a\n", "", "# T\n\n"),
    ("# T\n\n**Tags:**\n**Source:** u\n", "b", "# T\n\n**Tags:** b\n**Source:** u\n"),
    ("# T\n\n**Source:** u\n", "b", "# T\n\n**Source:** u\n**Tags:** b\n"),
    ("# T\n**Deadline:** d\n\n**Tags:** a\n", "b", "# T\n**Deadline:** d\n\n**Tags:** b\n"),
    ("# T\n\n**Tags:** a\n**tags:** b\n", "c", "# T\n\n**Tags:** c\n"),
    ("# T\n\n**Tags:** a\n\n**Tags:** words\n", "b", "# T\n\n**Tags:** b\n\n**Tags:** words\n"),
    ("# T\n\n\n**Tags:** words\n", "b", "# T\n**Tags:** b\n\n\n**Tags:** words\n"),
    ("# T\n", "b", "# T\n**Tags:** b\n"),
    ("# T\n", "", "# T\n"),
    ("", r"\\1 b", "**Tags:** \\\\1 b\n"),
])
def test_a_change_of_a_field_leaves_the_text_as_it_is(header, value, changed, newline):
    content, expected = (f"{part}{TEXT}".replace("\n", newline) for part in (header, changed))
    assert set_task_field(content, "Tags", value) == expected


def test_a_field_after_a_title_without_a_line_end():
    assert set_task_field("# T", "Tags", "a") == "# T\n**Tags:** a\n"


@pytest.mark.asyncio
@pytest.mark.parametrize("newline", ["\n", "\r\n"])
async def test_task_update_changes_only_the_header(db, tmp_path, newline):
    text = TEXT.replace("\n", newline).encode()
    path = tmp_path / "memory/tasks/active/t1.md"
    path.parent.mkdir(parents=True)
    path.write_bytes(f"# T{newline}".encode() + text)
    await db.upsert_task(task_id="t1", file_path="memory/tasks/active/t1.md", title="T")
    ctx = ToolContext(session_id="test", db=db, workspace=tmp_path)

    async def update(**edits) -> str:
        assert not (await task_update_handler(ctx, {"task_id": "t1", **edits})).is_error
        content = path.read_bytes()
        assert content.endswith(text)
        # What the file says is what the row has, also after a restart.
        await TaskManager(tmp_path, db).reindex()
        row = await db.get_task("t1")
        assert (row["tags"], row["deadline"] or "") == (
            edits.get("tags", "a"), edits.get("deadline", "2026-01-02"),
        )
        return content.removesuffix(text).decode().replace(newline, "\n")

    assert await update(tags="a", deadline="2026-01-02") == (
        "# T\n**Deadline:** 2026-01-02\n**Tags:** a\n"
    )
    assert await update(title="New") == "# New\n**Deadline:** 2026-01-02\n**Tags:** a\n"
    assert await update(tags="", deadline="") == "# New\n"


@pytest.mark.asyncio
async def test_a_description_that_starts_with_a_field_stays(db, tmp_path):
    (tmp_path / "memory/tasks/active").mkdir(parents=True)
    ctx = ToolContext(session_id="test", db=db, workspace=tmp_path)
    await task_create_handler(ctx, {"title": "T", "content": "**Deadline:** Friday, they say\n"})
    (path,) = (tmp_path / "memory/tasks/active").glob("*.md")
    created = path.read_text()
    assert created.startswith("# T\n\n\n**Deadline:** Friday")

    for deadline, tags in (("2026-01-02", "a"), ("2026-03-04", "b, c")):
        await task_update_handler(
            ctx, {"task_id": path.stem, "deadline": deadline, "tags": tags},
        )
        header = f"# T\n**Deadline:** {deadline}\n**Tags:** {tags}\n"
        assert path.read_text() == header + created.removeprefix("# T\n")
        assert parse_task_frontmatter(path.read_text()) == {"deadline": deadline, "tags": tags}

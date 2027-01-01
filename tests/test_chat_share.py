"""Chat shares (``nerve/artifacts/chat_share.py``): the allowlist of the
export, the scopes, the names, the fence scanner, the image files, the
credential scan, the limits, ``chat.md``, the bundle, the records, the
routes (``nerve/gateway/routes/chat_shares.py``) and the golden export that
the kit page of the web UI reads.

What these pin: a share holds only what the allowlist names, built field by
field: never the input or the output of a tool call (only the two rebuilt
lines of ``publish_artifact``), never thinking, never an unknown block type
or field; an image file comes only from the uploads of the session or from
below the workspace, without a link; a picture is kept only for a fence of
the export; a share of the same chat or answer is a new version of its
artifact.
"""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
import pytest_asyncio
from fastapi import FastAPI

import nerve.artifacts.chat_share as share_mod
import nerve.artifacts.publish as publish_mod
from nerve.artifacts.bundle import KIT_FILES, KIT_SCAN_BYTES, describe_bundle, kit_names, read_bundle_file
from nerve.artifacts.chat_share import (
    CHAT_BLOCK_ID,
    MAX_PICTURE_BYTES,
    MAX_RICH_SOURCE_CHARS,
    ChatRows,
    Fence,
    ShareError,
    accepted_pictures,
    actor_name,
    build_export,
    chat_markdown,
    check_title,
    default_title,
    entry_page,
    messages_of,
    picture_bytes,
    published_result,
    read_chat,
    scan_fences,
    scan_tokens,
    share_texts,
    write_bundle,
)
from nerve.config import NerveConfig
from nerve.gateway.auth import AUTH_MODE_ENV
from nerve.identity import Actor
from tests.actor_rows import ensure_actor_row
from tests.artifact_platform_fake import ARTIFACTS_URL, STORE, TENANT, VIEWER, FakePlatform, FakeStore

REPO = Path(__file__).resolve().parent.parent
GOLDEN = REPO / "web" / "src" / "kit" / "testdata" / "chat-export.json"
# The entry page of the same export, which the specs of the kit page load.
GOLDEN_PAGE = GOLDEN.with_suffix(".html")
# Set to write the golden export again: UPDATE_CHAT_EXPORT=1 pytest tests/test_chat_share.py
UPDATE_GOLDEN = "UPDATE_CHAT_EXPORT"

ALICE = Actor(actor_id="4f1e2d3c-1b2a-4c5d-8e9f-0a1b2c3d4e5f", kind="human", display_name="Alice")
BOB = Actor(actor_id="5b2c3d4e-2c3b-4d6e-9f0a-1b2c3d4e5f60", kind="human", display_name="Bob")
SID = "chat-1"
OTHER = "chat-2"
NOW = share_mod.datetime(2026, 12, 9, 12, 0, 0, tzinfo=share_mod.timezone.utc)

# Texts that must never be in a share. Each stored row below carries them
# in a field or block that the allowlist leaves out.
FORBIDDEN = (
    "SECRET-INPUT", "SECRET-OUTPUT", "SECRET-THINKING", "SECRET-FIELD", "SECRET-UNKNOWN",
    "SECRET-WORKFLOW", "SECRET-AGENT", "SECRET-APP", "SECRET-MARKER", "SECRET-PATH",
)

PUBLISHED_TEXT = (
    'Published "Q3 review" as version 2.\n'
    "Viewer address: https://artifacts.example.test/t/x/a/7d1c2b3a-4e5f-4a6b-8c7d-9e0f1a2b3c4d\n"
    "Who can see it: the members of this agent. SECRET-OUTPUT\n"
    "Artifact ID: 7d1c2b3a-4e5f-4a6b-8c7d-9e0f1a2b3c4d (give it as artifact_id)\n"
    "Expires: 2026-12-25T10:00:00Z"
)


def _row(role: str, content: str = "", blocks: list | None = None, **extra) -> dict:
    return {
        "id": extra.pop("id", 1), "role": role, "content": content,
        "blocks": json.dumps(blocks) if blocks is not None else None,
        "created_at": extra.pop("created_at", "2026-12-01 09:00:00"), "actor_id": extra.pop("actor_id", None),
        # Columns that the export never reads; a row from the store has none of them.
        "thinking": "SECRET-THINKING", "channel": "SECRET-FIELD", **extra,
    }


def _rows(messages, *, scope: str = "chat", title: str = "Q3 planning", actors=None, uploads=None) -> ChatRows:
    return ChatRows(
        session={"title": title}, scope=scope, messages=messages_of(messages),
        uploads=uploads or {}, actors=actors or {},
    )


def _export(tmp_path: Path, rows: ChatRows, **kwargs):
    workspace = kwargs.pop("workspace", None) or tmp_path / "ws"
    workspace.mkdir(exist_ok=True)
    return build_export(
        rows, workspace=workspace, session_id=kwargs.pop("session_id", SID), title=kwargs.pop("title", "Q3 planning"),
        shared_by=kwargs.pop("shared_by", None), now=NOW, **kwargs,
    )


def _everything_stored() -> list[dict]:
    """One user and one assistant row with every stored block type, and
    fields that the allowlist leaves out."""
    return [
        _row("user", "Make the deck", [
            {"type": "text", "content": "SECRET-UNKNOWN user text block"},
            {"type": "image", "url": "/api/files/uploads/abc123", "filename": "shot.png",
             "media_type": "image/png", "size": 10, "extra": "SECRET-FIELD"},
            {"type": "file", "url": "/api/files/uploads/def456", "filename": "notes.pdf", "size": 3,
             "media_type": "application/pdf", "extra": "SECRET-FIELD"},
            {"type": "tool_call", "tool": "Bash", "input": {"command": "SECRET-INPUT"}},
        ], actor_id=ALICE.actor_id, id=1),
        _row("assistant", "SECRET-FIELD content column", [
            {"type": "thinking", "content": "SECRET-THINKING"},
            {"type": "wakeup", "extra": "SECRET-FIELD"},
            {"type": "auto", "triggers": [{"label": "SECRET-MARKER"}]},
            {"type": "model_change", "from": "a", "to": "SECRET-MARKER"},
            {"type": "library_decision", "proposal": "p", "item": "SECRET-MARKER", "state": "approved", "comment": "c"},
            {"type": "text", "content": "Here it is.", "extra": "SECRET-FIELD"},
            {"type": "tool_call", "tool_use_id": "toolu_SECRET-FIELD", "tool": "Bash",
             "input": {"command": "SECRET-INPUT"}, "result": "SECRET-OUTPUT", "is_error": False,
             "workflow": {"name": "SECRET-WORKFLOW"}, "agent_id": "SECRET-AGENT",
             "mcp_app": {"uri": "ui://SECRET-APP"}, "mcp_app_result": {"content": "SECRET-APP"}},
            {"type": "tool_call", "tool": "Read", "input": {"file_path": "SECRET-INPUT"},
             "result": [{"type": "text", "text": "SECRET-OUTPUT"}], "is_error": True},
            {"type": "tool_call", "tool": "mcp__nerve__publish_artifact",
             "input": {"path": "SECRET-INPUT", "title": "Q3 review"}, "result": PUBLISHED_TEXT},
            {"type": "image", "url": "https://elsewhere.example.test/SECRET-PATH.png", "filename": "remote.png",
             "media_type": "image/png"},
            {"type": "file", "url": "/api/files/uploads/x", "filename": "data.csv", "extra": "SECRET-FIELD"},
            {"type": "a_later_type", "content": "SECRET-UNKNOWN"},
            "SECRET-UNKNOWN not an object",
        ], id=2),
        _row("tool", "SECRET-OUTPUT a row of another role", [], id=3),
        _row("system", "SECRET-UNKNOWN", [{"type": "text", "content": "SECRET-UNKNOWN"}], id=4),
    ]


BLOCK_KEYS = {
    "text": ({"type", "content"}, set()),
    "tool_call": ({"type", "toolUseId", "tool", "input", "status"}, {"isError", "result"}),
    "image": ({"type", "url", "filename", "media_type"}, set()),
    "file": ({"type", "url", "filename", "note"}, set()),
    "wakeup": ({"type"}, set()),
}
DATA_KEYS = {"format", "title", "agent", "sharedBy", "sharedAt", "scope", "actors", "messages", "pictures", "leftOut"}


def _check_shape(data: dict) -> None:
    """Every key of the data is a key of the format, and every block has
    exactly the keys of its type."""
    assert set(data) == DATA_KEYS
    assert set(data["leftOut"]) == {"files", "images", "widgets"}
    for message in data["messages"]:
        assert set(message) <= {"role", "created_at", "actor", "blocks"}
        assert message["role"] in ("user", "assistant")
        for block in message["blocks"]:
            required, optional = BLOCK_KEYS[block["type"]]
            assert required <= set(block) <= required | optional, block
            if block["type"] == "tool_call":
                assert block["input"] == {} and block["status"] == "complete"
    for picture in data["pictures"]:
        assert set(picture) == {"kind", "source", "src"}


def _all_output(export) -> str:
    return json.dumps(export.data, ensure_ascii=False) + chat_markdown(export.data) + entry_page(export).decode()


# --------------------------------------------------------------------------- #
#  The allowlist                                                               #
# --------------------------------------------------------------------------- #


class TestTheAllowlist:
    def test_every_stored_type_gives_only_the_fields_of_the_format(self, tmp_path):
        export = _export(tmp_path, _rows(_everything_stored()))
        _check_shape(export.data)
        user, assistant = export.data["messages"]
        assert [b["type"] for b in user["blocks"]] == ["text", "file", "file"]
        assert [b["type"] for b in assistant["blocks"]] == [
            "wakeup", "text", "tool_call", "tool_call", "tool_call", "file", "file",
        ]

    def test_no_forbidden_text_goes_into_the_data_the_markdown_or_the_page(self, tmp_path):
        output = _all_output(_export(tmp_path, _rows(_everything_stored())))
        for marker in FORBIDDEN:
            assert marker not in output, marker

    def test_a_tool_call_is_its_name_and_its_state(self, tmp_path):
        assistant = _export(tmp_path, _rows(_everything_stored())).data["messages"][1]
        bash, read, publish = (b for b in assistant["blocks"] if b["type"] == "tool_call")
        assert bash == {"type": "tool_call", "toolUseId": "t1", "tool": "Bash", "input": {}, "status": "complete"}
        assert read == {
            "type": "tool_call", "toolUseId": "t2", "tool": "Read", "input": {}, "status": "complete", "isError": True,
        }
        assert publish["toolUseId"] == "t3"

    def test_publish_artifact_has_only_the_two_rebuilt_lines(self, tmp_path):
        assistant = _export(tmp_path, _rows(_everything_stored())).data["messages"][1]
        publish = [b for b in assistant["blocks"] if b["type"] == "tool_call"][2]
        assert publish["result"] == (
            'Published "Q3 review" as version 2.\n'
            "Viewer address: https://artifacts.example.test/t/x/a/7d1c2b3a-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
        )

    @pytest.mark.parametrize("result,is_error", [
        ("Not published: The platform refused the publish.", False),
        (PUBLISHED_TEXT, True),
        ('Published "T" as version 2.', False),
        ("Viewer address: https://artifacts.example.test/a/1", False),
        ('Published "T" as version 0.\nViewer address: https://artifacts.example.test/a/1', False),
        ('Published "T" as version 2.\nViewer address: javascript:alert(1)', False),
        ('Published "T" as version 2.\nViewer address: https://user:pw@artifacts.example.test/a/1', False),
        *((f'Published "T" as version 2.\nViewer address: https://artifacts.example.test/a/1{c}x', False)
          for c in '<>"\'`\\'),
        (12, False),
    ])
    def test_a_publish_result_that_does_not_parse_is_a_plain_line(self, result, is_error):
        assert published_result(result, is_error, "T") is None

    def test_the_publish_result_is_read_as_the_chat_reads_it(self):
        mcp = json.dumps([{"type": "text", "text": PUBLISHED_TEXT}, {"type": "text", "text": "<usage>x</usage>"}])
        codex = json.dumps({"content": [{"type": "text", "text": PUBLISHED_TEXT}]})
        expected = published_result(PUBLISHED_TEXT, False, None)
        assert expected is not None
        assert published_result(mcp, False, None) == published_result(codex, False, None) == expected
        # A first line without a title in JSON takes the title of the call.
        odd = "Published Q3 as version 4.\nViewer address: https://artifacts.example.test/a/1"
        assert published_result(odd, False, " Deck ") == (
            'Published "Deck" as version 4.\nViewer address: https://artifacts.example.test/a/1'
        )

    @pytest.mark.parametrize("char", list('<>"\'`\\'))
    def test_an_address_that_could_end_its_markdown_link_is_a_plain_line(self, tmp_path, char):
        address = f"https://artifacts.example.test/a/1{char}SECRET-PATH"
        rows = _rows([_row("assistant", blocks=[{
            "type": "tool_call", "tool": "mcp__nerve__publish_artifact", "input": {},
            "result": f'Published "Q3" as version 2.\nViewer address: {address}',
        }])])
        export = _export(tmp_path, rows)
        (call,) = export.data["messages"][0]["blocks"]
        assert call == {
            "type": "tool_call", "toolUseId": "t1", "tool": "mcp__nerve__publish_artifact", "input": {},
            "status": "complete",
        }
        markdown = chat_markdown(export.data)
        assert "_Tools: publish\\_artifact_" in markdown
        assert "Viewer address" not in markdown and "SECRET-PATH" not in markdown
        assert "SECRET-PATH" not in json.dumps(export.data)

    def test_another_servers_publish_artifact_is_a_plain_line(self, tmp_path):
        rows = _rows([_row("assistant", blocks=[
            {"type": "tool_call", "tool": "mcp__other__publish_artifact", "input": {}, "result": PUBLISHED_TEXT},
        ])])
        (call,) = _export(tmp_path, rows).data["messages"][0]["blocks"]
        assert "result" not in call and call["tool"] == "mcp__other__publish_artifact"

    def test_send_file_of_another_file_is_a_file_line_and_a_failed_one_a_tool_line(self, tmp_path):
        rows = _rows([_row("assistant", blocks=[
            {"type": "tool_call", "tool": "mcp__nerve__send_file", "input": {"file_path": "/ws/SECRET-PATH/r.pdf"},
             "result": "Sent file: r.pdf (3 bytes)"},
            {"type": "tool_call", "tool": "mcp__nerve__send_file", "input": {"file_path": "/ws/a.png"},
             "result": "Error: file not found: /ws/SECRET-PATH"},
            {"type": "tool_call", "tool": "send_file", "input": {"file_path": "/ws/b.png"}, "is_error": True},
        ])])
        export = _export(tmp_path, rows)
        assert export.data["messages"][0]["blocks"] == [
            {"type": "file", "url": "", "filename": "r.pdf", "note": "not_included"},
            {"type": "tool_call", "toolUseId": "t1", "tool": "mcp__nerve__send_file", "input": {}, "status": "complete"},
            {"type": "tool_call", "toolUseId": "t2", "tool": "send_file", "input": {}, "status": "complete",
             "isError": True},
        ]
        assert "SECRET-PATH" not in _all_output(export)

    def test_an_assistant_row_without_blocks_shows_its_content(self, tmp_path):
        export = _export(tmp_path, _rows([_row("assistant", "Compacted answer", None)]))
        assert export.data["messages"][0]["blocks"] == [{"type": "text", "content": "Compacted answer"}]

    def test_a_message_with_nothing_of_the_allowlist_is_left_out(self, tmp_path):
        rows = _rows([_row("assistant", blocks=[{"type": "thinking", "content": "SECRET-THINKING"}])])
        assert _export(tmp_path, rows).data["messages"] == []

    def test_the_times_are_rfc_3339(self, tmp_path):
        rows = _rows([
            _row("user", "a", created_at="2026-12-01 09:00:00"),
            _row("user", "b", created_at="2026-12-01T09:00:01.5+00:00"),
            _row("user", "c", created_at="2026-12-01T09:00:02"),
            _row("user", "d", created_at="not a time"),
        ])
        times = [m.get("created_at") for m in _export(tmp_path, rows).data["messages"]]
        assert times == ["2026-12-01T09:00:00Z", "2026-12-01T09:00:01.5+00:00", "2026-12-01T09:00:02Z", None]

    def test_a_lone_surrogate_becomes_the_replacement_character(self, tmp_path):
        export = _export(tmp_path, _rows([_row("assistant", blocks=[{"type": "text", "content": "a\ud800b"}])]))
        assert export.data["messages"][0]["blocks"][0]["content"] == "a�b"
        export.block.encode("utf-8")


# --------------------------------------------------------------------------- #
#  Names                                                                       #
# --------------------------------------------------------------------------- #


class TestNames:
    def test_keys_in_the_order_of_the_first_message_and_no_actor_for_the_agent(self, tmp_path):
        system = {"id": "sys", "kind": "system", "display_name": None, "username": None}
        rows = _rows([
            _row("user", "one", actor_id=BOB.actor_id),
            _row("assistant", blocks=[{"type": "text", "content": "x"}]),
            _row("user", "two", actor_id=ALICE.actor_id),
            _row("user", "three", actor_id=BOB.actor_id),
            _row("user", "four", actor_id="sys"),
            _row("user", "five"),
        ], actors={
            BOB.actor_id: {"id": BOB.actor_id, "kind": "human", "display_name": " Bob ", "username": "bob"},
            ALICE.actor_id: {"id": ALICE.actor_id, "kind": "human", "display_name": None, "username": "alice"},
            "sys": system,
        })
        export = _export(tmp_path, rows)
        assert export.data["actors"] == {"p1": "Bob", "p2": "alice", "p3": "Nerve"}
        assert [m.get("actor") for m in export.data["messages"]] == ["p1", None, "p2", "p1", "p3", None]
        assert export.names == ["Bob", "alice"]
        for actor_id in (ALICE.actor_id, BOB.actor_id):
            assert actor_id not in _all_output(export)

    def test_the_name_of_an_actor(self):
        assert actor_name({"kind": "system", "display_name": "Ops agent"}) == "Ops agent"
        assert actor_name({"kind": "system", "display_name": None}) == "Nerve"
        assert actor_name({"kind": "human", "display_name": "", "username": ""}) == "Unknown"
        assert actor_name(None) == "Unknown"

    def test_the_agent_and_the_person_who_shares(self, tmp_path):
        workspace = tmp_path / "ws"
        workspace.mkdir()
        (workspace / "IDENTITY.md").write_text("# Identity\n\n- **Name:** Atlas\n")
        rows = _rows([_row("user", "hi")], actors={
            ALICE.actor_id: {"id": ALICE.actor_id, "kind": "human", "display_name": "Alice"},
        })
        data = _export(tmp_path, rows, workspace=workspace, shared_by=ALICE.actor_id).data
        assert (data["agent"], data["sharedBy"], data["sharedAt"]) == ("Atlas", "Alice", "2026-12-09T12:00:00Z")
        assert _export(tmp_path, _rows([_row("user", "hi")]), workspace=tmp_path / "ws2").data["agent"] == "Nerve"


# --------------------------------------------------------------------------- #
#  The fence scanner                                                           #
# --------------------------------------------------------------------------- #


def _fences(text: str) -> list[tuple[str, str]]:
    return [(f.kind, f.source) for f in scan_fences(text)]


class TestTheFenceScanner:
    @pytest.mark.parametrize("text,expected", [
        ("Text\n```mermaid\ngraph TD; A-->B\n```\nafter", [("mermaid", "graph TD; A-->B")]),
        ("~~~svg\n<svg/>\n~~~", [("svg", "<svg/>")]),
        ("````vega\n{}\n```\n{}\n`````\nafter", [("vega", "{}\n```\n{}")]),
        ("  ```mermaid\n  graph\n   x\n y\n  ```", [("mermaid", "graph\n x\ny")]),
        ("```mermaid\ngraph\n\n", [("mermaid", "graph\n")]),
        ("```mermaid", [("mermaid", "")]),
        ("```mermaid\nA\n\n```", [("mermaid", "A\n")]),
        ("```vegalite extra words\n{}\n```", [("vega-lite", "{}")]),
        ("```Vega-Lite\n{}\n```", [("vega-lite", "{}")]),
        ("```vega\\-lite\n{}\n```", [("vega-lite", "{}")]),
        ("```widget\n<b>x</b>\n```", [("widget", "<b>x</b>")]),
        ("```mermaid\r\nA\r\nB\r\n```\r\n", [("mermaid", "A\r\nB")]),
        ("```python\nprint(1)\n```\n```svg\n<svg/>\n```", [("svg", "<svg/>")]),
        # Not a fence: a backtick in the info string, four spaces of indent.
        ("```mer`maid\nA\n```", []),
        ("    ```mermaid\n    A\n    ```", []),
        # A fence inside another fence is its text.
        ("````md\n```mermaid\nA\n```\n````", []),
    ])
    def test_fences_at_the_top_level(self, text, expected):
        assert _fences(text) == expected

    @pytest.mark.parametrize("text,expected", [
        ("- item\n  ```mermaid\n  A\n  ```\n\nafter\n```svg\n<svg/>\n```", [("svg", "<svg/>")]),
        ("1. item\n   ```mermaid\n   A\n   ```\n", []),
        ("* a\n\n  ```mermaid\n  A\n  ```", []),
        ("> ```mermaid\n> A\n> ```\n\n```vega\n{}\n```", [("vega", "{}")]),
        ("> quote\nlazy line\n```mermaid\nA\n```", [("mermaid", "A")]),
        ("- item\nlazy\n```mermaid\nA\n```", [("mermaid", "A")]),
        # The list ends at a line with less indent: the fence after it is at the top level.
        ("- item\n\n```mermaid\nA\n```", [("mermaid", "A")]),
        # A fence that a list item opens ends with the item.
        ("- ```mermaid\n  A\n```svg\n<svg/>\n```", [("svg", "<svg/>")]),
    ])
    def test_fences_in_lists_and_quotes_are_skipped(self, text, expected):
        assert _fences(text) == expected

    def test_a_source_longer_than_the_chat_draws_has_no_picture(self, tmp_path):
        long_source = "x" * MAX_RICH_SOURCE_CHARS
        rows = _rows([_row("assistant", blocks=[{"type": "text", "content": (
            f"```mermaid\n{long_source}\n```\n```mermaid\n{long_source}y\n```\n"
            # Two UTF-16 code units each: above the limit in the browser.
            f"```svg\n{chr(0x1F600) * (MAX_RICH_SOURCE_CHARS // 2 + 1)}\n```"
        )}])])
        export = _export(tmp_path, rows)
        assert [f.source for f in export.pictures] == [long_source]

    def test_only_assistant_texts_have_pictures_and_widgets_are_counted(self, tmp_path):
        rows = _rows([
            _row("user", "```mermaid\nA\n```"),
            _row("assistant", blocks=[{"type": "text", "content": "```mermaid\nB\n```\n```widget\nw\n```"}]),
            _row("assistant", blocks=[{"type": "text", "content": "```mermaid\nB\n```"}]),
        ])
        export = _export(tmp_path, rows)
        assert export.pictures == [Fence("mermaid", "B")]
        assert export.left_out["widgets"] == 1


# --------------------------------------------------------------------------- #
#  Image files                                                                 #
# --------------------------------------------------------------------------- #

PNG = b"\x89PNG\r\n\x1a\n" + b"\x00" * 16


class Workspace:
    def __init__(self, tmp_path: Path) -> None:
        self.root = tmp_path / "ws"
        self.root.mkdir()
        self.uploads: dict[str, dict] = {}

    def upload(self, file_id: str, filename: str, data: bytes = PNG, session_id: str = SID) -> dict:
        folder = self.root / ".uploads" / session_id
        folder.mkdir(parents=True, exist_ok=True)
        path = folder / f"{file_id}_{filename}"
        path.write_bytes(data)
        record = {"id": file_id, "session_id": session_id, "filename": filename, "disk_path": str(path)}
        self.uploads[file_id] = record
        return record

    def write(self, rel: str, data: bytes = PNG) -> Path:
        path = self.root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        return path


def _image(file_id: str, filename: str) -> dict:
    return {"type": "image", "url": f"/api/files/uploads/{file_id}", "filename": filename, "media_type": "image/png"}


def _send(path: str) -> dict:
    return {"type": "tool_call", "tool": "mcp__nerve__send_file", "tool_use_id": "toolu_send",
            "input": {"file_path": path}, "result": "Sent file: x (1 bytes)"}


class TestImages:
    def test_uploads_and_sent_images_are_copied_each_file_once(self, tmp_path):
        ws = Workspace(tmp_path)
        ws.upload("u1", "shot.png", PNG + b"1")
        ws.write("charts/q3.webp", b"RIFF-webp")
        rows = _rows([
            _row("user", "see", [_image("u1", "shot.png"), _image("u1", "shot.png")]),
            _row("assistant", blocks=[_send(str(ws.root / "charts/q3.webp")), _send("charts/q3.webp")]),
        ], uploads=ws.uploads)
        target = tmp_path / "out"
        target.mkdir()
        export = _export(tmp_path, rows, workspace=ws.root, images_to=target)
        user, assistant = export.data["messages"]
        assert user["blocks"][1:] == [
            {"type": "image", "url": "images/1.png", "filename": "shot.png", "media_type": "image/png"},
            {"type": "image", "url": "images/1.png", "filename": "shot.png", "media_type": "image/png"},
        ]
        assert assistant["blocks"] == [
            {"type": "image", "url": "images/2.webp", "filename": "q3.webp", "media_type": "image/webp"},
            {"type": "image", "url": "images/2.webp", "filename": "q3.webp", "media_type": "image/webp"},
        ]
        assert (target / "1.png").read_bytes() == PNG + b"1"
        assert (target / "2.webp").read_bytes() == b"RIFF-webp"
        assert sorted(p.name for p in target.iterdir()) == ["1.png", "2.webp"]
        assert export.counts["images"] == 4 and export.left_out["images"] == 0

    def _notes(self, tmp_path, ws: Workspace, blocks: list, role: str = "assistant") -> list:
        rows = _rows([_row(role, "", blocks)], uploads=ws.uploads)
        target = tmp_path / "out"
        target.mkdir(exist_ok=True)
        export = _export(tmp_path, rows, workspace=ws.root, images_to=target)
        assert list(target.iterdir()) == []
        return [(b["type"], b.get("note")) for b in export.data["messages"][0]["blocks"] if b["type"] != "text"]

    def test_missing_files(self, tmp_path):
        ws = Workspace(tmp_path)
        gone = ws.upload("u1", "gone.png")
        Path(gone["disk_path"]).unlink()
        assert self._notes(tmp_path, ws, [
            _image("u1", "gone.png"), _image("no-such-id", "x.png"), _send("nothing/here.png"),
            {"type": "image", "url": "data:image/png;base64,AAAA", "filename": "inline.png"},
        ]) == [("file", "missing")] * 4

    def test_files_outside_the_workspace_or_of_another_session(self, tmp_path):
        ws = Workspace(tmp_path)
        outside = tmp_path / "secret.png"
        outside.write_bytes(PNG)
        ws.upload("o1", "theirs.png", session_id=OTHER)
        ws.uploads["o2"] = {"id": "o2", "session_id": SID, "filename": "x.png", "disk_path": str(outside)}
        ws.write("elsewhere/y.png")
        ws.uploads["o3"] = {"id": "o3", "session_id": SID, "filename": "y.png",
                            "disk_path": str(ws.root / "elsewhere/y.png")}
        assert self._notes(tmp_path, ws, [
            _send(str(outside)), _send("../secret.png"), _image("o1", "theirs.png"), _image("o2", "x.png"),
            _image("o3", "y.png"),
        ]) == [("file", "outside")] * 5

    def test_a_link_on_the_way_is_outside(self, tmp_path):
        ws = Workspace(tmp_path)
        real = ws.write("real/a.png")
        os.symlink(real, ws.root / "link.png")
        os.symlink(real.parent, ws.root / "dir-link")
        record = ws.upload("u1", "b.png")
        uploads = ws.root / ".uploads"
        moved = tmp_path / "moved-uploads"
        uploads.rename(moved)
        os.symlink(moved, uploads)
        assert self._notes(tmp_path, ws, [
            _send("link.png"), _send("dir-link/a.png"), _image("u1", record["filename"]),
        ]) == [("file", "outside")] * 3

    def test_a_file_that_is_not_an_image_by_its_name_is_not_included(self, tmp_path):
        ws = Workspace(tmp_path)
        ws.upload("u1", "paste", PNG)
        ws.write("dir.png/inner.txt")
        assert self._notes(tmp_path, ws, [_image("u1", "paste"), _send("dir.png")]) == [
            ("file", "not_included"), ("file", "missing"),
        ]

    def test_a_sent_image_is_the_copy_that_send_file_kept(self, tmp_path):
        ws = Workspace(tmp_path)
        ws.upload("0123456789abcdef", "q3.png", PNG + b"as-sent")
        ws.upload("fedcba9876543210", "q3.png", PNG + b"theirs", session_id=OTHER)
        ws.write("charts/q3.png", PNG + b"changed later")
        kept = dict(_send("charts/q3.png"), result="Sent file: q3.png (31 bytes). The chat keeps copy 0123456789abcdef.")
        theirs = dict(_send("charts/q3.png"), result="Sent file: q3.png (30 bytes). The chat keeps copy fedcba9876543210.")
        rows = _rows([_row("assistant", blocks=[kept, _send("charts/q3.png"), theirs])], uploads=ws.uploads)
        target = tmp_path / "out"
        target.mkdir()
        export = _export(tmp_path, rows, workspace=ws.root, images_to=target)
        assert [(b["type"], b.get("url"), b.get("note")) for b in export.data["messages"][0]["blocks"]] == [
            ("image", "images/1.png", None), ("image", "images/2.png", None), ("file", "", "outside"),
        ]
        assert (target / "1.png").read_bytes() == PNG + b"as-sent"
        assert (target / "2.png").read_bytes() == PNG + b"changed later"

    def test_a_sent_image_that_files_exclude_hides_is_outside(self, tmp_path):
        from nerve.config import FilesConfig

        ws = Workspace(tmp_path)
        for rel in ("private/plan.png", "node_modules/pkg/logo.png", "draft.secret.png", "shown/ok.png"):
            ws.write(rel)
        ws.upload("u1", "draft.secret.png")
        patterns = FilesConfig(exclude=["private", "*.secret.png"]).patterns
        rows = _rows([_row("assistant", blocks=[
            _send("private/plan.png"), _send(str(ws.root / "node_modules/pkg/logo.png")),
            _send("draft.secret.png"), _send("shown/ok.png"), _image("u1", "draft.secret.png"),
        ])], uploads=ws.uploads)
        export = _export(tmp_path, rows, workspace=ws.root, exclude=patterns)
        assert [(b["type"], b.get("note")) for b in export.data["messages"][0]["blocks"]] == [
            ("file", "outside"), ("file", "outside"), ("file", "outside"), ("image", None),
            # The route of the uploads does not apply files.exclude.
            ("image", None),
        ]


# --------------------------------------------------------------------------- #
#  Credentials                                                                 #
# --------------------------------------------------------------------------- #

# Invented values of the shape of each kind, built so that no scanner of a
# repository takes them for real credentials.
TOKENS = {
    "github_token": ["ghp_" + "A1b2C3d4" * 5, "github_pat_" + "11AB22CD33" * 3, "gho_" + "x" * 30, "ghs_" + "Z9" * 12],
    "aws_access_key": ["AKIA" + "ABCDEFGH12345678", "ASIA" + "ZZZZYYYY00001111"],
    "anthropic_key": ["sk-ant-" + "api03-" + "abcDEF123_-" * 3],
    "openai_key": ["sk-" + "abc123DEF456ghi789JKL0", "sk-proj-" + "Abc_def-123456"],
    "slack_token": ["xoxb-" + "1234567890-abcdef", "xoxp-" + "9876543210-ZZZZ"],
    "private_key": ["-----BEGIN " + "PRIVATE KEY-----", "-----BEGIN " + "OPENSSH PRIVATE KEY-----"],
    "jwt": ["eyJ" + "hbGciOiJIUzI1NiJ9" + "." + "eyJzdWIiOiIxIn0" + "." + "c2lnbmF0dXJlX3g"],
}


class TestTheCredentialScan:
    @pytest.mark.parametrize("kind", sorted(TOKENS))
    def test_each_kind_is_counted(self, kind):
        values = TOKENS[kind]
        warnings = scan_tokens([f"before {value} after" for value in values])
        assert warnings == [{"kind": kind, "label": dict((k, l) for k, l, _ in share_mod.TOKEN_KINDS)[kind],
                             "count": len(values)}]

    def test_words_that_only_look_alike_are_not_counted(self):
        assert scan_tokens([
            "the prefix sk-ant- starts a key", "risk-" + "a" * 30, "ghp_short", "AKIA1234", "xoxb-1",
            "-----BEGIN PUBLIC KEY-----", "eyJ.x.y", "mask-" + "abc123DEF456ghi789JKL0",
        ]) == []

    def test_the_answer_has_counts_and_no_value(self, tmp_path):
        everything = " ".join(v for values in TOKENS.values() for v in values)
        rows = _rows([
            _row("user", everything, [_image("u1", f"{TOKENS['aws_access_key'][0]}.png")]),
            _row("assistant", blocks=[{"type": "text", "content": "ok " + TOKENS["github_token"][0]}]),
        ])
        export = _export(tmp_path, rows, title="Deck " + TOKENS["slack_token"][0])
        warnings = scan_tokens(share_texts(export.data))
        by_kind = {w["kind"]: w["count"] for w in warnings}
        assert by_kind["github_token"] == len(TOKENS["github_token"]) + 1
        assert by_kind["aws_access_key"] == len(TOKENS["aws_access_key"]) + 1
        assert by_kind["slack_token"] == len(TOKENS["slack_token"]) + 1
        text = json.dumps(warnings)
        for values in TOKENS.values():
            for value in values:
                assert value not in text


# --------------------------------------------------------------------------- #
#  Limits, titles, pictures                                                    #
# --------------------------------------------------------------------------- #


class TestLimits:
    def test_the_data_limit(self, tmp_path, monkeypatch):
        rows = _rows([_row("assistant", blocks=[{"type": "text", "content": "x" * 5000}])])
        size = len(_export(tmp_path, rows).block.encode())
        monkeypatch.setattr(share_mod, "MAX_CHAT_DATA_BYTES", size - 1)
        with pytest.raises(ShareError) as caught:
            _export(tmp_path, rows)
        assert (caught.value.code, caught.value.status) == ("too_large", 422)
        assert "Share one answer instead" in caught.value.message
        monkeypatch.setattr(share_mod, "MAX_CHAT_DATA_BYTES", size)
        _export(tmp_path, rows)

    def test_the_image_limit_counts_each_image_of_a_message(self, tmp_path, monkeypatch):
        ws = Workspace(tmp_path)
        ws.upload("u1", "same.png")
        monkeypatch.setattr(share_mod, "MAX_SHARE_IMAGES", 2)
        two = _rows([_row("user", "", [_image("u1", "same.png")] * 2)], uploads=ws.uploads)
        assert _export(tmp_path, two, workspace=ws.root).counts["images"] == 2
        three = _rows([_row("user", "", [_image("u1", "same.png")] * 3)], uploads=ws.uploads)
        with pytest.raises(ShareError) as caught:
            _export(tmp_path, three, workspace=ws.root)
        assert (caught.value.code, caught.value.status) == ("too_large", 422)
        assert "more than 2 images" in caught.value.message
        # A block without a file is a file line, not an image.
        gone = _rows([_row("user", "", [_image("u1", "same.png")] * 2 + [_image("gone", "x.png")])], uploads=ws.uploads)
        assert _export(tmp_path, gone, workspace=ws.root).left_out["images"] == 1

    def test_the_image_limit(self, tmp_path, monkeypatch):
        ws = Workspace(tmp_path)
        for n in range(3):
            ws.upload(f"u{n}", f"{n}.png")
        rows = _rows([_row("user", "", [_image(f"u{n}", f"{n}.png") for n in range(3)])], uploads=ws.uploads)
        monkeypatch.setattr(share_mod, "MAX_SHARE_IMAGES", 2)
        with pytest.raises(ShareError) as caught:
            _export(tmp_path, rows, workspace=ws.root)
        assert caught.value.code == "too_large" and "more than 2 images" in caught.value.message

    def test_the_image_bytes_limit_is_checked_before_any_copy(self, tmp_path, monkeypatch):
        ws = Workspace(tmp_path)
        ws.upload("u1", "a.png", b"x" * (600 * 1024))
        ws.write("b.png", b"y" * (600 * 1024))
        rows = _rows([_row("assistant", blocks=[_image("u1", "a.png"), _image("u1", "a.png"), _send("b.png")])],
                     uploads=ws.uploads)
        target = tmp_path / "out"
        target.mkdir()
        monkeypatch.setattr(share_mod, "MAX_SHARE_IMAGE_BYTES", 1 * 1024 * 1024)
        with pytest.raises(ShareError) as caught:
            _export(tmp_path, rows, workspace=ws.root, images_to=target)
        assert (caught.value.code, caught.value.status) == ("too_large", 422)
        assert caught.value.message == (
            "The chat has more than 1 MiB of images. A share holds at most that. Share one answer instead."
        )
        assert list(target.iterdir()) == []
        # The same file counts once.
        monkeypatch.setattr(share_mod, "MAX_SHARE_IMAGE_BYTES", 2 * 600 * 1024)
        assert _export(tmp_path, rows, workspace=ws.root, images_to=target).counts["images"] == 3

    def test_the_image_bytes_limit_counts_the_bytes_that_the_copy_reads(self, tmp_path, monkeypatch):
        ws = Workspace(tmp_path)
        ws.upload("u1", "a.png", b"x" * (400 * 1024))
        ws.write("b.png", b"y" * (400 * 1024))
        rows = _rows([_row("assistant", blocks=[_image("u1", "a.png"), _send("b.png")])], uploads=ws.uploads)
        monkeypatch.setattr(share_mod, "MAX_SHARE_IMAGE_BYTES", 1 * 1024 * 1024)
        copy = share_mod._Files.copy
        reads: list[int] = []

        def grow_then_copy(files, image, target, budget):
            # The file grows after its size was checked: 800 KiB then, 1.6 MiB now.
            source = Path(files.workspace_real, *image.parts)
            with source.open("ab") as handle:
                handle.write(b"z" * (400 * 1024))
            reads.append(budget)
            return copy(files, image, target, budget)

        monkeypatch.setattr(share_mod._Files, "copy", grow_then_copy)
        target = tmp_path / "out"
        target.mkdir()
        with pytest.raises(ShareError) as caught:
            _export(tmp_path, rows, workspace=ws.root, images_to=target)
        assert (caught.value.code, caught.value.status) == ("too_large", 422)
        assert caught.value.message == (
            "The chat has more than 1 MiB of images. A share holds at most that. Share one answer instead."
        )
        # The second copy may take what the first one left, and stops there.
        assert reads == [1024 * 1024, 1024 * 1024 - 800 * 1024]
        assert [p.name for p in target.iterdir()] == ["1.png"]

    def test_the_limits_of_the_format(self):
        mib = 1024 * 1024
        assert (share_mod.MAX_CHAT_DATA_BYTES, share_mod.MAX_SHARE_IMAGES, share_mod.MAX_SHARE_PICTURES) == (
            20 * mib, 500, 200,
        )
        assert (share_mod.MAX_PICTURE_BYTES, share_mod.MAX_SHARE_PICTURE_TOTAL_BYTES) == (2 * mib, 32 * mib)
        assert (share_mod.MAX_SHARE_BODY_BYTES, share_mod.MAX_SHARE_IMAGE_BYTES) == (33 * mib, 200 * mib)

    def test_the_page_checks_the_same_limits(self):
        chat_data = (REPO / "web" / "src" / "kit" / "chatData.ts").read_text()
        kinds = (REPO / "web" / "src" / "components" / "Chat" / "rich" / "kinds.ts").read_text()
        assert "export const MAX_CHAT_DATA_BYTES = 20 * 1024 * 1024;" in chat_data
        assert f"export const MAX_SHARE_IMAGES = {share_mod.MAX_SHARE_IMAGES};" in chat_data
        assert f"export const MAX_SHARE_PICTURES = {share_mod.MAX_SHARE_PICTURES};" in chat_data
        assert f"export const CHAT_BLOCK_ID = '{CHAT_BLOCK_ID}';" in chat_data
        assert f"export const MAX_RICH_SOURCE_CHARS = {share_mod.MAX_RICH_SOURCE_CHARS:_};" in kinds

    def test_the_pictures_together_have_a_limit(self, monkeypatch):
        monkeypatch.setattr(share_mod, "MAX_SHARE_PICTURE_TOTAL_BYTES", 11)
        share_mod.check_picture_total([SimpleNamespace(svg="<svg/>"), SimpleNamespace(svg="<svg>")])
        with pytest.raises(ShareError) as caught:
            share_mod.check_picture_total([SimpleNamespace(svg="<svg/>"), SimpleNamespace(svg="<svg/>")])
        assert (caught.value.code, caught.value.status) == ("too_large", 422)

    def test_the_picture_limit_of_one_answer(self, tmp_path, monkeypatch):
        text = "\n".join(f"```mermaid\nA{n}\n```" for n in range(3))
        rows = _rows([_row("assistant", blocks=[{"type": "text", "content": text}])], scope="answer")
        monkeypatch.setattr(share_mod, "MAX_SHARE_PICTURES", 2)
        with pytest.raises(ShareError) as caught:
            _export(tmp_path, rows)
        assert caught.value.message == "This answer has more than 2 diagrams and charts. A share holds at most that."

    @pytest.mark.parametrize("title", ["", "   ", "x" * 201, "a\nb", "tab\there", "bell\x07"])
    def test_a_title_that_is_not_valid(self, title):
        with pytest.raises(ShareError) as caught:
            check_title(title)
        assert (caught.value.code, caught.value.status) == ("invalid_arguments", 400)

    def test_the_default_title(self):
        assert default_title({"title": " Q3 planning "}, []) == "Q3 planning"
        messages = messages_of([_row("user", "please   draw the\nquarterly chart for the board and the team today now")])
        assert default_title({"title": ""}, messages) == "please draw the quarterly chart for the board"
        assert default_title({"title": None}, []) == "Shared chat"
        assert len(default_title({"title": "t" * 300}, [])) == 200

    @pytest.mark.parametrize("svg,kept", [
        ("<svg xmlns='http://www.w3.org/2000/svg'/>", True),
        ("  \n<?xml version='1.0'?>\n<svg>", True),
        ("<svg\n>", True),
        ("<svgx/>", False),
        ("<html><svg/></html>", False),
        ("<?xml version='1.0'<svg/>", False),
        ("<!-- c --><svg/>", False),
        ("<svg>" + "x" * MAX_PICTURE_BYTES, False),
        ("<svg>\ud800", False),
        (None, False),
    ])
    def test_a_picture_must_be_svg_and_small(self, svg, kept):
        assert (picture_bytes(svg) is not None) is kept

    def test_a_picture_is_kept_only_for_a_fence_of_the_export(self):
        fences = [Fence("mermaid", "A"), Fence("vega-lite", "{}")]
        sent = [
            SimpleNamespace(kind="mermaid", source="A", svg="<svg>first</svg>"),
            SimpleNamespace(kind="mermaid", source="A", svg="<svg>second</svg>"),
            SimpleNamespace(kind="mermaid", source="B", svg="<svg/>"),
            SimpleNamespace(kind="vegalite", source="{}", svg="<svg/>"),
            SimpleNamespace(kind="vega-lite", source="{}", svg="<div/>"),
        ]
        assert accepted_pictures(sent, fences) == {Fence("mermaid", "A"): b"<svg>first</svg>"}


# --------------------------------------------------------------------------- #
#  chat.md and the bundle                                                      #
# --------------------------------------------------------------------------- #


def _sample(tmp_path) -> tuple[ChatRows, Workspace]:
    ws = Workspace(tmp_path)
    ws.upload("u1", "shot.png")
    rows = _rows([
        _row("user", "Draw *the* chart </script><!-- x", [_image("u1", "shot.png"),
             {"type": "file", "url": "/api/files/uploads/f", "filename": "notes_v2.pdf"}],
             actor_id=ALICE.actor_id, created_at="2026-12-01 09:00:00"),
        _row("assistant", blocks=[
            {"type": "wakeup"},
            {"type": "tool_call", "tool": "Bash", "input": {}, "result": "x"},
            {"type": "tool_call", "tool": "mcp__nerve__notify", "input": {}, "result": "x"},
            {"type": "tool_call", "tool": "Bash", "input": {}, "result": "x"},
            {"type": "text", "content": "Here:\n\n```mermaid\ngraph TD; A-->B\n```\n\n```widget\n<b>w</b>\n```"},
            {"type": "tool_call", "tool": "mcp__nerve__publish_artifact", "input": {}, "result": PUBLISHED_TEXT},
        ], created_at="2026-12-01 09:01:00"),
    ], actors={ALICE.actor_id: {"id": ALICE.actor_id, "kind": "human", "display_name": "Alice"}}, uploads=ws.uploads)
    return rows, ws


class TestTheMarkdownFile:
    def test_chat_md(self, tmp_path):
        rows, ws = _sample(tmp_path)
        export = _export(tmp_path, rows, workspace=ws.root, shared_by=ALICE.actor_id)
        assert chat_markdown(export.data) == "\n".join([
            "# Q3 planning",
            "",
            "_Shared by Alice on 2026-12-09. Agent: Nerve._",
            "",
            "**Alice** · 2026-12-01 09:00 UTC",
            "",
            "Draw *the* chart </script><!-- x",
            "",
            "![shot.png](images/1.png)",
            "",
            "_File not included: notes\\_v2.pdf_",
            "",
            "**Nerve** · 2026-12-01 09:01 UTC",
            "",
            "_Scheduled wakeup_",
            "",
            "_Tools: Bash, notify_",
            "",
            "Here:\n\n```mermaid\ngraph TD; A-->B\n```\n\n```widget\n<b>w</b>\n```",
            "",
            'Published "Q3 review" as version 2. Viewer address: '
            "<https://artifacts.example.test/t/x/a/7d1c2b3a-4e5f-4a6b-8c7d-9e0f1a2b3c4d>",
            "",
            "_Not in this share: 1 file, 1 widget._",
            "",
        ])


class TestTheBundle:
    def _bundle(self, tmp_path):
        rows, ws = _sample(tmp_path)
        folder = tmp_path / "stage"
        bundle = folder / "bundle"
        (bundle / "images").mkdir(parents=True)
        accepted = {Fence("mermaid", "graph TD; A-->B"): b"<svg xmlns='http://www.w3.org/2000/svg'/>"}
        export = _export(tmp_path, rows, workspace=ws.root, accepted=accepted, images_to=bundle / "images")
        write_bundle(bundle, export, accepted)
        kit = tmp_path / "kit"
        kit.mkdir()
        for name in KIT_FILES:
            (kit / name).write_text(f"/* {name} */")
        return folder, export, kit

    def test_the_entry_page_names_both_kit_files_in_its_head(self, tmp_path):
        folder, export, _ = self._bundle(tmp_path)
        page = (folder / "bundle" / "index.html").read_bytes()
        assert kit_names(page[:KIT_SCAN_BYTES]) == {"chat.css", "chat.js"}
        head = page.split(b"</head>")[0]
        assert b'<link rel="stylesheet" href="nerve-kit/chat.css">' in head
        assert b'<script src="nerve-kit/chat.js" defer></script>' in head
        assert page.index(b"</head>") < page.index(CHAT_BLOCK_ID.encode()) < page.index(b'<main id="nerve-kit-page">')

    def test_the_data_block_reads_back_as_the_data(self, tmp_path):
        folder, export, _ = self._bundle(tmp_path)
        page = (folder / "bundle" / "index.html").read_text()
        start = page.index(f'<script type="application/json" id="{CHAT_BLOCK_ID}">') + len(
            f'<script type="application/json" id="{CHAT_BLOCK_ID}">'
        )
        text = page[start:page.index("</script>", start)]
        assert "</" not in text and "<!" not in text
        assert json.loads(text) == export.data

    def test_describe_bundle_takes_it_with_the_kit(self, tmp_path):
        folder, export, kit = self._bundle(tmp_path)
        bundle = describe_bundle(folder, "bundle", kit_dir=kit)
        assert [f.path for f in bundle.files] == [
            "chat.md", "images/1.png", "index.html", "nerve-kit/chat.css", "nerve-kit/chat.js", "pictures/1.svg",
        ]
        assert bundle.entry == "index.html"
        assert read_bundle_file(bundle, "pictures/1.svg") == b"<svg xmlns='http://www.w3.org/2000/svg'/>"
        assert read_bundle_file(bundle, "images/1.png") == PNG
        assert export.data["pictures"] == [
            {"kind": "mermaid", "source": "graph TD; A-->B", "src": "pictures/1.svg"},
        ]


class TestStagingFolders:
    def test_only_old_staging_folders_go(self, tmp_path):
        root = tmp_path / "chat-shares"
        root.mkdir()
        outside = tmp_path / "keep"
        outside.mkdir()
        (outside / "file.txt").write_text("kept")
        names = {
            "old": "0b9d6c1e-5c3f-4e43-9f0a-1d2c3b4a5f60",
            "new": "1c0e7d2f-6d4a-4f54-8a1b-2e3d4c5b6a71",
            "upper": "2D1F8E3A-7E5B-4A65-9B2C-3F4E5D6C7B82",
            "link": "3e2a9f4b-8f6c-4b76-8c3d-4a5f6e7d8c93",
            "file": "4f3b0a5c-9a7d-4c87-9d4e-5b6a7f8e9da4",
        }
        for key in ("old", "new", "upper"):
            (root / names[key] / "bundle").mkdir(parents=True)
        os.symlink(outside / "file.txt", root / names["old"] / "bundle" / "link.txt")
        os.symlink(outside, root / names["link"])
        (root / names["file"]).write_text("x")
        (root / "not-a-uuid").mkdir()
        now = 1_800_000_000.0
        old = now - share_mod.STALE_STAGING_SECONDS - 1
        for path in (names["old"], names["upper"], names["link"], names["file"], "not-a-uuid"):
            os.utime(root / path, (old, old), follow_symlinks=False)
        os.utime(root / names["new"], (now - 60, now - 60))
        assert share_mod.remove_stale_staging(root, now=now) == 1
        assert sorted(p.name for p in root.iterdir()) == sorted(
            [names["new"], names["upper"], names["link"], names["file"], "not-a-uuid"],
        )
        assert (outside / "file.txt").read_text() == "kept"
        assert share_mod.remove_stale_staging(tmp_path / "no-such-folder", now=now) == 0

    def test_the_folder_of_a_running_share_stays(self, tmp_path, monkeypatch):
        root = tmp_path / "chat-shares"
        active = root / "5a4c1b6d-0b8e-4d98-8e5f-6c7b8a9f0eb5"
        (active / "bundle").mkdir(parents=True)
        old = 1_800_000_000.0 - share_mod.STALE_STAGING_SECONDS - 1
        os.utime(active, (old, old))
        monkeypatch.setattr(share_mod, "_ACTIVE_STAGING", {active.name})
        assert share_mod.remove_stale_staging(root, now=1_800_000_000.0) == 0
        assert active.is_dir()
        share_mod._ACTIVE_STAGING.discard(active.name)
        assert share_mod.remove_stale_staging(root, now=1_800_000_000.0) == 1


# --------------------------------------------------------------------------- #
#  The records and the reads of the database                                   #
# --------------------------------------------------------------------------- #


@pytest_asyncio.fixture
async def chats(db):
    await ensure_actor_row(db, ALICE, BOB)
    await db.create_session(SID, title="Q3 planning", source="web", actor=None)
    await db.create_session(OTHER, source="web", actor=None)
    return db


async def _add(db, session_id: str, role: str, content: str = "", blocks=None, actor=None, created_at=None) -> int:
    return await db.add_message(session_id, role, content, blocks=blocks, actor=actor, created_at=created_at,
                                thinking="SECRET-THINKING")


@pytest.mark.asyncio
class TestTheStore:
    async def test_the_migration_makes_the_table_and_can_run_again(self, tmp_path):
        import aiosqlite

        from nerve.db.migrations import v078_chat_shares

        async with aiosqlite.connect(tmp_path / "raw.db") as conn:
            await conn.execute("CREATE TABLE sessions (id TEXT PRIMARY KEY)")
            await conn.execute("CREATE TABLE actor_refs (id TEXT PRIMARY KEY)")
            await v078_chat_shares.up(conn)
            await v078_chat_shares.up(conn)
            async with conn.execute("PRAGMA table_info(chat_shares)") as cursor:
                columns = {row[1]: bool(row[3]) for row in await cursor.fetchall()}
        assert columns == {
            "session_id": True, "message_id": False, "artifact_id": True, "version": True, "viewer_url": True,
            "title": True, "shared_by": False, "created_at": True, "updated_at": True,
        }

    async def _save(self, db, message_id=None, artifact="a1", version=1, session_id=SID):
        return await db.save_chat_share(
            session_id, message_id, artifact_id=artifact, version=version,
            viewer_url=f"{VIEWER}/a/{artifact}", title="T", shared_by=ALICE.actor_id,
        )

    async def test_one_record_for_each_chat_and_answer(self, chats):
        assert await self._save(chats) and await self._save(chats, 7, "a2")
        first = await chats.get_chat_share(SID, None)
        assert await self._save(chats, None, "a1", 2)
        again = await chats.get_chat_share(SID, None)
        assert (again["version"], again["created_at"]) == (2, first["created_at"])
        assert [(s["message_id"], s["artifact_id"]) for s in await chats.list_chat_shares(SID)] == [
            (None, "a1"), (7, "a2"),
        ]
        # Another artifact takes the place of the record.
        assert await self._save(chats, None, "a3", 1)
        assert [(s["message_id"], s["artifact_id"]) for s in await chats.list_chat_shares(SID)] == [
            (None, "a3"), (7, "a2"),
        ]
        with pytest.raises(Exception):
            await chats._write(
                "INSERT INTO chat_shares (session_id, message_id, artifact_id, version, viewer_url, title,"
                " created_at, updated_at) VALUES (?, NULL, 'x', 1, 'u', 't', 'now', 'now')", (SID,),
            )

    async def test_no_record_for_a_session_that_does_not_exist(self, chats):
        assert not await self._save(chats, session_id="no-such-chat")

    async def test_the_records_go_with_the_session(self, chats):
        await self._save(chats)
        await self._save(chats, session_id=OTHER)
        await chats.delete_session(SID)
        assert await chats.list_chat_shares(SID) == []
        assert len(await chats.list_chat_shares(OTHER)) == 1

    async def test_the_reads_select_no_thinking(self, chats):
        first = await _add(chats, SID, "user", "hi", actor=ALICE)
        rows = await chats.share_message_rows(SID, [first])
        assert set(rows[0]) == {"id", "role", "content", "blocks", "created_at", "actor_id"}

    async def test_the_scope_of_one_answer(self, chats):
        q1 = await _add(chats, SID, "user", "first", actor=ALICE, created_at="2026-12-01 09:00:00")
        a1 = await _add(chats, SID, "assistant", "", [{"type": "text", "content": "one"}],
                        created_at="2026-12-01 09:00:01")
        q2 = await _add(chats, SID, "user", "second", actor=BOB, created_at="2026-12-01 09:00:02")
        a2 = await _add(chats, SID, "assistant", "", [{"type": "text", "content": "two"}],
                        created_at="2026-12-01 09:00:03")
        a3 = await _add(chats, SID, "assistant", "", [{"type": "text", "content": "three"}],
                        created_at="2026-12-01 09:00:04")
        other = await _add(chats, OTHER, "assistant", "", [{"type": "text", "content": "x"}])
        assert await chats.share_answer_ids(SID, a2) == [q2, a2]
        assert await chats.share_answer_ids(SID, a3) == [q2, a3]
        assert await chats.share_answer_ids(SID, a1) == [q1, a1]
        for not_an_answer in (q1, other, 999_999):
            assert await chats.share_answer_ids(SID, not_an_answer) is None
        rows = await read_chat(chats, SID, a2, ALICE.actor_id)
        assert rows.scope == "answer"
        assert [[b.content for b in m.blocks] for m in rows.messages] == [["second"], ["two"]]
        assert set(rows.actors) == {BOB.actor_id, ALICE.actor_id}
        with pytest.raises(ShareError) as caught:
            await read_chat(chats, SID, q1, None)
        assert (caught.value.code, caught.value.status) == ("invalid_scope", 400)
        with pytest.raises(ShareError) as caught:
            await read_chat(chats, "no-such-chat", None, None)
        assert (caught.value.code, caught.value.status) == ("session_not_found", 404)

    async def test_the_whole_chat_in_order_over_several_reads(self, chats, monkeypatch):
        monkeypatch.setattr(share_mod, "_ROW_BATCH", 2)
        for n in range(5):
            await _add(chats, SID, "user", f"m{n}", created_at=f"2026-12-01 09:00:0{4 - n}")
        rows = await read_chat(chats, SID, None, None)
        assert [m.blocks[0].content for m in rows.messages] == ["m4", "m3", "m2", "m1", "m0"]


# --------------------------------------------------------------------------- #
#  The routes                                                                  #
# --------------------------------------------------------------------------- #

ORIGINS = publish_mod.allowed_upload_origins([STORE])


class Api:
    def __init__(self, http, app, db, platform, workspace, kit) -> None:
        self.http, self.app, self.db, self.platform, self.workspace, self.kit = http, app, db, platform, workspace, kit

    def shares(self, session_id: str = SID) -> str:
        return f"/api/sessions/{session_id}/shares"


def _app(monkeypatch, db, workspace: Path, *, mode: str = "external", publish: bool = True):
    import nerve.config as cfgmod
    from nerve.gateway.auth import require_auth
    from nerve.gateway.routes import _deps as deps_module
    from nerve.gateway.routes import register_all_routes

    monkeypatch.setenv(AUTH_MODE_ENV, mode)
    config = NerveConfig.from_dict({
        "workspace": str(workspace), "artifacts": {"publish": publish, "upload_origins": [STORE]},
    })
    monkeypatch.setattr(cfgmod, "_config", config, raising=False)
    servers = [SimpleNamespace(name="nerve-artifacts", url=ARTIFACTS_URL, enabled=True)]
    engine = SimpleNamespace(config=config, current_mcp_servers=lambda: servers)
    monkeypatch.setattr(deps_module, "_deps", deps_module.RouteDeps(engine=engine, db=db))
    app = FastAPI()
    app.include_router(register_all_routes())
    app.dependency_overrides[require_auth] = lambda: ALICE
    return app


@pytest_asyncio.fixture
async def api(chats, tmp_path, monkeypatch):
    from nerve.mcp_gateway import McpGatewayServer

    workspace = tmp_path / "ws"
    workspace.mkdir()
    kit = tmp_path / "kit"
    kit.mkdir()
    for name in KIT_FILES:
        (kit / name).write_text(f"/* {name} */")
    platform = FakePlatform()
    store = FakeStore(platform)
    monkeypatch.setattr(publish_mod, "_gateway_server", lambda url: McpGatewayServer(
        url, transport=httpx.MockTransport(platform),
    ))
    monkeypatch.setattr(publish_mod, "upload_client", lambda: httpx.AsyncClient(
        transport=httpx.MockTransport(store), follow_redirects=False,
    ))
    monkeypatch.setattr("nerve.artifacts.bundle.KIT_DIR", kit)
    app = _app(monkeypatch, chats, workspace)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://nerve-test") as http:
        yield Api(http, app, chats, platform, workspace, kit)


def _uploaded(platform: FakePlatform, version_number: int = 1) -> dict[str, bytes]:
    """The files of a version that the fake store has, by path."""
    version_id, version = next(
        (vid, v) for vid, v in platform.versions.items() if v.number == version_number
    )
    return {path: platform.store.objects[platform._key(version_id, path)] for path in version.files}


def _data_of(page: bytes) -> dict:
    text = page.decode()
    marker = f'id="{CHAT_BLOCK_ID}">'
    start = text.index(marker) + len(marker)
    return json.loads(text[start:text.index("</script>", start)])


@pytest.mark.asyncio
class TestTheRoutes:
    async def _chat(self, api) -> int:
        await _add(api.db, SID, "user", "Draw the chart", actor=ALICE, created_at="2026-12-01 09:00:00")
        return await _add(api.db, SID, "assistant", "", [
            {"type": "text", "content": "```mermaid\ngraph TD; A-->B\n```\n```vega-lite\n{}\n```"},
            {"type": "tool_call", "tool": "Bash", "tool_use_id": "toolu_1", "input": {"command": "SECRET-INPUT"},
             "result": "SECRET-OUTPUT"},
        ], created_at="2026-12-01 09:00:01")

    async def test_prepare(self, api):
        answer = await self._chat(api)
        r = await api.http.post(f"{api.shares()}/prepare", json={"message_id": None})
        assert r.status_code == 200, r.text
        assert r.json() == {
            "title": "Q3 planning",
            "existing": None,
            "counts": {"messages": 2, "images": 0, "pictures": 2, "tool_calls": 1},
            "left_out": {"files": 0, "images": 0, "widgets": 0},
            "names": ["Alice"],
            "warnings": [],
            "pictures": [{"kind": "mermaid", "source": "graph TD; A-->B"}, {"kind": "vega-lite", "source": "{}"}],
            "limits": {"max_pictures": 200, "max_picture_bytes": 2097152, "max_picture_total_bytes": 33554432},
        }
        r = await api.http.post(f"{api.shares()}/prepare", json={"message_id": answer})
        assert r.json()["counts"]["messages"] == 2
        assert api.platform.calls == []

    async def test_share_then_update_then_a_new_artifact_when_the_old_one_is_gone(self, api):
        await self._chat(api)
        body = {"message_id": None, "title": "Q3 chart", "pictures": [
            {"kind": "mermaid", "source": "graph TD; A-->B", "svg": "<svg xmlns='http://www.w3.org/2000/svg'/>"},
            {"kind": "mermaid", "source": "not in the chat", "svg": "<svg/>"},
            {"kind": "vega-lite", "source": "{}", "svg": "<script>alert(1)</script>"},
        ]}
        r = await api.http.post(api.shares(), json=body)
        assert r.status_code == 200, r.text
        first = r.json()
        assert set(first) == {
            "message_id", "artifact_id", "version", "viewer_url", "expires_at", "title", "changed_after", "new_artifact",
        }
        assert (first["version"], first["title"], first["new_artifact"]) == (1, "Q3 chart", False)
        assert first["viewer_url"] == f"{VIEWER}/t/{TENANT}/a/{first['artifact_id']}"
        # A shared chat is not a publish of a workspace path.
        assert (await api.http.get("/api/artifacts")).json() == {"artifacts": []}
        begin = api.platform.args("begin_artifact_version")[0]
        assert begin["entry"] == "index.html" and begin["on_behalf_of"] == ALICE.actor_id
        files = _uploaded(api.platform)
        assert sorted(files) == ["chat.md", "index.html", "nerve-kit/chat.css", "nerve-kit/chat.js", "pictures/1.svg"]
        data = _data_of(files["index.html"])
        assert data["pictures"] == [{"kind": "mermaid", "source": "graph TD; A-->B", "src": "pictures/1.svg"}]
        assert data["title"] == "Q3 chart" and data["sharedBy"] == "Alice"
        for name, content in files.items():
            for marker in ("SECRET-INPUT", "SECRET-OUTPUT", "SECRET-THINKING"):
                assert marker.encode() not in content, (name, marker)
        # The staging folder is gone.
        from nerve import paths
        assert list(paths.chat_shares_dir().iterdir()) == []

        listed = (await api.http.get(api.shares())).json()["shares"]
        assert [(s["message_id"], s["artifact_id"], s["version"]) for s in listed] == [
            (None, first["artifact_id"], 1),
        ]
        assert set(listed[0]) == {"message_id", "artifact_id", "version", "viewer_url", "title", "updated_at"}
        prepared = (await api.http.post(f"{api.shares()}/prepare", json={})).json()
        assert prepared["existing"] == {
            "artifact_id": first["artifact_id"], "version": 1, "viewer_url": first["viewer_url"], "title": "Q3 chart",
        }

        # A message after prepare is in the next share.
        await _add(api.db, SID, "user", "One more", actor=BOB, created_at="2026-12-01 09:00:05")
        r = await api.http.post(api.shares(), json={"message_id": None, "title": "Q3 chart v2"})
        second = r.json()
        assert (second["artifact_id"], second["version"], second["new_artifact"]) == (first["artifact_id"], 2, False)
        assert api.platform.args("begin_artifact_version")[1]["artifact_id"] == first["artifact_id"]
        data = _data_of(_uploaded(api.platform, 2)["index.html"])
        assert data["messages"][-1]["blocks"] == [{"type": "text", "content": "One more"}]
        assert data["actors"] == {"p1": "Alice", "p2": "Bob"}

        # The platform removed the pending version: the share keeps its artifact.
        api.platform.hooks["complete_artifact_version"] = lambda args: {"reason": "not_found", "message": "m"}
        r = await api.http.post(api.shares(), json={"message_id": None, "title": "Q3 chart"})
        assert (r.status_code, r.json()["detail"]["code"]) == (422, "version_not_pending")
        (kept,) = (await api.http.get(api.shares())).json()["shares"]
        assert (kept["artifact_id"], kept["version"]) == (first["artifact_id"], 2)
        del api.platform.hooks["complete_artifact_version"]

        # The artifact was unpublished: a new artifact takes the place of the record.
        api.platform.hooks["begin_artifact_version"] = lambda args: (
            {"reason": "not_found", "message": "m"} if "artifact_id" in args else None
        )
        r = await api.http.post(api.shares(), json={"message_id": None, "title": "Q3 chart v3"})
        third = r.json()
        assert r.status_code == 200, r.text
        assert third["new_artifact"] is True and third["artifact_id"] != first["artifact_id"]
        assert third["version"] == 1
        listed = (await api.http.get(api.shares())).json()["shares"]
        assert [(s["artifact_id"], s["version"], s["title"]) for s in listed] == [
            (third["artifact_id"], 1, "Q3 chart v3"),
        ]

    async def test_a_share_of_one_answer_has_its_own_record(self, api):
        answer = await self._chat(api)
        r = await api.http.post(api.shares(), json={"message_id": answer, "title": "One answer"})
        assert r.status_code == 200, r.text
        assert r.json()["message_id"] == answer
        data = _data_of(_uploaded(api.platform)["index.html"])
        assert data["scope"] == "answer" and len(data["messages"]) == 2
        listed = (await api.http.get(api.shares())).json()["shares"]
        assert [s["message_id"] for s in listed] == [answer]
        chat = (await api.http.post(f"{api.shares()}/prepare", json={})).json()
        one = (await api.http.post(f"{api.shares()}/prepare", json={"message_id": answer})).json()
        assert chat["existing"] is None and one["existing"]["version"] == 1

    async def test_one_share_at_a_time_for_each_scope(self, api, monkeypatch):
        import nerve.gateway.routes.chat_shares as routes

        await self._chat(api)
        real = routes.publish_share
        active, most = 0, 0

        async def slow(*args, **kwargs):
            nonlocal active, most
            active += 1
            most = max(most, active)
            await asyncio.sleep(0.05)
            try:
                return await real(*args, **kwargs)
            finally:
                active -= 1

        monkeypatch.setattr(routes, "publish_share", slow)
        first, second = await asyncio.gather(
            api.http.post(api.shares(), json={"message_id": None, "title": "A"}),
            api.http.post(api.shares(), json={"message_id": None, "title": "B"}),
        )
        assert most == 1
        versions = sorted((first.json()["version"], second.json()["version"]))
        assert versions == [1, 2]
        assert first.json()["artifact_id"] == second.json()["artifact_id"]
        assert routes._share_locks._locks == {}

    async def test_errors(self, api):
        answer = await self._chat(api)
        question = (await api.db.share_answer_ids(SID, answer))[0]
        cases = [
            (api.http.get(api.shares("no-such-chat")), 404, "session_not_found"),
            (api.http.post(f"{api.shares('no-such-chat')}/prepare", json={}), 404, "session_not_found"),
            (api.http.post(api.shares("no-such-chat"), json={"title": "T"}), 404, "session_not_found"),
            (api.http.post(f"{api.shares()}/prepare", json={"message_id": question}), 400, "invalid_scope"),
            (api.http.post(api.shares(), json={"message_id": 999_999, "title": "T"}), 400, "invalid_scope"),
            (api.http.post(api.shares(), json={"title": " "}), 400, "invalid_arguments"),
        ]
        for request, status, code in cases:
            r = await request
            assert (r.status_code, r.json()["detail"]["code"]) == (status, code), r.text
            assert r.json()["detail"]["message"]
        assert api.platform.calls == []

    async def test_too_large(self, api, monkeypatch):
        await self._chat(api)
        monkeypatch.setattr(share_mod, "MAX_CHAT_DATA_BYTES", 10)
        for r in (
            await api.http.post(f"{api.shares()}/prepare", json={}),
            await api.http.post(api.shares(), json={"title": "T"}),
        ):
            assert (r.status_code, r.json()["detail"]["code"]) == (422, "too_large")
        assert api.platform.calls == []

    async def test_a_refusal_of_the_platform_is_its_sentence_and_no_record(self, api):
        await self._chat(api)
        api.platform.hooks["begin_artifact_version"] = lambda args: {"reason": "restricted_egress", "message": "m"}
        r = await api.http.post(api.shares(), json={"title": "T"})
        assert r.json() == {"detail": {
            "code": "restricted_egress", "message": publish_mod.REFUSAL_SENTENCES["restricted_egress"],
        }}
        assert r.status_code == 422
        assert (await api.http.get(api.shares())).json() == {"shares": []}

    async def test_only_a_person_shares(self, api):
        from nerve.gateway.auth import require_auth

        await self._chat(api)
        system = Actor(actor_id=api.db.system_actor_id, kind="system")
        api.app.dependency_overrides[require_auth] = lambda: system
        for r in (
            await api.http.post(f"{api.shares()}/prepare", json={}),
            await api.http.post(api.shares(), json={"title": "T"}),
        ):
            assert r.status_code == 403
            assert r.json() == {"detail": {"code": "person_required", "message": "Only a person can share a chat."}}
        assert (await api.http.get(api.shares())).status_code == 200
        assert api.platform.calls == []

    async def test_a_prepare_of_no_person_is_refused_before_its_body_is_read(self, api):
        from nerve.gateway.auth import require_auth

        system = Actor(actor_id=api.db.system_actor_id, kind="system")
        api.app.dependency_overrides[require_auth] = lambda: system
        started = []

        async def huge():
            started.append(True)
            yield b"{" * 100_000

        for request in (
            api.http.post(f"{api.shares()}/prepare", content=b"not json", headers={"Content-Type": "application/json"}),
            api.http.post(f"{api.shares()}/prepare", content=huge()),
            api.http.post(api.shares(), content=huge()),
        ):
            r = await request
            assert (r.status_code, r.json()["detail"]["code"]) == (403, "person_required")
        assert started == []

    async def test_a_prepare_body_is_bounded(self, api):
        import nerve.gateway.routes.chat_shares as routes

        await self._chat(api)
        assert routes.MAX_PREPARE_BODY_BYTES == 64 * 1024
        big = b'{"message_id": null' + b" " * routes.MAX_PREPARE_BODY_BYTES + b"}"
        r = await api.http.post(f"{api.shares()}/prepare", content=big, headers={"Content-Type": "application/json"})
        assert r.status_code == 413
        assert r.json()["detail"] == {
            "code": "too_large", "message": "The request is larger than 64 KiB. A share takes at most that.",
        }

        async def chunked():
            for _ in range(100):
                yield b" " * 1024

        r = await api.http.post(f"{api.shares()}/prepare", content=chunked())
        assert (r.status_code, r.json()["detail"]["code"]) == (413, "too_large")
        r = await api.http.post(f"{api.shares()}/prepare", content=b"[1", headers={"Content-Type": "application/json"})
        assert (r.status_code, r.json()["detail"]["code"]) == (400, "invalid_arguments")
        r = await api.http.post(f"{api.shares()}/prepare", json={"message_id": "x"})
        assert r.status_code == 422 and r.json()["detail"][0]["loc"][-1] == "message_id"
        assert (await api.http.post(f"{api.shares()}/prepare", json={"message_id": None})).status_code == 200

    async def test_a_share_whose_images_grow_past_the_budget_is_refused(self, api, monkeypatch):
        from nerve import paths

        image = api.workspace / "charts" / "q3.png"
        image.parent.mkdir(parents=True)
        image.write_bytes(b"x" * 1000)
        await _add(api.db, SID, "assistant", "", [_send(str(image))])
        monkeypatch.setattr(share_mod, "MAX_SHARE_IMAGE_BYTES", 2000)
        copy = share_mod._Files.copy

        def grow_then_copy(files, block, target, budget):
            with image.open("ab") as handle:
                handle.write(b"y" * 2000)
            return copy(files, block, target, budget)

        monkeypatch.setattr(share_mod._Files, "copy", grow_then_copy)
        r = await api.http.post(api.shares(), json={"title": "T"})
        assert (r.status_code, r.json()["detail"]["code"]) == (422, "too_large")
        assert "MiB of images" in r.json()["detail"]["message"]
        assert api.platform.calls == []
        assert list(paths.chat_shares_dir().iterdir()) == [] and share_mod._ACTIVE_STAGING == set()

    async def test_the_image_limit_of_a_prepare(self, api, monkeypatch):
        upload = api.workspace / ".uploads" / SID / "u1_same.png"
        upload.parent.mkdir(parents=True)
        upload.write_bytes(PNG)
        await api.db.save_uploaded_file(
            file_id="u1", session_id=SID, filename="same.png", media_type="image/png", file_type="image",
            file_size=len(PNG), disk_path=str(upload),
        )
        monkeypatch.setattr(share_mod, "MAX_SHARE_IMAGES", 2)
        await _add(api.db, SID, "user", "three times", [_image("u1", "same.png")] * 3, actor=ALICE)
        r = await api.http.post(f"{api.shares()}/prepare", json={})
        assert (r.status_code, r.json()["detail"]["code"]) == (422, "too_large")

    async def test_a_body_above_the_limit_is_refused_by_its_length_unread(self, api, monkeypatch):
        import nerve.gateway.routes.chat_shares as routes

        await self._chat(api)
        monkeypatch.setattr(share_mod, "MAX_SHARE_BODY_BYTES", 1000)
        started = []

        async def body():
            started.append(True)
            yield b"{" + b" " * 2000 + b"}"

        r = await api.http.post(api.shares(), content=body(), headers={"Content-Length": "2002"})
        assert r.status_code == 413
        assert r.json()["detail"]["code"] == "too_large"
        assert started == []
        assert routes._share_locks._locks == {} and api.platform.calls == []

    async def test_a_chunked_body_is_read_up_to_the_limit(self, api, monkeypatch):
        await self._chat(api)
        monkeypatch.setattr(share_mod, "MAX_SHARE_BODY_BYTES", 1000)
        sent = []

        async def body():
            for _ in range(100):
                sent.append(1)
                yield b" " * 100

        r = await api.http.post(api.shares(), content=body())
        assert (r.status_code, r.json()["detail"]["code"]) == (413, "too_large")
        assert len(sent) < 100

    async def test_a_body_that_is_not_a_share(self, api):
        await self._chat(api)
        r = await api.http.post(api.shares(), content=b"not json", headers={"Content-Type": "application/json"})
        assert (r.status_code, r.json()["detail"]["code"]) == (400, "invalid_arguments")
        r = await api.http.post(api.shares(), json={"message_id": None})
        assert r.status_code == 422 and r.json()["detail"][0]["loc"][-1] == "title"
        r = await api.http.post(api.shares(), json={"title": "T", "pictures": [{"kind": "mermaid"}]})
        assert r.status_code == 422
        assert api.platform.calls == []

    async def test_pictures_above_the_total_are_refused(self, api, monkeypatch):
        await self._chat(api)
        monkeypatch.setattr(share_mod, "MAX_SHARE_PICTURE_TOTAL_BYTES", 100)
        svg = "<svg>" + "x" * 60 + "</svg>"
        r = await api.http.post(api.shares(), json={"title": "T", "pictures": [
            {"kind": "mermaid", "source": "graph TD; A-->B", "svg": svg},
            {"kind": "vega-lite", "source": "{}", "svg": svg},
        ]})
        assert (r.status_code, r.json()["detail"]["code"]) == (422, "too_large")
        assert "MiB together" in r.json()["detail"]["message"]
        assert api.platform.calls == []

    async def test_the_routes_apply_files_exclude_and_remove_old_staging_folders(self, api):
        from nerve import paths

        hidden = api.workspace / "node_modules" / "pkg" / "logo.png"
        hidden.parent.mkdir(parents=True)
        hidden.write_bytes(PNG)
        await _add(api.db, SID, "assistant", "", [_send(str(hidden))])
        prepared = (await api.http.post(f"{api.shares()}/prepare", json={})).json()
        assert (prepared["counts"]["images"], prepared["left_out"]["images"]) == (0, 1)
        assert prepared["limits"]["max_picture_total_bytes"] == 32 * 1024 * 1024

        leftover = paths.chat_shares_dir() / "0b9d6c1e-5c3f-4e43-9f0a-1d2c3b4a5f60"
        (leftover / "bundle").mkdir(parents=True)
        old = leftover.stat().st_mtime - share_mod.STALE_STAGING_SECONDS - 10
        os.utime(leftover, (old, old))
        r = await api.http.post(api.shares(), json={"title": "T"})
        assert r.status_code == 200, r.text
        assert not leftover.exists()
        assert share_mod._ACTIVE_STAGING == set()
        data = _data_of(_uploaded(api.platform)["index.html"])
        assert data["messages"][0]["blocks"] == [
            {"type": "file", "url": "", "filename": "logo.png", "note": "outside"},
        ]

    @pytest.mark.parametrize("mode,publish", [("local", True), ("external", False)])
    async def test_no_route_without_publish(self, chats, tmp_path, monkeypatch, mode, publish):
        workspace = tmp_path / "ws-off"
        workspace.mkdir()
        app = _app(monkeypatch, chats, workspace, mode=mode, publish=publish)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://nerve-test") as http:
            for r in (
                await http.get(f"/api/sessions/{SID}/shares"),
                await http.post(f"/api/sessions/{SID}/shares/prepare", json={}),
                await http.post(f"/api/sessions/{SID}/shares", json={"title": "T"}),
            ):
                assert r.status_code in (404, 405)


# --------------------------------------------------------------------------- #
#  The golden export                                                           #
# --------------------------------------------------------------------------- #


@pytest.mark.asyncio
async def test_the_golden_export(chats, tmp_path):
    """The export of a synthetic chat with every kind of block equals
    ``web/src/kit/testdata/chat-export.json``, and its entry page equals
    ``chat-export.html``. The specs of the kit page draw them
    (``web/src/kit/chatExport.test.tsx``). Set ``UPDATE_CHAT_EXPORT=1`` to
    write the files again."""
    db = chats
    ws = Workspace(tmp_path)
    (ws.root / "IDENTITY.md").write_text("- **Name:** Atlas\n")
    record = ws.upload("a1b2c3d4e5f60718", "whiteboard.png")
    await db.save_uploaded_file(
        file_id=record["id"], session_id=SID, filename=record["filename"], media_type="image/png",
        file_type="image", file_size=len(PNG), disk_path=record["disk_path"],
    )
    ws.write("reports/q3-chart.svg", b"<svg xmlns='http://www.w3.org/2000/svg'/>")
    await _add(db, SID, "user", "Plan the Q3 review. Here is the whiteboard.", [
        _image(record["id"], "whiteboard.png"),
        {"type": "file", "url": "/api/files/uploads/0f1e2d3c4b5a6978", "filename": "budget.xlsx",
         "media_type": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"},
        _image("ffffffffffffffff", "lost.png"),
    ], actor=ALICE, created_at="2026-12-01 09:00:00")
    await _add(db, SID, "assistant", "", [
        {"type": "thinking", "content": "SECRET-THINKING"},
        {"type": "tool_call", "tool": "Read", "tool_use_id": "toolu_1", "input": {"file_path": "SECRET-INPUT"},
         "result": "SECRET-OUTPUT"},
        {"type": "tool_call", "tool": "Bash", "tool_use_id": "toolu_2", "input": {"command": "SECRET-INPUT"},
         "result": "SECRET-OUTPUT", "is_error": True},
        {"type": "text", "content": (
            "Here is the plan.\n\n```mermaid\ngraph TD; Plan-->Review\n```\n\n"
            "```vegalite\n{\"mark\": \"bar\"}\n```\n\n```widget\n<button>Vote</button>\n```\n\n"
            "- In a list:\n\n  ```mermaid\n  graph LR; A-->B\n  ```\n\n![sketch](/api/files/uploads/x)"
        )},
        _send(str(ws.root / "reports/q3-chart.svg")),
        {"type": "tool_call", "tool": "mcp__nerve__publish_artifact", "tool_use_id": "toolu_4",
         "input": {"path": "SECRET-INPUT", "title": "Q3 review"}, "result": PUBLISHED_TEXT},
        _send(str(tmp_path / "outside.png")),
    ], created_at="2026-12-01 09:00:30")
    await _add(db, SID, "user", "Thanks. Ship it.", actor=BOB, created_at="2026-12-01 09:05:00")
    await _add(db, SID, "assistant", "", [
        {"type": "wakeup"},
        {"type": "text", "content": "Done. The deck is published. Text, not markup: `</script><!--`."},
    ], created_at="2026-12-01 09:06:00")

    rows = await read_chat(db, SID, None, ALICE.actor_id)
    accepted = {Fence("mermaid", "graph TD; Plan-->Review"): b"<svg/>"}
    images = tmp_path / "images"
    images.mkdir()
    export = build_export(
        rows, workspace=ws.root, session_id=SID, title="Q3 review chat", shared_by=ALICE.actor_id,
        accepted=accepted, images_to=images, now=NOW,
    )
    _check_shape(export.data)
    text = json.dumps(export.data, indent=2, ensure_ascii=False) + "\n"
    for marker in ("SECRET-THINKING", "SECRET-INPUT", "SECRET-OUTPUT"):
        assert marker not in text
    page = entry_page(export)
    if os.environ.get(UPDATE_GOLDEN):
        GOLDEN.parent.mkdir(parents=True, exist_ok=True)
        GOLDEN.write_text(text, encoding="utf-8")
        GOLDEN_PAGE.write_bytes(page)
    assert GOLDEN.read_text(encoding="utf-8") == text, f"set {UPDATE_GOLDEN}=1 to write it again"
    assert GOLDEN_PAGE.read_bytes() == page, f"set {UPDATE_GOLDEN}=1 to write it again"

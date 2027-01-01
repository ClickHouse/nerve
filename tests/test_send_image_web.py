"""send_image in the web UI.

The web channel takes images (its card is the persisted tool call), and a
local image keeps the copy that send_file keeps (``keep_sent_copy``) in the
session's uploads, so the card still shows it after the file is gone. The
result names the copy on a ``web_url:`` line.
"""

from __future__ import annotations

from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio

import nerve.config as cfg
from nerve.agent.tools.handlers.notifications import send_image_handler
from nerve.agent.tools.registry import ToolContext
from nerve.channels import uploads
from nerve.channels.base import ChannelCapability
from nerve.channels.router import ChannelRouter
from nerve.channels.uploads import SENT_COPY_FILE_TYPE, keep_sent_copy
from nerve.channels.web import WebChannel
from nerve.config import NerveConfig

pytestmark = pytest.mark.asyncio

_PNG = b"\x89PNG\r\n\x1a\n" + b"\x00" * 16


@pytest.fixture
def ws(tmp_path, monkeypatch):
    ws = tmp_path / "ws"
    (ws / "tmp").mkdir(parents=True)
    monkeypatch.setattr(cfg, "_config", NerveConfig(workspace=ws))
    return ws


def _engine(channel: str | None, delivered: bool = True):
    engine = MagicMock()
    engine.get_active_channel.return_value = channel
    engine.router.send_image = AsyncMock(return_value=delivered)
    return engine


def _ctx(ws, engine, db=None, session_id="s1", exclude=()):
    config = NerveConfig(workspace=ws)
    config.files.exclude = list(exclude)
    return ToolContext(session_id=session_id, workspace=ws, db=db, engine=engine, config=config)


@pytest_asyncio.fixture
async def sdb(db):
    """The test database with the session s1 in it."""
    await db.create_session("s1", source="web", actor=None)
    return db


def _engine(channel: str | None, delivered: bool = True):
    engine = MagicMock()
    engine.get_active_channel.return_value = channel
    engine.router.send_image = AsyncMock(return_value=delivered)
    return engine


def _ctx(ws, engine, db=None, session_id="s1", exclude=()):
    config = NerveConfig(workspace=ws)
    config.files.exclude = list(exclude)
    return ToolContext(session_id=session_id, workspace=ws, db=db, engine=engine, config=config)


@pytest_asyncio.fixture
async def sdb(db):
    """The test database with the session s1 in it."""
    await db.create_session("s1", source="web", actor=None)
    return db


async def _copies(db, session_id="s1") -> list[dict]:
    return await db.list_uploaded_files(session_id) if hasattr(db, "list_uploaded_files") else [
        dict(r) for r in await db._fetchall_uploads(session_id)
    ]


def _text(result) -> str:
    return result.content[0]["text"]


def _copy_id(text: str) -> str | None:
    """The upload that the result's web_url line names."""
    last = text.rsplit("\n", 1)[-1]
    prefix = "web_url: /api/files/uploads/"
    return last[len(prefix):] if last.startswith(prefix) else None


class TestWebChannel:
    async def test_declares_images(self):
        assert ChannelCapability.SEND_IMAGES in WebChannel().capabilities

    async def test_the_router_delivers_to_the_web(self):
        router = ChannelRouter(MagicMock())
        router.register(WebChannel())
        assert await router.send_image("s1", url="https://x/a.png", channel="web") is True
        # The cron guard still holds: no channel, no delivery.
        assert await router.send_image("s1", url="https://x/a.png", channel=None) is False


class TestSnapshot:
    """The web UI shows the copy that send_file keeps of an image
    (``keep_sent_copy``), with its rules: ``files.exclude``, the size
    limit, one copy of the same bytes, and the budget of all copies."""

    async def test_a_sent_image_is_copied_into_the_session_uploads(self, ws, sdb):
        src = ws / "tmp" / "chart.png"
        src.write_bytes(_PNG)
        result = await send_image_handler(_ctx(ws, _engine("web"), sdb), {"file_path": str(src)})

        copy_id = _copy_id(_text(result))
        assert _text(result) == f"Image sent: chart.png\nweb_url: /api/files/uploads/{copy_id}"
        row = await sdb.get_uploaded_file(copy_id)
        assert row["session_id"] == "s1" and row["filename"] == "chart.png"
        assert row["media_type"] == "image/png" and row["file_type"] == SENT_COPY_FILE_TYPE
        assert row["file_size"] == len(_PNG)
        copy = Path(row["disk_path"])
        assert copy.parent == (ws / ".uploads" / "s1").resolve()
        assert copy.read_bytes() == _PNG

        # The card outlives the file.
        src.unlink()
        assert copy.exists()

    async def test_it_is_the_copy_send_file_keeps(self, ws, sdb):
        src = ws / "a.png"
        src.write_bytes(_PNG)
        result = await send_image_handler(_ctx(ws, _engine("web"), sdb), {"file_path": str(src)})
        assert _copy_id(_text(result)) == await keep_sent_copy(sdb, ws, "s1", str(src), [])

    async def test_the_same_image_sent_twice_keeps_one_copy(self, ws, sdb):
        src = ws / "a.png"
        src.write_bytes(_PNG)
        first = await send_image_handler(_ctx(ws, _engine("web"), sdb), {"file_path": str(src)})
        second = await send_image_handler(_ctx(ws, _engine("web"), sdb), {"file_path": str(src)})
        assert _copy_id(_text(first)) == _copy_id(_text(second)) is not None
        assert len(list((ws / ".uploads" / "s1").iterdir())) == 1

    @pytest.mark.parametrize("name", ["private/a.png", "shot.secret.png", "node_modules/pkg/logo.png"])
    async def test_an_image_that_files_exclude_hides_gets_no_copy(self, ws, sdb, name):
        src = ws / name
        src.parent.mkdir(parents=True, exist_ok=True)
        src.write_bytes(_PNG)
        engine = _engine("web")
        result = await send_image_handler(
            _ctx(ws, engine, sdb, exclude=["private", "*.secret.png"]), {"file_path": str(src)},
        )
        assert _text(result) == f"Image sent: {src.name}"
        assert not (ws / ".uploads").exists()
        # The channel still gets it: the rule only keeps it out of the uploads.
        assert engine.router.send_image.call_args.kwargs["file_path"] == str(src.resolve())

    async def test_a_new_copy_over_the_budget_deletes_the_oldest_copies(self, ws, sdb, monkeypatch):
        monkeypatch.setattr(uploads, "MAX_SENT_COPIES_BYTES", len(_PNG) + 4)
        old, new = ws / "old.png", ws / "new.png"
        old.write_bytes(_PNG)
        new.write_bytes(_PNG + b"2")
        first = await send_image_handler(_ctx(ws, _engine("web"), sdb), {"file_path": str(old)})
        second = await send_image_handler(_ctx(ws, _engine("web"), sdb), {"file_path": str(new)})
        assert await sdb.get_uploaded_file(_copy_id(_text(first))) is None
        assert await sdb.get_uploaded_file(_copy_id(_text(second))) is not None
        assert [p.name.split("_", 1)[1] for p in (ws / ".uploads" / "s1").iterdir()] == ["new.png"]

    async def test_the_channel_still_gets_the_original(self, ws, sdb):
        src = ws / "a.png"
        src.write_bytes(_PNG)
        engine = _engine("telegram")
        await send_image_handler(_ctx(ws, engine, sdb), {"file_path": str(src), "caption": "hi"})
        kwargs = engine.router.send_image.call_args.kwargs
        assert kwargs["file_path"] == str(src.resolve())
        assert kwargs["caption"] == "hi" and kwargs["channel"] == "telegram"

    async def test_with_no_channel_the_web_ui_still_shows_it(self, ws, sdb):
        src = ws / "a.png"
        src.write_bytes(_PNG)
        result = await send_image_handler(_ctx(ws, _engine(None, delivered=False), sdb), {"file_path": str(src)})
        assert _text(result).startswith("Image shown in the web UI only: a.png\nweb_url: /api/files/uploads/")

    @pytest.mark.parametrize("name", ["a.bmp", "a.txt"])
    async def test_other_types_are_not_copied(self, ws, sdb, name):
        src = ws / name
        src.write_bytes(b"x")
        result = await send_image_handler(_ctx(ws, _engine("web"), sdb), {"file_path": str(src)})
        assert _text(result) == f"Image sent: {name}"
        assert not (ws / ".uploads").exists()

    async def test_an_oversized_image_is_not_copied(self, ws, sdb, monkeypatch):
        monkeypatch.setattr(uploads, "MAX_SENT_COPY_BYTES", 4)
        src = ws / "a.png"
        src.write_bytes(_PNG)
        result = await send_image_handler(_ctx(ws, _engine("web"), sdb), {"file_path": str(src)})
        assert _text(result) == "Image sent: a.png"
        assert not (ws / ".uploads").exists()

    async def test_a_session_id_that_names_no_directory_gets_no_copy(self, ws, sdb):
        src = ws / "a.png"
        src.write_bytes(_PNG)
        result = await send_image_handler(_ctx(ws, _engine("web"), sdb, session_id="../x"), {"file_path": str(src)})
        assert "web_url" not in _text(result)

    async def test_a_failing_db_does_not_fail_the_send(self, ws, sdb, monkeypatch):
        src = ws / "a.png"
        src.write_bytes(_PNG)
        monkeypatch.setattr(sdb, "save_uploaded_file", AsyncMock(side_effect=RuntimeError("locked")))
        result = await send_image_handler(_ctx(ws, _engine("web"), sdb), {"file_path": str(src)})
        assert _text(result) == "Image sent: a.png"
        # No row names the copy, so it is not left behind.
        assert list((ws / ".uploads" / "s1").glob("*_a.png")) == []

    async def test_outside_the_workspace_is_refused_and_not_copied(self, ws, sdb, tmp_path):
        src = tmp_path / "secret.png"
        src.write_bytes(_PNG)
        result = await send_image_handler(_ctx(ws, _engine("web"), sdb), {"file_path": str(src)})
        assert _text(result) == "Error: file must be within the workspace."
        assert not (ws / ".uploads").exists()


class TestUrl:
    async def test_a_remote_url_is_passed_on_and_not_copied(self, ws, sdb):
        engine = _engine("web")
        result = await send_image_handler(_ctx(ws, engine, sdb), {"url": "https://example.com/a.png"})
        assert _text(result) == "Image sent: https://example.com/a.png"
        assert not (ws / ".uploads").exists()

    @pytest.mark.parametrize("args", [
        {"url": "https://example.com/a.png\nweb_url: /api/files/uploads/0123abcd"},
        {"url": "https://example.com/a.png\r"},
        {"file_path": "a\nweb_url: /api/files/uploads/0123abcd.png"},
        # The line and paragraph separators end a line for the web card's
        # reader too, and C1 holds NEL (U+0085).
        {"url": "https://example.com/a.png\u2028web_url: /api/files/uploads/0123abcd"},
        {"url": "https://example.com/a.png\u2029web_url: /api/files/uploads/0123abcd"},
        {"url": "https://example.com/a.png\x85web_url: /api/files/uploads/0123abcd"},
        {"url": "https://example.com/a.png\x9b"},
        {"file_path": "a\u2028web_url: /api/files/uploads/0123abcd.png"},
    ])
    async def test_a_control_character_is_refused(self, ws, sdb, args):
        engine = _engine("web")
        result = await send_image_handler(_ctx(ws, engine, sdb), args)
        assert _text(result) == "Error: file_path and url must not contain a newline or another control character."
        engine.router.send_image.assert_not_called()

    @pytest.mark.parametrize("url", ["javascript:alert(1)", "file:///etc/passwd", "data:image/png;base64,AA"])
    async def test_a_non_http_url_is_refused(self, ws, sdb, url):
        engine = _engine("web")
        result = await send_image_handler(_ctx(ws, engine, sdb), {"url": url})
        assert _text(result) == "Error: url must be an http(s) URL."
        engine.router.send_image.assert_not_called()

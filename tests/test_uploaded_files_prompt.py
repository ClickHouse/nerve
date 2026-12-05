"""What a web chat upload adds to the message that the model gets.

``_load_uploaded_files`` puts the text of uploaded files into the message
while all file text of the message stays within ``MAX_TEXT_SIZE``. A file
that does not fit is named with its size and its path on disk, so that a
large upload does not make the prompt longer than the model accepts.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from nerve.channels.archives import MAX_TEXT_SIZE
from nerve.gateway.server import _load_uploaded_files


class _FakeDb:
    def __init__(self, records: list[dict]) -> None:
        self._records = records

    async def get_uploaded_files_by_ids(self, file_ids: list[str]) -> list[dict]:
        by_id = {rec["id"]: rec for rec in self._records}
        return [by_id[fid] for fid in file_ids if fid in by_id]


def _upload(
    tmp_path: Path, file_id: str, name: str, data: bytes,
    file_type: str = "text", media_type: str = "application/octet-stream",
) -> dict:
    path = tmp_path / f"{file_id}_{name}"
    path.write_bytes(data)
    return {
        "id": file_id,
        "filename": name,
        "media_type": media_type,
        "file_type": file_type,
        "disk_path": str(path),
    }


async def _load(records: list[dict]) -> tuple[list[dict], list[dict]]:
    return await _load_uploaded_files(_FakeDb(records), [r["id"] for r in records])


@pytest.mark.asyncio
async def test_a_small_text_file_is_in_the_message(tmp_path):
    rec = _upload(tmp_path, "f1", "notes.txt", b"hello\nworld\n")

    images, refs = await _load([rec])

    assert images == [{"type": "text_file", "filename": "notes.txt", "content": "hello\nworld\n"}]
    assert refs == [{
        "type": "file", "url": "/api/files/uploads/f1",
        "filename": "notes.txt", "media_type": "application/octet-stream",
    }]


@pytest.mark.asyncio
async def test_a_file_at_the_limit_is_in_the_message(tmp_path):
    rec = _upload(tmp_path, "f1", "at-limit.txt", b"a" * MAX_TEXT_SIZE)

    images, _ = await _load([rec])

    assert images[0]["content"] == "a" * MAX_TEXT_SIZE


@pytest.mark.asyncio
async def test_a_large_text_file_is_named_by_its_path(tmp_path):
    size = MAX_TEXT_SIZE + 1
    rec = _upload(tmp_path, "f1", "capture.har", b"{" + b" " * (size - 1))

    images, refs = await _load([rec])

    content = images[0]["content"]
    assert images[0]["type"] == "text_file"
    assert images[0]["filename"] == "capture.har"
    assert f"{size} bytes" in content
    assert str(Path(rec["disk_path"]).resolve()) in content
    assert "{ " not in content
    assert len(content) < 1000
    # The chat still shows the file card.
    assert refs[0]["url"] == "/api/files/uploads/f1"


@pytest.mark.asyncio
async def test_the_limit_is_for_all_text_files_of_a_message(tmp_path):
    half = MAX_TEXT_SIZE // 2 + 1
    first = _upload(tmp_path, "f1", "first.json", b"1" * half)
    second = _upload(tmp_path, "f2", "second.json", b"2" * half)
    small = _upload(tmp_path, "f3", "small.txt", b"small")

    images, _ = await _load([first, second, small])

    assert images[0]["content"] == "1" * half
    assert str(Path(second["disk_path"]).resolve()) in images[1]["content"]
    assert "2" * 100 not in images[1]["content"]
    # A later file that fits in what is left is still in the message.
    assert images[2]["content"] == "small"


async def _save(db, rec: dict) -> None:
    await db.save_uploaded_file(
        rec["id"], "s1", rec["filename"], rec["media_type"], rec["file_type"],
        Path(rec["disk_path"]).stat().st_size, rec["disk_path"],
    )


@pytest.mark.asyncio
async def test_the_database_gives_the_files_in_the_order_of_the_ids(db, tmp_path):
    for fid in ("aa", "mm", "zz"):
        await _save(db, _upload(tmp_path, fid, f"{fid}.txt", b"x"))

    records = await db.get_uploaded_files_by_ids(["zz", "missing", "aa", "zz", "mm"])

    assert [r["id"] for r in records] == ["zz", "aa", "mm"]


@pytest.mark.asyncio
async def test_the_first_attached_file_gets_the_budget_first(db, tmp_path):
    # The first file's id sorts after the second's, as random ids can.
    half = MAX_TEXT_SIZE // 2 + 1
    first = _upload(tmp_path, "zz", "first.json", b"1" * half)
    second = _upload(tmp_path, "aa", "second.json", b"2" * half)
    for rec in (first, second):
        await _save(db, rec)

    images, refs = await _load_uploaded_files(db, ["zz", "aa"])

    assert [r["filename"] for r in refs] == ["first.json", "second.json"]
    assert images[0]["content"] == "1" * half
    assert str(Path(second["disk_path"]).resolve()) in images[1]["content"]


@pytest.mark.asyncio
async def test_a_binary_file_is_named_by_its_path(tmp_path):
    rec = _upload(tmp_path, "f1", "blob.bin", b"\xff\xfe\x00\x01")

    images, _ = await _load([rec])

    content = images[0]["content"]
    assert content.startswith("[Binary file: blob.bin, 4 bytes.")
    assert str(Path(rec["disk_path"]).resolve()) in content


@pytest.mark.asyncio
async def test_no_text_goes_in_after_the_limit_is_used_up(tmp_path):
    full = _upload(tmp_path, "f1", "full.txt", b"f" * MAX_TEXT_SIZE)
    one = _upload(tmp_path, "f2", "one.txt", b"x")

    images, _ = await _load([full, one])

    assert images[0]["content"] == "f" * MAX_TEXT_SIZE
    assert "1 bytes" in images[1]["content"]
    assert str(Path(one["disk_path"]).resolve()) in images[1]["content"]


@pytest.mark.asyncio
async def test_images_and_pdfs_do_not_count_against_the_text_limit(tmp_path):
    image = _upload(
        tmp_path, "i1", "shot.png", b"\x89PNG" + b"0" * MAX_TEXT_SIZE,
        file_type="image", media_type="image/png",
    )
    text = _upload(tmp_path, "t1", "notes.txt", b"n" * MAX_TEXT_SIZE)

    images, refs = await _load([image, text])

    assert images[0]["type"] == "base64"
    assert images[0]["media_type"] == "image/png"
    assert refs[0]["type"] == "image"
    assert images[1]["content"] == "n" * MAX_TEXT_SIZE


@pytest.mark.asyncio
async def test_a_pdf_carries_the_path_of_its_upload(tmp_path):
    # A backend that cannot send the PDF names this path to the agent.
    pdf = _upload(tmp_path, "p1", "book.pdf", b"%PDF-1.7\n", file_type="pdf",
                  media_type="application/pdf")
    image = _upload(tmp_path, "i1", "shot.png", b"\x89PNG", file_type="image",
                    media_type="image/png")

    images, _ = await _load([pdf, image])

    assert images[0]["media_type"] == "application/pdf"
    assert images[0]["path"] == str(Path(pdf["disk_path"]).resolve())
    assert "path" not in images[1]

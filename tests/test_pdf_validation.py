"""A PDF over the API's page limit goes to the model as a note, not a document."""

from __future__ import annotations

import asyncio
import base64
import threading
import time
import zlib
from types import SimpleNamespace

from nerve.agent.backends.base import TurnInput
from nerve.agent.backends.claude import ClaudeClient
from nerve.agent.backends.pdfs import (
    MAX_PDF_PAGES,
    PdfPageBudget,
    count_pdf_pages,
)


def _plain_pdf(pages: int) -> bytes:
    """A PDF whose page objects are written out as plain objects."""
    kids = " ".join(f"{3 + i} 0 R" for i in range(pages))
    objects = [
        b"1 0 obj\n<< /Type /Catalog /Pages 2 0 R >>\nendobj\n",
        f"2 0 obj\n<< /Type /Pages /Kids [{kids}] /Count {pages} >>\nendobj\n".encode(),
    ]
    objects += [
        f"{3 + i} 0 obj\n<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] >>\nendobj\n".encode()
        for i in range(pages)
    ]
    return b"%PDF-1.4\n" + b"".join(objects) + b"trailer\n<< /Root 1 0 R >>\n%%EOF\n"


def _object_stream_pdf(pages: int) -> bytes:
    """A PDF 1.5 file whose page objects sit in a compressed object stream."""
    body = b" ".join(
        b"<</Type/Page/Parent 2 0 R/MediaBox[0 0 612 792]>>" for _ in range(pages)
    )
    stream = zlib.compress(b"3 0 " + body)
    return (
        b"%PDF-1.5\n"
        b"1 0 obj\n<</Type/Catalog/Pages 2 0 R>>\nendobj\n"
        + f"2 0 obj\n<</Type/Pages/Count {pages}>>\nendobj\n".encode()
        + f"9 0 obj\n<</Type/ObjStm/N {pages}/First 4/Filter/FlateDecode/Length {len(stream)}>>stream\n".encode()
        + stream
        + b"\nendstream\nendobj\n%%EOF\n"
    )


def _b64(raw: bytes) -> str:
    return base64.b64encode(raw).decode()


def _pdf(raw: bytes, **extra) -> dict:
    return {"type": "base64", "media_type": "application/pdf", "data": _b64(raw), **extra}


def _validate(data_b64: str) -> str | None:
    return PdfPageBudget().admit(data_b64)


def _client() -> ClaudeClient:
    client = ClaudeClient.__new__(ClaudeClient)
    client._spec = SimpleNamespace(session_id="sess-1234")
    return client


# -- page count -------------------------------------------------------------


def test_counts_plain_page_objects_and_not_the_page_tree():
    assert count_pdf_pages(_plain_pdf(3)) == 3


def test_counts_page_objects_inside_compressed_object_streams():
    assert count_pdf_pages(_object_stream_pdf(250)) == 250


def test_a_file_without_readable_page_objects_has_no_count():
    assert count_pdf_pages(b"%PDF-1.7\n<</Type/Catalog>>\n%%EOF") is None


def test_a_broken_object_stream_is_skipped():
    raw = _plain_pdf(2) + b"<</Type/ObjStm/Filter/FlateDecode>>stream\nnot zlib\nendstream"
    assert count_pdf_pages(raw) == 2


def test_object_streams_after_other_streams_are_counted():
    content = b"4 0 obj\n<</Length 9>>stream\nBT ET q Q\nendstream\nendobj\n"
    raw = content + _object_stream_pdf(120) + content
    assert count_pdf_pages(raw) == 120


def test_the_word_stream_outside_a_stream_does_not_hide_an_object_stream():
    # Each of these ends in "stream" and a newline before the object stream.
    # The keyword search took it for a stream, jumped to the object stream's
    # endstream and so never inflated it.
    for before in (
        b"% data from upstream\n",
        b"1 0 obj\n<</Title (a data stream\n)>>\nendobj\n",
    ):
        raw = before + _object_stream_pdf(120)
        assert count_pdf_pages(raw) == 120


def test_a_stream_keyword_ending_in_a_bare_cr_is_found():
    # A stream keyword ending in CR alone was missed, so the next search
    # matched the tail of its endstream and skipped the following stream.
    first = _object_stream_pdf(30).replace(b">>stream\n", b">>stream\r")
    raw = first + _object_stream_pdf(40)
    assert count_pdf_pages(raw) == 70


def test_hostile_files_are_scanned_in_one_pass():
    # Each of these made the first version rescan the rest of the file for
    # every marker: minutes for a few megabytes. A single pass takes well
    # under a second; the bound leaves room for a slow machine.
    size = 4 * 1024 * 1024
    for unit in (
        b"/Type /ObjStm ",
        b"<</Type/ObjStm>>stream\n",
        b"<</Type/ObjStm>>stream\nendstream",
    ):
        raw = b"%PDF-1.5\n" + unit * (size // len(unit))
        started = time.perf_counter()
        assert count_pdf_pages(raw) is None
        assert time.perf_counter() - started < 5


# -- validation -------------------------------------------------------------


def test_a_pdf_at_the_limit_can_be_sent():
    assert _validate(_b64(_plain_pdf(MAX_PDF_PAGES))) is None


def test_a_pdf_over_the_limit_cannot_be_sent():
    error = _validate(_b64(_object_stream_pdf(MAX_PDF_PAGES + 1)))
    assert error == (
        f"the PDF has {MAX_PDF_PAGES + 1} pages, and a message sends at most "
        f"{MAX_PDF_PAGES} pages of PDF to the model"
    )


def test_a_pdf_whose_pages_cannot_be_counted_is_sent_as_before():
    assert _validate(_b64(b"%PDF-1.7\n<</Encrypt 5 0 R>>\n%%EOF")) is None


def test_data_that_is_not_a_pdf_cannot_be_sent():
    assert _validate(_b64(b"<html>Not found</html>")) == (
        "the file does not contain PDF data"
    )
    assert _validate("%%% not base64") == "the attachment is not valid base64"


def test_the_pdfs_of_one_request_share_the_page_limit():
    budget = PdfPageBudget()

    assert budget.admit(_b64(_plain_pdf(30))) is None
    assert budget.admit(_b64(_object_stream_pdf(30))) == (
        "the PDF has 30 pages, and with the PDFs before it in this message "
        f"that is more than the {MAX_PDF_PAGES} pages of PDF that a message "
        "sends to the model"
    )
    # The refused PDF took nothing: 20 more pages still fit.
    assert budget.admit(_b64(_plain_pdf(20))) is None
    assert budget.pages_left == 0
    # A PDF whose pages cannot be counted takes nothing and is sent as before.
    assert budget.admit(_b64(b"%PDF-1.7\n<</Encrypt 5 0 R>>\n%%EOF")) is None


# -- the Claude backend -----------------------------------------------------


def test_a_short_pdf_goes_to_the_model_as_a_document():
    data = _b64(_plain_pdf(2))
    turn = TurnInput(text="read this", images=[
        {"type": "base64", "media_type": "application/pdf", "data": data, "path": "/w/a.pdf"},
    ])

    blocks = _client()._build_content_blocks(turn)

    assert blocks == [
        {"type": "text", "text": "read this"},
        {"type": "document", "source": {
            "type": "base64", "media_type": "application/pdf", "data": data,
        }},
    ]


def test_a_long_pdf_becomes_a_note_with_its_path():
    turn = TurnInput(text="read this", images=[{
        "type": "base64", "media_type": "application/pdf",
        "data": _b64(_object_stream_pdf(992)), "path": "/w/.uploads/s/book.pdf",
    }])

    blocks = _client()._build_content_blocks(turn)

    assert blocks[1] == {"type": "text", "text": (
        "[PDF not attached: the PDF has 992 pages, and a message sends at most "
        f"{MAX_PDF_PAGES} pages of PDF to the model. The file is at "
        "/w/.uploads/s/book.pdf. Read the parts that you need from there.]"
    )}
    assert all(b["type"] != "document" for b in blocks)


def test_a_long_pdf_without_a_path_points_to_the_message():
    turn = TurnInput(text="", images=[{
        "type": "base64", "media_type": "application/pdf",
        "data": _b64(_plain_pdf(MAX_PDF_PAGES + 5)),
    }])

    (note,) = _client()._build_content_blocks(turn)

    assert note["type"] == "text"
    assert note["text"].endswith(
        "If the message names the file's saved path, read the parts that you need from there.]"
    )


def test_the_pdfs_of_one_message_share_the_page_limit():
    first, second, third = _plain_pdf(30), _plain_pdf(30), _plain_pdf(20)
    turn = TurnInput(
        text="compare these",
        images=[_pdf(first, path="/w/a.pdf")],
        documents=[_pdf(second, path="/w/b.pdf"), _pdf(third)],
    )

    blocks = _client()._build_content_blocks(turn)

    assert [b["type"] for b in blocks] == ["text", "document", "text", "document"]
    assert blocks[1]["source"]["data"] == _b64(first)
    assert blocks[2]["text"] == (
        "[PDF not attached: the PDF has 30 pages, and with the PDFs before it "
        f"in this message that is more than the {MAX_PDF_PAGES} pages of PDF "
        "that a message sends to the model. The file is at /w/b.pdf. Read "
        "the parts that you need from there.]"
    )
    assert blocks[3]["source"]["data"] == _b64(third)


def test_start_turn_builds_the_blocks_off_the_event_loop():
    client = _client()
    threads: list[int] = []
    sent: list[dict] = []
    build = client._build_content_blocks

    def _recording_build(turn):
        threads.append(threading.get_ident())
        return build(turn)

    class _Sdk:
        async def query(self, prompt):
            async for message in prompt:
                sent.append(message)

    client._build_content_blocks = _recording_build
    client._sdk = _Sdk()
    turn = TurnInput(text="read this", images=[_pdf(_plain_pdf(2))])

    asyncio.run(client.start_turn(turn))

    assert threads and threads[0] != threading.get_ident()
    assert [b["type"] for b in sent[0]["message"]["content"]] == ["text", "document"]


def test_the_limit_is_50_pages_on_every_model():
    # Below both API limits (100 and 600 pages), so no model check is needed.
    assert MAX_PDF_PAGES == 50
    assert _validate(_b64(_plain_pdf(50))) is None
    assert _validate(_b64(_plain_pdf(51))) is not None

"""A PDF over the API's page limit goes to the model as a note, not a document."""

from __future__ import annotations

import base64
import zlib
from types import SimpleNamespace

from nerve.agent.backends.base import TurnInput
from nerve.agent.backends.claude import ClaudeClient
from nerve.agent.backends.pdfs import (
    MAX_PDF_PAGES,
    count_pdf_pages,
    validate_pdf_data,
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


# -- validation -------------------------------------------------------------


def test_a_pdf_at_the_limit_can_be_sent():
    assert validate_pdf_data(_b64(_plain_pdf(MAX_PDF_PAGES))) is None


def test_a_pdf_over_the_limit_cannot_be_sent():
    error = validate_pdf_data(_b64(_object_stream_pdf(MAX_PDF_PAGES + 1)))
    assert error == (
        f"the PDF has {MAX_PDF_PAGES + 1} pages, and the model takes at most "
        f"{MAX_PDF_PAGES} pages of PDF in one request"
    )


def test_a_pdf_whose_pages_cannot_be_counted_is_sent_as_before():
    assert validate_pdf_data(_b64(b"%PDF-1.7\n<</Encrypt 5 0 R>>\n%%EOF")) is None


def test_data_that_is_not_a_pdf_cannot_be_sent():
    assert validate_pdf_data(_b64(b"<html>Not found</html>")) == (
        "the file does not contain PDF data"
    )
    assert validate_pdf_data("%%% not base64") == "the attachment is not valid base64"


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
        "[PDF not attached: the PDF has 992 pages, and the model takes at most "
        f"{MAX_PDF_PAGES} pages of PDF in one request. The file is at "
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

"""Shared PDF checks for agent backends.

A PDF goes to the Claude API as a ``document`` block. The Messages API takes
at most 100 pages of PDF in one request on a model with a 200k context window
(600 on the others), so a longer PDF fails the turn: the CLI drops the block
and the chat shows "API Error: a document in the conversation could not be
processed and was removed". The checks here find such a PDF before it is
sent, so the agent gets a note instead and can read the saved file with its
tools.

The page count uses only the standard library: it counts the page objects
(``/Type /Page``) in the file and in its compressed object streams.
"""

from __future__ import annotations

import base64
import binascii
import re
import zlib

# The lower of the API's two per-request limits, so it holds for every model.
MAX_PDF_PAGES = 100

# The PDF header may come after some leading bytes, within the first 1024.
_HEADER_WINDOW = 1024

# Bytes that the page count inflates from object streams, all streams together.
_MAX_INFLATED_BYTES = 64 * 1024 * 1024

# A page object; ``/Pages`` (a node of the page tree) is not one.
_PAGE = re.compile(rb"/Type\s*/Page(?![A-Za-z])")
_OBJECT_STREAM = re.compile(rb"/Type\s*/ObjStm(?![A-Za-z])")
_STREAM_START = re.compile(rb"stream\r?\n")


def count_pdf_pages(raw: bytes) -> int | None:
    """Return the number of page objects in *raw*, or None if none is found.

    Page objects inside compressed object streams (PDF 1.5 and later) are
    counted after the stream is inflated. An earlier version of a page that
    an incremental update replaced is counted too, so the count can be high
    but is not low. A file whose page objects cannot be read (for example an
    encrypted one) gives None.
    """
    pages = len(_PAGE.findall(raw))
    budget = _MAX_INFLATED_BYTES
    for match in _OBJECT_STREAM.finditer(raw):
        if budget <= 0:
            break
        start = _STREAM_START.search(raw, match.end())
        if start is None:
            continue
        end = raw.find(b"endstream", start.end())
        if end < 0:
            continue
        try:
            inflated = zlib.decompressobj().decompress(raw[start.end():end], budget)
        except zlib.error:
            continue
        budget -= len(inflated)
        pages += len(_PAGE.findall(inflated))
    return pages or None


def validate_pdf_data(data_b64: str) -> str | None:
    """Check base64 PDF data before it goes to the model as a document.

    Returns None when the PDF can be sent, or the reason it cannot. A PDF
    whose pages cannot be counted is sent, as before.
    """
    try:
        raw = base64.b64decode(data_b64)
    except (binascii.Error, ValueError):
        return "the attachment is not valid base64"
    if b"%PDF-" not in raw[:_HEADER_WINDOW]:
        return "the file does not contain PDF data"
    pages = count_pdf_pages(raw)
    if pages is not None and pages > MAX_PDF_PAGES:
        return (
            f"the PDF has {pages} pages, and the model takes at most "
            f"{MAX_PDF_PAGES} pages of PDF in one request"
        )
    return None

"""Shared PDF checks for agent backends.

A PDF goes to the Claude API as a ``document`` block. The Messages API takes
at most 100 pages of PDF in one request on a model with a 200k context window
(600 on the others), so a longer PDF fails the turn: the CLI drops the block
and the chat shows "API Error: a document in the conversation could not be
processed and was removed". Each page also costs context, on any model.
Nerve therefore sends at most ``MAX_PDF_PAGES`` pages of PDF with one
message, on every model. The checks here find a PDF over that before it is
sent, so the agent gets a note instead and reads the parts that it needs
from the saved file with its tools.

The page count uses only the standard library: it counts the page objects
(``/Type /Page``) in the file and in its compressed object streams. It reads
the file in one pass, so its time grows only with the file's size. A PDF can
be tens of megabytes, so callers on the event loop still run it in a worker
thread.
"""

from __future__ import annotations

import base64
import binascii
import re
import zlib

# Pages of PDF that one message sends to the model, the same on every model.
# It is below both of the API's per-request limits (100 and 600 pages); a
# longer PDF is read from its saved copy with tools.
MAX_PDF_PAGES = 50

# The PDF header may come after some leading bytes, within the first 1024.
_HEADER_WINDOW = 1024

# Bytes that the page count inflates from object streams, all streams together.
_MAX_INFLATED_BYTES = 64 * 1024 * 1024

# How far before a stream's ``stream`` keyword its dictionary is looked for.
_DICT_WINDOW = 1024

# A page object; ``/Pages`` (a node of the page tree) is not one.
_PAGE = re.compile(rb"/Type\s*/Page(?![A-Za-z])")
_OBJECT_STREAM = re.compile(rb"/Type\s*/ObjStm(?![A-Za-z])")
# The ``stream`` keyword right after a dictionary, so neither the tail of
# ``endstream`` nor the word in a comment or a string; the end of line can be
# CRLF, LF or a bare CR.
_STREAM_START = re.compile(rb">>\s*stream(?:\r\n|\r|\n)")


def count_pdf_pages(raw: bytes) -> int | None:
    """Return the number of page objects in *raw*, or None if none is found.

    Page objects inside compressed object streams (PDF 1.5 and later) are
    counted after the stream is inflated. An earlier version of a page that
    an incremental update replaced is counted too, so the count can be high
    but is not low. A file whose page objects cannot be read (for example an
    encrypted one) gives None.

    The streams are walked in order, each from its ``stream`` keyword to its
    ``endstream``, and the next search starts after that: no byte is scanned
    more than a fixed number of times, whatever the file holds.
    """
    pages = len(_PAGE.findall(raw))
    budget = _MAX_INFLATED_BYTES
    pos = 0
    while budget > 0:
        start = _STREAM_START.search(raw, pos)
        if start is None:
            break
        end = raw.find(b"endstream", start.end())
        if end < 0:
            break
        # The stream's dictionary ends right before the keyword. Looking no
        # further back than the previous stream keeps the scan in one pass.
        head = raw[max(pos, start.start() - _DICT_WINDOW):start.start()]
        if _OBJECT_STREAM.search(head):
            try:
                inflated = zlib.decompressobj().decompress(
                    raw[start.end():end], budget,
                )
            except zlib.error:
                inflated = b""
            budget -= len(inflated)
            pages += len(_PAGE.findall(inflated))
        pos = end + len(b"endstream")
    return pages or None


class PdfPageBudget:
    """The pages of PDF that one message can still send to the model.

    The limit holds for the whole message, as the API's own limit holds for
    the whole request, so the PDFs of one message share it: :meth:`admit` takes each PDF's pages from what is
    left, and refuses a PDF that does not fit.
    """

    def __init__(self, pages: int = MAX_PDF_PAGES) -> None:
        self.pages_left = pages

    def admit(self, data_b64: str) -> str | None:
        """Check base64 PDF data before it goes to the model as a document.

        Returns None when the PDF can be sent, and takes its pages from the
        budget, or returns the reason it cannot be sent. A PDF whose pages
        cannot be counted is sent, as before, and takes nothing.
        """
        try:
            raw = base64.b64decode(data_b64)
        except (binascii.Error, ValueError):
            return "the attachment is not valid base64"
        if b"%PDF-" not in raw[:_HEADER_WINDOW]:
            return "the file does not contain PDF data"
        pages = count_pdf_pages(raw) or 0
        if pages > MAX_PDF_PAGES:
            return (
                f"the PDF has {pages} pages, and a message sends at most "
                f"{MAX_PDF_PAGES} pages of PDF to the model"
            )
        if pages > self.pages_left:
            return (
                f"the PDF has {pages} pages, and with the PDFs before it in "
                f"this message that is more than the {MAX_PDF_PAGES} pages "
                "of PDF that a message sends to the model"
            )
        self.pages_left -= pages
        return None

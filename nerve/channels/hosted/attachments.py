"""Attachments of hosted events: read them, save them, and turn them into prompt input.

Nerve reads each file of up to :data:`MAX_FILE_BYTES` and saves it in the
workspace, and the file's line in the prompt names the saved path. The
prompt rules follow the self-hosted Slack channel. Text files are put in the
prompt text, images and PDFs become base64 blocks, ZIP files are unpacked
one level by :func:`extract_zip`, and any other file gets a metadata line
only. A file that is too large for the prompt keeps its line and its path,
and the agent can open the saved file with its tools. Nerve never reads more
than the limits below, also when the event does not give the size. File
names and media types are the sender's text: each shows on one line.
"""

from __future__ import annotations

import base64
import codecs
from pathlib import Path
from typing import Awaitable, Callable

from nerve.agent.backends.images import MAX_IMAGE_BYTES
from nerve.channels.archives import IMAGE_EXT_TO_MIME, MAX_TEXT_SIZE, TEXT_EXTENSIONS, extract_zip
from nerve.channels.hosted.contract.model import AttachmentReference
from nerve.channels.uploads import label_text

# The self-hosted per-file limit, and the largest file that the gateway
# delivers from a mail. A file larger than one transfer is read in ranges.
MAX_FILE_BYTES = 20_000_000
# The bytes that Nerve reads for the files of one message together: room
# for two files of the largest size.
MAX_MESSAGE_BYTES = 48_000_000
# What the files of one message put into the prompt together: the UTF-8
# bytes of inline text, the bytes of image and PDF blocks, and what a ZIP
# file shows. The base64 text of the blocks is 4/3 of the bytes, so one
# message gives at most about 22.4 MB, below the model's request limit of
# 32 MB. A turn that joins several messages, and the earlier turns of the
# session, add to the request. A file that does not fit keeps its metadata
# line and its saved path.
MAX_INLINE_BYTES = 16 * 1024 * 1024
# What a ZIP file shows besides the bytes of its entries: its listing, and
# the text of entries that are not UTF-8. The entries get the rest of the
# budget less this room, so that a usual archive still shows when the budget
# is nearly spent.
ZIP_LISTING_ROOM = 64 * 1024
_ZIP_TYPES = ("application/zip", "application/x-zip-compressed")

# Reads up to the given number of bytes of an attachment; ``None`` on failure.
Reader = Callable[[AttachmentReference, int], Awaitable[bytes | None]]
# Saves the bytes of an attachment in the workspace; the path, or ``None`` on failure.
Saver = Callable[[AttachmentReference, bytes], Awaitable[Path | None]]


def _size_text(size: int) -> str:
    return f"{size / 1024:.0f} KB" if size < 1_000_000 else f"{size / 1_000_000:.1f} MB"


def file_label(attachment: AttachmentReference) -> str:
    """Name, size and type on one line for a file in channel history."""
    name = label_text(attachment.name) or "unnamed"
    size = _size_text(attachment.size_bytes) if attachment.size_bytes else "unknown size"
    if 0 < attachment.size_bytes < 1024:
        size = f"{attachment.size_bytes} B"
    return f"{name} ({size}, {label_text(attachment.media_type) or 'unknown type'})"


def identify_file(data: bytes) -> tuple[str, str]:
    """A neutral file name and media type for a file without its history reference."""
    for signature, extension, media_type in (
        (b"%PDF-", "pdf", "application/pdf"),
        (b"\x89PNG\r\n\x1a\n", "png", "image/png"),
        (b"\xff\xd8\xff", "jpg", "image/jpeg"),
        ((b"GIF87a", b"GIF89a"), "gif", "image/gif"),
        ((b"PK\x03\x04", b"PK\x05\x06", b"PK\x07\x08"), "zip", "application/zip"),
    ):
        if data.startswith(signature):
            return f"attachment.{extension}", media_type

    sample = data[:8192]
    if b"\x00" not in sample:
        try:
            codecs.getincrementaldecoder("utf-8")().decode(sample, final=len(sample) == len(data))
        except UnicodeDecodeError:
            pass
        else:
            return "attachment.txt", "text/plain"
    return "attachment.bin", "application/octet-stream"


def _kind(name: str, media_type: str) -> str:
    extension = f".{name.rsplit('.', 1)[-1].lower()}" if "." in name else ""
    if media_type.startswith("text/") or extension in TEXT_EXTENSIONS:
        return "text"
    if media_type in IMAGE_EXT_TO_MIME.values() or extension in IMAGE_EXT_TO_MIME:
        return "image"
    if media_type == "application/pdf" or extension == ".pdf":
        return "pdf"
    if extension == ".zip" or media_type in _ZIP_TYPES:
        return "zip"
    return ""


def _image_type(name: str, media_type: str) -> str:
    """The media type of an image: the given one when it names a known image type."""
    if media_type in IMAGE_EXT_TO_MIME.values():
        return media_type
    extension = f".{name.rsplit('.', 1)[-1].lower()}" if "." in name else ""
    return IMAGE_EXT_TO_MIME.get(extension, "image/png")


async def extract_attachments(
    attachments: tuple[AttachmentReference, ...], read: Reader, save: Saver,
) -> tuple[str, list[dict[str, str]]]:
    """Read and save *attachments*, and return ``(context_text, blocks)``.

    Each file is read up to :data:`MAX_FILE_BYTES`, or up to one byte past
    it when the event does not give the size, so a file that is too large is
    refused, not cut. A file that ends before the size that the event gives
    is not complete. Each complete file is saved, and its line names the
    saved path. When a read fails, the file gets its metadata line only.

    Two budgets bound one message. The reads take at most
    :data:`MAX_MESSAGE_BYTES`: a read takes its whole length before it starts
    and gives back what it did not bring, so the ranges of a read that fails
    still count. The prompt takes at most :data:`MAX_INLINE_BYTES` from the
    files, in their order, counted as they show: text after its decode, a
    ZIP file with its listing and its content.
    """
    parts: list[str] = []
    blocks: list[dict[str, str]] = []
    budget = MAX_MESSAGE_BYTES
    inline = MAX_INLINE_BYTES
    for attachment in attachments:
        name = label_text(attachment.name) or "unnamed"
        media_type = label_text(attachment.media_type)
        size = attachment.size_bytes
        meta = f"[File: {name} ({_size_text(size)}, {media_type or 'unknown type'})]"
        if size > MAX_FILE_BYTES:
            parts.append(f"{meta}\n(Too large or not downloadable)")
            continue
        # One byte more than the limit tells a file of unknown size that is
        # too large from one that fits.
        length = size or MAX_FILE_BYTES + 1
        if length > budget:
            parts.append(f"{meta}\n(Skipped: the message's files are too large together)")
            continue
        budget -= length
        data = await read(attachment, length)
        if data is not None:
            budget += length - len(data)
        if data is None or (size and len(data) != size):
            parts.append(meta)
            continue
        if len(data) > MAX_FILE_BYTES:
            parts.append(f"{meta}\n(Too large or not downloadable)")
            continue
        saved = await save(attachment, data)
        head = f"{meta}\n[Saved to {saved}]" if saved is not None else meta
        kind = _kind(name, media_type)
        too_large = f"{head}\n(Too large to inline: {_size_text(len(data))})"
        if kind == "zip":
            zip_blocks, zip_text = extract_zip(data, head, inline - ZIP_LISTING_ROOM)
            cost = len(zip_text.encode("utf-8")) + sum(len(block["data"]) * 3 // 4 for block in zip_blocks)
            if cost > inline:
                parts.append(too_large)
            else:
                inline -= cost
                blocks.extend(zip_blocks)
                parts.append(zip_text)
        elif kind == "text" and len(data) > MAX_TEXT_SIZE:
            parts.append(f"{head}\n(Text file too large to inline: {_size_text(len(data))})")
        elif not kind:
            parts.append(head)
        elif kind == "text":
            # A byte that is not UTF-8 shows as U+FFFD, three bytes.
            content = data.decode("utf-8", errors="replace")
            cost = len(content.encode("utf-8"))
            if cost > inline:
                parts.append(too_large)
            else:
                inline -= cost
                parts.append(f"{head}\n```\n{content}\n```")
        elif len(data) > inline or (kind == "image" and len(data) > MAX_IMAGE_BYTES):
            parts.append(too_large)
        else:
            inline -= len(data)
            block = {
                "type": "base64",
                "media_type": "application/pdf" if kind == "pdf" else _image_type(name, media_type),
                "data": base64.b64encode(data).decode("utf-8"),
            }
            if kind == "pdf" and saved is not None:
                # A backend without PDF input names the saved copy instead.
                block["path"] = str(saved)
            blocks.append(block)
            parts.append(head)
    return "\n".join(parts), blocks


__all__ = [
    "MAX_FILE_BYTES", "MAX_INLINE_BYTES", "MAX_MESSAGE_BYTES", "ZIP_LISTING_ROOM", "Reader", "Saver",
    "extract_attachments", "file_label", "identify_file",
]

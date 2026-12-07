"""Attachments of hosted events: read them, save them, and turn them into prompt input.

Nerve reads each file of up to :data:`MAX_FILE_BYTES` and saves it in the
workspace, and the file's line in the prompt names the saved path. The
prompt rules follow the self-hosted Slack channel. Text files are put in the
prompt text, images and PDFs become base64 blocks, ZIP files are unpacked
one level by :func:`extract_zip`, and any other file gets a metadata line
only. An image or a PDF that is too large for the model is a metadata line,
and the agent can open the saved file with its tools. Nerve never reads more
than the limits below, also when the event does not give the size.
"""

from __future__ import annotations

import base64
from pathlib import Path
from typing import Awaitable, Callable

from nerve.agent.backends.images import MAX_IMAGE_BYTES
from nerve.channels.archives import IMAGE_EXT_TO_MIME, MAX_TEXT_SIZE, TEXT_EXTENSIONS, extract_zip
from nerve.channels.hosted.contract.model import AttachmentReference

# The self-hosted per-file limit, and the largest file that the gateway
# delivers from a mail. A file larger than one transfer is read in ranges.
MAX_FILE_BYTES = 20_000_000
# All files of one message together, with the content unpacked from ZIP
# files: room for two files of the largest size and for that content.
MAX_MESSAGE_BYTES = 48_000_000
# The largest PDF that goes into the prompt as a block. Its base64 text, 4/3
# of the bytes, must fit the model's request of 32 MB with the rest of the
# session. A larger PDF is a saved file with its metadata line.
MAX_PDF_BYTES = 16 * 1024 * 1024
_ZIP_TYPES = ("application/zip", "application/x-zip-compressed")

# Reads up to the given number of bytes of an attachment; ``None`` on failure.
Reader = Callable[[AttachmentReference, int], Awaitable[bytes | None]]
# Saves the bytes of an attachment in the workspace; the path, or ``None`` on failure.
Saver = Callable[[AttachmentReference, bytes], Awaitable[Path | None]]


def _size_text(size: int) -> str:
    return f"{size / 1024:.0f} KB" if size < 1_000_000 else f"{size / 1_000_000:.1f} MB"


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
    refused, not cut. Each file that is read is saved, and its line names the
    saved path. When a read fails, the file gets its metadata line only. The
    message budget counts the bytes read and also the content unpacked from
    a ZIP file.
    """
    parts: list[str] = []
    blocks: list[dict[str, str]] = []
    budget = MAX_MESSAGE_BYTES
    for attachment in attachments:
        name = attachment.name or "unnamed"
        media_type = attachment.media_type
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
        data = await read(attachment, length)
        if data is None:
            parts.append(meta)
            continue
        budget -= len(data)
        if len(data) > MAX_FILE_BYTES:
            parts.append(f"{meta}\n(Too large or not downloadable)")
            continue
        saved = await save(attachment, data)
        head = f"{meta}\n[Saved to {saved}]" if saved is not None else meta
        kind = _kind(name, media_type)
        if kind == "text":
            if len(data) > MAX_TEXT_SIZE:
                parts.append(f"{head}\n(Text file too large to inline: {_size_text(len(data))})")
            else:
                parts.append(f"{head}\n```\n{data.decode('utf-8', errors='replace')}\n```")
        elif kind == "zip":
            zip_blocks, zip_text = extract_zip(data, head)
            budget -= len(zip_text.encode("utf-8")) + sum(
                len(block["data"]) * 3 // 4 for block in zip_blocks
            )
            blocks.extend(zip_blocks)
            parts.append(zip_text)
        elif kind == "image" and len(data) > MAX_IMAGE_BYTES:
            parts.append(f"{head}\n(Image too large to inline: {_size_text(len(data))})")
        elif kind == "pdf" and len(data) > MAX_PDF_BYTES:
            parts.append(f"{head}\n(PDF too large to inline: {_size_text(len(data))})")
        elif kind:
            blocks.append({
                "type": "base64",
                "media_type": "application/pdf" if kind == "pdf" else _image_type(name, media_type),
                "data": base64.b64encode(data).decode("utf-8"),
            })
            parts.append(head)
        else:
            parts.append(head)
    return "\n".join(parts), blocks


__all__ = [
    "MAX_FILE_BYTES", "MAX_MESSAGE_BYTES", "MAX_PDF_BYTES", "Reader", "Saver", "extract_attachments",
]

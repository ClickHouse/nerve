"""Files that the chat channels save in a session's upload directory.

A channel saves a file that a person sends in
``<workspace>/.uploads/<session id>/``, as the web UI saves an upload. The
name of the file comes from the sender, so it is made safe first: it must
not climb out of the directory, hide what it is, or overrun the file name
limit.

``send_file`` and ``send_image`` keep a copy of an image that they send in
the same directory (:func:`keep_sent_copy`), so that the message shows the
image as it was sent, also after the file changes.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import os
import re
import uuid
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

# Room for a saved file's name in bytes: with the 17-byte id prefix and the
# 14-byte suffix of its temporary file it fits the common 255-byte limit.
MAX_SAVED_NAME_BYTES = 180
# Separators, control characters (C0 and C1), and the line and paragraph
# separators, which would break the line that names the saved path.
_UNSAFE_NAME_CHARS = re.compile(r"[\x00-\x1f\x7f-\x9f\u2028\u2029/\\]")
# Invisible characters that make a name read as something else: zero-width
# and direction marks, bidi embeddings, overrides and isolates, the BOM.
INVISIBLE_CHARS = re.compile("[\u200b-\u200f\u202a-\u202e\u2066-\u2069\ufeff]")


def safe_file_name(name: str | None, default: str) -> str:
    """*name* as one file name: no separators or control characters, bounded.

    The name comes from the sender (a forwarded document keeps its original
    name), so it must not climb out of the upload directory or overrun the
    file name limit. The extension survives the cut.
    """
    name = _UNSAFE_NAME_CHARS.sub("_", INVISIBLE_CHARS.sub("", (name or "").strip()))
    if name.strip("._ ") == "":
        name = default
    if len(name.encode("utf-8")) <= MAX_SAVED_NAME_BYTES:
        return name
    stem, ext = os.path.splitext(name)
    if len(ext.encode("utf-8")) > 16:
        stem, ext = name, ""
    budget = MAX_SAVED_NAME_BYTES - len(ext.encode("utf-8"))
    stem = stem.encode("utf-8")[:budget].decode("utf-8", errors="ignore")
    return stem + ext


def label_text(value: Any) -> str:
    """Sender-given text (a file name, a title) fit for one line of the turn.

    Line breaks and control characters (C0 and C1) become spaces and
    invisible characters go, so the text cannot start a line of its own,
    such as a forged ``[Saved to …]``.
    """
    if not isinstance(value, str):
        return ""
    value = INVISIBLE_CHARS.sub("", value)
    return " ".join(re.sub(r"[\x00-\x1f\x7f-\x9f]", " ", value).split())


def write_saved_file(path: Path, data: bytes) -> None:
    """Write *data* to *path* whole: through a temporary file, then renamed."""
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_name(f"{path.name}.{uuid.uuid4().hex[:8]}.part")
    try:
        partial.write_bytes(data)
        os.replace(partial, path)
    except BaseException:
        partial.unlink(missing_ok=True)
        raise


# The images that the web chat shows in a message (``SendFileBlock``), by
# suffix, with the media type of their copy.
SENT_IMAGE_TYPES = {
    ".png": "image/png", ".jpg": "image/jpeg", ".jpeg": "image/jpeg", ".gif": "image/gif",
    ".webp": "image/webp", ".avif": "image/avif", ".svg": "image/svg+xml",
}
# The largest image that send_file keeps a copy of: the size limit of an
# upload of the web UI. A larger image shows from its path.
MAX_SENT_COPY_BYTES = 20 * 1024 * 1024
# The bytes of all copies together. A new copy over it deletes the oldest
# copies, and their messages show the file from its path.
MAX_SENT_COPIES_BYTES = 1024 * 1024 * 1024
# The ``file_type`` of a copy in ``uploaded_files``. It is no "image": no
# message attaches a copy as an upload of the person.
SENT_COPY_FILE_TYPE = "sent"
# The end of a send_file result that names the copy. It is the last
# sentence, after the file name, so a file name cannot name a copy. The web
# chat (``SendFileBlock.tsx``) reads the same sentence.
_SENT_COPY = re.compile(r" The chat keeps copy ([0-9a-f]{16})\.\Z")


def sent_copy_note(copy_id: str) -> str:
    """The sentence that a send_file result ends with when it kept a copy."""
    return f" The chat keeps copy {copy_id}."


def sent_copy_id(result: str) -> str | None:
    """The ID of the copy that a send_file result names, or None."""
    match = _SENT_COPY.search(result.rstrip())
    return match.group(1) if match else None


def _read_bounded(path: Path, limit: int) -> bytes | None:
    """The bytes of *path*, or None when it has more than *limit* bytes."""
    with open(path, "rb") as source:
        data = source.read(limit + 1)
    return None if len(data) > limit else data


async def _remove_oldest_copies(db: Any, kept: str) -> None:
    """Delete the oldest copies while all copies have more than
    :data:`MAX_SENT_COPIES_BYTES`. The copy *kept* stays. A failure only
    leaves the copies as they are."""
    try:
        excess = await db.uploaded_files_bytes(SENT_COPY_FILE_TYPE) - MAX_SENT_COPIES_BYTES
        if excess <= 0:
            return
        for record in await db.oldest_uploaded_files(SENT_COPY_FILE_TYPE, 1000):
            if excess <= 0:
                break
            if record["id"] == kept:
                continue
            await asyncio.to_thread(Path(record["disk_path"]).unlink, missing_ok=True)
            await db.delete_uploaded_file(record["id"])
            excess -= record["file_size"] or 0
    except Exception as e:
        logger.warning("send_file deleted no old copies: %s", e)


async def keep_sent_copy(
    db: Any, workspace: Path, session_id: str, asked: str, patterns: list[str],
) -> str | None:
    """Keep a copy of the image that send_file sends from *asked* in *session_id*.

    Only of a file that ``GET /api/files/download`` serves for *asked*:
    a file that ``files.exclude`` (*patterns*) hides gets no copy. The copy
    goes to ``<workspace>/.uploads/<session id>/`` and into
    ``uploaded_files``, like an upload, so deleting the session deletes it.
    Its ID comes from the session, the file name and the bytes: a second
    send of the same file keeps no second copy, and a send after a change
    keeps a new one. Returns the ID, or None: the file is no image of the
    chat, is hidden or too large, the session does not exist, or the save
    failed. Then the message shows the file from its path.
    """
    from nerve.gateway.routes.files import download_target, session_upload_dir

    name_of_asked = Path(asked).name
    try:
        path = download_target(workspace, asked, patterns)
        media_type = SENT_IMAGE_TYPES.get(path.suffix.lower()) if path is not None else None
        if path is None or media_type is None or db is None:
            return None
        if await db.get_session(session_id) is None:
            return None
        directory = session_upload_dir(session_id, workspace)
        if directory is None:
            return None
        data = await asyncio.to_thread(_read_bounded, path, MAX_SENT_COPY_BYTES)
        if data is None:
            return None
        name = safe_file_name(path.name, f"image{path.suffix.lower()}")
        digest = hashlib.sha256(data).hexdigest()
        file_id = hashlib.sha256(
            f"sent:{session_id}:{name}:{digest}".encode("utf-8"),
        ).hexdigest()[:16]
        record = await db.get_uploaded_file(file_id)
        # The recorded name, in this workspace: it may have moved since.
        target = directory / (Path(record["disk_path"]).name if record else f"{file_id}_{name}")
        if record and target.is_file():
            return file_id
        await asyncio.to_thread(write_saved_file, target, data)
        if record is None:
            try:
                await db.save_uploaded_file(
                    file_id=file_id, session_id=session_id, filename=name,
                    media_type=media_type, file_type=SENT_COPY_FILE_TYPE,
                    file_size=len(data), disk_path=str(target),
                )
            except Exception:
                # Two sends of one file at once: the other one recorded it.
                if await db.get_uploaded_file(file_id) is None:
                    # Unrecorded, nothing would ever delete it.
                    target.unlink(missing_ok=True)
                    raise
            await _remove_oldest_copies(db, file_id)
        return file_id
    except Exception as e:
        logger.warning("send_file kept no copy of %s: %s", name_of_asked, e)
        return None


__all__ = [
    "INVISIBLE_CHARS",
    "MAX_SAVED_NAME_BYTES",
    "MAX_SENT_COPIES_BYTES",
    "MAX_SENT_COPY_BYTES",
    "SENT_COPY_FILE_TYPE",
    "SENT_IMAGE_TYPES",
    "keep_sent_copy",
    "label_text",
    "safe_file_name",
    "sent_copy_id",
    "sent_copy_note",
    "write_saved_file",
]

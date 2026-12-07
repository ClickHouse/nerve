"""Files that the chat channels save in a session's upload directory.

A channel saves a file that a person sends in
``<workspace>/.uploads/<session id>/``, as the web UI saves an upload. The
name of the file comes from the sender, so it is made safe first: it must
not climb out of the directory, hide what it is, or overrun the file name
limit.
"""

from __future__ import annotations

import os
import re
import uuid
from pathlib import Path

# Room for a saved file's name in bytes: with the 17-byte id prefix and the
# 14-byte suffix of its temporary file it fits the common 255-byte limit.
MAX_SAVED_NAME_BYTES = 180
_UNSAFE_NAME_CHARS = re.compile(r"[\x00-\x1f\x7f/\\]")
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


__all__ = [
    "INVISIBLE_CHARS",
    "MAX_SAVED_NAME_BYTES",
    "safe_file_name",
    "write_saved_file",
]

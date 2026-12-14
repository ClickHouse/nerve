"""The files of a version of the skills library.

One rule for the archive of a version (``nerve/skills/library.py``), the
cache folder that Nerve unpacks it into, and the candidate of a proposal
(``nerve/skills/library_proposals.py``).

- A version has 1 to :data:`MAX_FILES` files. ``SKILL.md`` is at the root.
- Each other path has 1 to :data:`MAX_PATH_SEGMENTS` segments joined by
  ``/``; the file name is one of them. Each segment matches
  :data:`SEGMENT_RE`, so ``.`` and ``..`` are not segments. A path has at
  most :data:`MAX_PATH_BYTES` bytes.
- The file name ends with a suffix of :data:`TEXT_SUFFIXES` or of
  :data:`IMAGE_TYPES`, in lower case.
- No segment other than the root file is ``SKILL.md``, in any case.
- The kind of a file comes from its path only (:func:`file_kind`):
  :data:`KIND_TEXT` or :data:`KIND_IMAGE`.
- A file has at most :data:`MAX_FILE_BYTES` bytes. A text file is UTF-8
  with no NUL byte, and can be empty. An image is not empty, and its bytes
  start with the signature of the type of its suffix. Nerve parses nothing
  else of an image.
- In JSON, the ``content`` of a file is a string: the text of a text file,
  the standard base64 of the bytes of an image (:func:`wire_content`).
"""

from __future__ import annotations

import base64
import re

SKILL_FILE = "SKILL.md"
MAX_FILES = 64
MAX_FILE_BYTES = 128 * 1024
MAX_PATH_BYTES = 100
# The most segments of a file path, the file name included. A folder has
# one segment less.
MAX_PATH_SEGMENTS = 5
# One segment of a path: no leading dot, so never "." or "..".
SEGMENT_RE = re.compile(r"[A-Za-z0-9_][A-Za-z0-9._-]*")

KIND_TEXT = "text"
KIND_IMAGE = "image"
TEXT_SUFFIXES = (".md", ".svg")
_PNG = ("PNG", re.compile(rb"\x89PNG\r\n\x1a\n"))
_JPEG = ("JPEG", re.compile(rb"\xff\xd8\xff"))
_GIF = ("GIF", re.compile(rb"GIF8[79]a"))
_WEBP = ("WebP", re.compile(rb"RIFF.{4}WEBP", re.DOTALL))
# Each suffix of an image: the name of its type, and the signature that the
# bytes of such an image start with.
IMAGE_TYPES: dict[str, tuple[str, re.Pattern[bytes]]] = {
    ".png": _PNG, ".jpg": _JPEG, ".jpeg": _JPEG, ".gif": _GIF, ".webp": _WEBP,
}


def _suffix(path: str) -> str:
    """The suffix of the last segment of ``path``, ``""`` when it has none.
    A name that starts with its only dot has no suffix."""
    name = path.rsplit("/", 1)[-1]
    dot = name.rfind(".")
    return name[dot:] if dot > 0 else ""


def file_kind(path: str) -> str | None:
    """The kind of the file ``path``, from its suffix: :data:`KIND_TEXT`
    for ``SKILL.md``, ``.md`` and ``.svg``, :data:`KIND_IMAGE` for a suffix
    of :data:`IMAGE_TYPES`, ``None`` for another suffix. The compare is
    exact, so ``.MD`` and ``.PNG`` have no kind. The path is not checked."""
    suffix = _suffix(path)
    if suffix in TEXT_SUFFIXES:
        return KIND_TEXT
    if suffix in IMAGE_TYPES:
        return KIND_IMAGE
    return None


def path_allowed(path: str, *, folder: bool = False) -> bool:
    """Whether a version can have a file (or, with ``folder``, a folder)
    at ``path``. A folder has 1 to ``MAX_PATH_SEGMENTS - 1`` segments."""
    if len(path.encode("utf-8", "surrogateescape")) > MAX_PATH_BYTES:
        return False
    segments = path.split("/")
    if not all(SEGMENT_RE.fullmatch(segment) for segment in segments):
        return False
    if not folder and path == SKILL_FILE:
        return True
    if any(segment.lower() == SKILL_FILE.lower() for segment in segments):
        return False
    if folder:
        return len(segments) < MAX_PATH_SEGMENTS
    return len(segments) <= MAX_PATH_SEGMENTS and file_kind(path) is not None


def content_problem(path: str, content: bytes) -> str | None:
    """Why ``content`` cannot be the content of the file ``path``, as words
    that follow the name of the file (``"is not UTF-8 text"``); ``None``
    when it can. The words never hold the path or the content."""
    if len(content) > MAX_FILE_BYTES:
        return f"is larger than {MAX_FILE_BYTES} bytes"
    if file_kind(path) == KIND_IMAGE:
        name, signature = IMAGE_TYPES[_suffix(path)]
        if not content:
            return "is an empty image"
        if signature.match(content) is None:
            return f"does not start with the signature of a {name} image"
        return None
    try:
        content.decode("utf-8")
    except UnicodeDecodeError:
        return "is not UTF-8 text"
    if b"\x00" in content:
        return "has a NUL byte"
    return None


def wire_content(path: str, content: str | bytes) -> str:
    """The JSON ``content`` string of the file ``path``: for an image (its
    bytes), the standard base64 of the bytes (RFC 4648 section 4, with
    padding and no line breaks); for a text file (its text, or its UTF-8
    bytes), the text."""
    if file_kind(path) == KIND_IMAGE:
        return base64.b64encode(content).decode("ascii")
    return content if isinstance(content, str) else content.decode("utf-8")

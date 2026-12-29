"""Bounded ZIP unpacking, shared by the chat channels.

Slack and Telegram both accept an attached archive and both cap the file
they download. That cap is on the *compressed* bytes, so it says nothing
about what the archive expands to: a few megabytes of zeros expand to
gigabytes, and reading them into base64 blocks exhausts the daemon.

Every limit here is checked against the archive's own directory before any
entry is read, and the read itself is bounded as well, because a ZIP header
can under-report an entry's size. An entry past a limit is refused with a
line saying so; nothing is silently cut short.

What the archive holds is told in notes (:mod:`nerve.notes`). The names and
the texts of its entries are the sender's, so they are defused here.
"""

from __future__ import annotations

import base64
import io
import logging
import zipfile

from nerve import notes
from nerve.channels.uploads import label_text

logger = logging.getLogger(__name__)

TEXT_EXTENSIONS: frozenset[str] = frozenset({
    ".txt", ".py", ".js", ".ts", ".jsx", ".tsx", ".json", ".yaml", ".yml",
    ".toml", ".xml", ".html", ".htm", ".css", ".scss", ".less",
    ".md", ".rst", ".csv", ".tsv", ".sql", ".sh", ".bash", ".zsh",
    ".rb", ".go", ".rs", ".java", ".kt", ".c", ".cpp", ".h", ".hpp",
    ".swift", ".lua", ".r", ".m", ".pl", ".php", ".env", ".ini", ".cfg",
    ".conf", ".log", ".diff", ".patch", ".vue", ".svelte",
})

IMAGE_EXT_TO_MIME: dict[str, str] = {
    ".jpg": "image/jpeg", ".jpeg": "image/jpeg",
    ".png": "image/png", ".gif": "image/gif", ".webp": "image/webp",
}

# Inline text budget for the whole archive.
MAX_TEXT_SIZE = 512 * 1024
# Files in one archive. A directory listing longer than this is a machine
# dump, not something a person meant to show the agent.
MAX_ENTRIES = 100
# Uncompressed bytes for one entry, and for the archive as a whole.
# Images and PDFs reach the model as base64, which is 4/3 of the bytes
# read, so the total is set from what the prompt can carry after that
# expansion. The channels cap the download at about 20 MB of compressed
# bytes, which says nothing about what the archive expands to.
MAX_ENTRY_SIZE = 5_000_000
MAX_TOTAL_SIZE = 12_000_000
# Uncompressed / compressed for one entry, checked only above RATIO_FLOOR.
# Small files reach a high ratio for ordinary reasons, such as generated
# code or a log of one repeated line, and refusing those loses real
# content. MAX_ENTRY_SIZE and MAX_TOTAL_SIZE already bound what any entry
# adds to the prompt, so the ratio only has to catch the large entries.
MAX_RATIO = 100
RATIO_FLOOR = 1_000_000


class _EntryTooLarge(Exception):
    """An entry produced more bytes than its directory record promised."""


def _read_bounded(zf: zipfile.ZipFile, info: zipfile.ZipInfo, limit: int) -> bytes:
    """Read one entry, refusing more than *limit* bytes.

    The bound is on what comes out, not only on the size the central
    directory declares, so the caller's budget holds even for an archive
    whose records do not describe its contents.
    """
    with zf.open(info) as handle:
        raw = handle.read(limit + 1)
    if len(raw) > limit:
        raise _EntryTooLarge(info.filename)
    return raw


def _listed(info: zipfile.ZipInfo, remark: str = "") -> str:
    """The line of an entry in the listing. ``remark``: what it is, or why
    it was not read."""
    line = f"- {label_text(info.filename)} ({info.file_size} bytes)"
    return f"{line} {remark}" if remark else line


def _invalid(meta_line: str) -> str:
    return f"{meta_line}\n{notes.file('archive', left_out='invalid or corrupted')}"


def extract_zip(
    data: bytes, meta_line: str, budget: int = MAX_TOTAL_SIZE,
) -> tuple[list[dict[str, str]], str]:
    """Unpack a ZIP one level — text inline, images and PDFs as blocks.

    Returns ``(content_blocks, context_text)``. ``meta_line`` is the caller's
    note of the archive and heads the context text as it is: the caller has
    defused what the sender wrote in it. A note with the number of entries
    and the listing as one quote follow, then each inlined text entry with a
    note of its own. The entries read are at most *budget* bytes together,
    and never more than :data:`MAX_TOTAL_SIZE`. Entry names are the sender's
    text: the listing shows each one on one line (:func:`label_text`), and
    the logs give sizes only.
    """
    budget = min(budget, MAX_TOTAL_SIZE)
    buf = io.BytesIO(data)
    if not zipfile.is_zipfile(buf):
        return [], _invalid(meta_line)
    buf.seek(0)

    blocks: list[dict[str, str]] = []
    # The entries that are not inlined, one line each, and the notes of the
    # inlined ones.
    listing: list[str] = []
    inlined: list[str] = []
    try:
        with zipfile.ZipFile(buf) as zf:
            entries = [
                i for i in zf.infolist()
                if not i.is_dir() and not i.filename.startswith("__MACOSX/")
            ]
            if len(entries) > MAX_ENTRIES:
                refused = notes.file(
                    "archive", f"{len(entries)} entries",
                    left_out=f"more than {MAX_ENTRIES} entries",
                )
                return [], f"{meta_line}\n{refused}"

            total_text = 0
            total_read = 0
            for info in entries:
                name = info.filename
                size = info.file_size
                ext = ""
                if "." in name.rsplit("/", 1)[-1]:
                    ext = "." + name.rsplit(".", 1)[-1].lower()
                wanted = ext in TEXT_EXTENSIONS or ext in IMAGE_EXT_TO_MIME or ext == ".pdf"

                if not wanted:
                    listing.append(_listed(info))
                    continue

                # Every bound below is read off the central directory, so a
                # refusal costs nothing but the listing itself.
                if size > MAX_ENTRY_SIZE:
                    listing.append(_listed(info, "too large to read"))
                    continue
                if (
                    size > RATIO_FLOOR
                    and info.compress_size
                    and size / info.compress_size > MAX_RATIO
                ):
                    logger.warning(
                        "Refusing a ZIP entry: %d bytes from %d compressed",
                        size, info.compress_size,
                    )
                    listing.append(_listed(info, "compression ratio too high"))
                    continue
                # The type-specific budget is checked first so a refusal names
                # the limit the entry actually hit.
                if ext in TEXT_EXTENSIONS and total_text + size > MAX_TEXT_SIZE:
                    listing.append(_listed(info, "text, too large to inline"))
                    continue
                if total_read + size > budget:
                    listing.append(_listed(info, "archive size budget spent"))
                    continue

                try:
                    raw = _read_bounded(zf, info, size)
                except _EntryTooLarge:
                    logger.warning(
                        "Refusing a ZIP entry: it expands past the %d bytes "
                        "its header declares", size,
                    )
                    listing.append(_listed(info, "larger than it declares"))
                    continue
                except RuntimeError:
                    # A password-protected archive fails the same way on
                    # every entry, so it is reported once, below.
                    raise
                except Exception:
                    listing.append(_listed(info, "read error"))
                    continue
                total_read += len(raw)

                if ext in TEXT_EXTENSIONS:
                    total_text += len(raw)
                    inlined.append(notes.file(
                        "archive entry", f"{size} bytes", name=name,
                        inline=raw.decode("utf-8", errors="replace"),
                    ))
                else:
                    is_pdf = ext == ".pdf"
                    blocks.append({
                        "type": "base64",
                        "media_type": (
                            "application/pdf" if is_pdf else IMAGE_EXT_TO_MIME[ext]
                        ),
                        "data": base64.b64encode(raw).decode("utf-8"),
                    })
                    listing.append(_listed(info, "PDF" if is_pdf else "image"))
    except zipfile.BadZipFile:
        return [], _invalid(meta_line)
    except RuntimeError as e:
        # Password-protected archives.
        # The error names an entry.
        failed = notes.file("archive", left_out="cannot extract")
        return [], f"{meta_line}\n{failed}\n{notes.quote(str(e))}"

    parts = [meta_line, notes.note("file", f"archive, {len(entries)} entries")]
    if listing:
        parts.append(notes.quote("\n".join(listing)))
    return blocks, "\n".join([*parts, *inlined])

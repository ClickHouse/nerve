"""Share a chat, or one answer of it, as an artifact.

A person shares a chat from the web panel. The runtime exports the rows of
the chat as data (``SharedChat``, format 1), writes a bundle with that data,
the chat as Markdown, the images and the pictures, and publishes the bundle
with :func:`nerve.artifacts.publish.publish_artifact`. The kit page
``nerve-kit/chat.js`` draws the data in the content frame of the viewer with
the message components of the chat.

This module is the one place that decides what goes into a share. Each
block of the data is made field by field from the allowlist below; no
stored block is copied:

- a user message: its text (the ``content`` column), its images, and one
  line for each other file;
- an assistant message: its text blocks, one line for each tool call (the
  tool name and the state, never the input or the output), its images, one
  line for each other file, and the wakeup marker;
- Nerve's ``publish_artifact``: a new result text of two lines (the title
  and the version, the viewer address) when the stored result has them;
- Nerve's ``send_file`` of an image: an image block, with the file copied:
  the copy that ``send_file`` kept when its result names one, else the
  file at its path.

Thinking, the ``auto``, ``model_change`` and ``library_decision`` markers,
the data of MCP apps, workflow snapshots, agent records and every unknown
block type or field never go into a share. The ``thinking`` column is never
read.

Images are only files of the uploads of the session
(``<workspace>/.uploads/<session>/``) and files below the workspace that
``send_file`` sent. Each is opened below the workspace without following a
link (the rules of ``_open_below`` in ``bundle.py``). A path outside the
workspace or through a link is a line with the note ``outside``; a file that
is not there is ``missing``.

The diagrams and charts of the chat (``mermaid``, ``vega-lite``, ``vega``
and ``svg`` fences) go into a share as SVG pictures that the browser of the
person draws with the renderers of the chat. The fence scanner finds them
here, the browser draws the ones that the prepare step lists, and the
share keeps a picture only for a fence of the export.

Before a person shares, :func:`scan_tokens` counts what looks like a
credential in the texts of the share. The answer has counts only; no value
goes into an answer or a log.

The bundle is written in a staging folder of its own in the state
directory (``~/.nerve/chat-shares/<id>/bundle/``), never in the workspace,
and the folder is removed when the publish ends. A folder that a share left
behind (the process stopped) is removed by a share one hour later.
"""

from __future__ import annotations

import asyncio
import html
import json
import logging
import os
import re
import shutil
import stat
import time
import unicodedata
import uuid
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
from typing import Any

from nerve.artifacts.bundle import (
    IMAGE_SUFFIXES,
    KIT_FOLDER,
    MAX_FILE_BYTES,
    MIB,
    BundleError,
    BundleRefusal,
    _lstat_below,
    _open_below,
    media_type,
)
from nerve.channels.uploads import sent_copy_id

logger = logging.getLogger(__name__)

# --- The format ------------------------------------------------------------

#: The version of the data format.
FORMAT = 1
#: The largest data block of the entry page, in UTF-8 bytes.
MAX_CHAT_DATA_BYTES = 20 * MIB
#: The most image files of one share.
MAX_SHARE_IMAGES = 500
#: The most pictures (diagrams and charts) of one share.
MAX_SHARE_PICTURES = 200
#: The largest picture, in UTF-8 bytes of its SVG text.
MAX_PICTURE_BYTES = 2 * MIB
#: Above this many characters (UTF-16 code units) the chat shows a rich
#: fence as code. ``MAX_RICH_SOURCE_CHARS`` of
#: ``web/src/components/Chat/rich/kinds.ts``.
MAX_RICH_SOURCE_CHARS = 200_000
#: The most bytes of all pictures of one share together, in UTF-8 of
#: their SVG texts.
MAX_SHARE_PICTURE_TOTAL_BYTES = 32 * MIB
#: The largest request body of a share: the pictures and 1 MiB for the
#: rest (the title, the sources, the JSON).
MAX_SHARE_BODY_BYTES = MAX_SHARE_PICTURE_TOTAL_BYTES + MIB
#: The most bytes of the image files of one share together. Each file has
#: the file limit of the platform too.
MAX_SHARE_IMAGE_BYTES = 200 * MIB
#: The longest title. The platform has the same limit.
MAX_TITLE_CHARS = 200
#: A staging folder older than this many seconds belongs to no running
#: share: the next share removes it.
STALE_STAGING_SECONDS = 60 * 60

SCOPE_CHAT = "chat"
SCOPE_ANSWER = "answer"

#: The id of the data block of the entry page.
CHAT_BLOCK_ID = "nerve-kit-chat"
CHAT_SCRIPT = "chat.js"
CHAT_STYLE = "chat.css"
#: The file of the chat as Markdown (the Download of the viewer).
CHAT_MARKDOWN = "chat.md"
IMAGES_FOLDER = "images"
PICTURES_FOLDER = "pictures"
#: The folder of the bundle in its staging folder.
BUNDLE_FOLDER = "bundle"

#: The fence languages that the chat draws, by kind. ``KIND_BY_LANGUAGE``
#: of ``web/src/components/Chat/rich/kinds.ts``.
KIND_BY_LANGUAGE: dict[str, str] = {
    "mermaid": "mermaid",
    "vega-lite": "vega-lite",
    "vegalite": "vega-lite",
    "vega": "vega",
    "svg": "svg",
    "widget": "widget",
}
#: The kinds that are pictures. A widget is not a picture.
PICTURE_KINDS = frozenset({"mermaid", "vega-lite", "vega", "svg"})
WIDGET_KIND = "widget"

#: The notes of a file that is not in a share.
NOTE_NOT_INCLUDED = "not_included"
NOTE_MISSING = "missing"
NOTE_OUTSIDE = "outside"

#: The name of the system actor when the actor table has none, and of a
#: person without a name. ``SYSTEM_ACTOR_NAME`` and ``UNNAMED_ACTOR`` of
#: ``web/src/stores/actorStore.ts``.
SYSTEM_ACTOR_NAME = "Nerve"
UNNAMED_ACTOR = "Unknown"

# --- Errors ----------------------------------------------------------------

SESSION_NOT_FOUND = "session_not_found"
INVALID_SCOPE = "invalid_scope"
TOO_LARGE = "too_large"
INVALID_TITLE = "invalid_arguments"
PERSON_REQUIRED = "person_required"
PERSON_REQUIRED_SENTENCE = "Only a person can share a chat."


class ShareError(Exception):
    """A share that cannot be made: a code, a sentence for a person, and the
    HTTP status of the routes."""

    def __init__(self, code: str, message: str, status: int) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.status = status


def _session_not_found() -> ShareError:
    return ShareError(SESSION_NOT_FOUND, "The chat does not exist.", 404)


def _invalid_scope() -> ShareError:
    return ShareError(INVALID_SCOPE, "The message is not an answer of this chat.", 400)


def _too_large(scope: str, what: str) -> ShareError:
    subject = "This answer" if scope == SCOPE_ANSWER else "The chat"
    advice = "" if scope == SCOPE_ANSWER else " Share one answer instead."
    return ShareError(TOO_LARGE, f"{subject} {what}. A share holds at most that.{advice}", 422)


# --- Texts -----------------------------------------------------------------


def _clean(value: str) -> str:
    """``value`` with each lone surrogate replaced by U+FFFD, so that it is
    valid UTF-8. A browser reads the same text from the data."""
    try:
        value.encode("utf-8")
        return value
    except UnicodeEncodeError:
        return value.encode("utf-16-le", "surrogatepass").decode("utf-16-le", "replace")


def _utf16_length(value: str) -> int:
    """The length of ``value`` as a script in the browser counts it."""
    return len(value.encode("utf-16-le", "surrogatepass")) // 2


def _has_control(value: str) -> bool:
    return any(unicodedata.category(c) == "Cc" for c in value)


# --- Tool names (web/src/utils/toolNames.ts) ------------------------------

_MCP_PREFIX = "mcp__"
_MCP_SEPARATOR = "__"


def _server_end(name: str) -> int:
    if not name.startswith(_MCP_PREFIX):
        return -1
    return name.find(_MCP_SEPARATOR, len(_MCP_PREFIX))


def tool_base_name(name: str) -> str:
    """The tool's own name: ``mcp__nerve__ask_user`` gives ``ask_user``."""
    end = _server_end(name)
    return name[end + len(_MCP_SEPARATOR):] if end > len(_MCP_PREFIX) else name


def tool_server(name: str) -> str | None:
    """The MCP server of a tool, or None for a built-in tool."""
    end = _server_end(name)
    return name[len(_MCP_PREFIX):end] if end > len(_MCP_PREFIX) else None


def _nerve_tool(name: str, base: str) -> bool:
    """True for the Nerve tool ``base`` (server ``nerve``, or no server)."""
    return tool_base_name(name) == base and tool_server(name) in (None, "nerve")


# --- Tool results ----------------------------------------------------------


def result_text(result: Any) -> str:
    """The text of a stored tool result, by the rules of
    ``web/src/utils/extractResultText.ts``: the text blocks of an MCP result
    (a JSON list, or a JSON object with the list in ``content``) without the
    ``agentId:`` and ``<usage>`` blocks; any other text as it is."""
    if isinstance(result, str):
        try:
            parsed = json.loads(result)
        except ValueError:
            return result
    elif isinstance(result, (list, dict)):
        parsed = result
    else:
        return ""
    raw = result if isinstance(result, str) else ""
    if isinstance(parsed, list):
        blocks = parsed
    elif isinstance(parsed, dict) and isinstance(parsed.get("content"), list):
        blocks = parsed["content"]
    else:
        return raw
    texts: list[str] = []
    for block in blocks:
        if not isinstance(block, dict) or block.get("type") != "text":
            continue
        text = block.get("text")
        if not isinstance(text, str):
            return raw
        if text.startswith("agentId:") or text.startswith("<usage>"):
            continue
        texts.append(text)
    return "\n".join(texts)


# The lines of a text as a script with the ``m`` flag sees them.
_LINE_BREAK = re.compile(r"[\n\r\u2028\u2029]")
# ``web/src/components/Chat/tools/publishedArtifact.ts``.
_ADDRESS_LINE = re.compile(r"Viewer address: (\S+)")
_VERSION_LINE = re.compile(r"Published (.*) as version ([0-9]+)\.")
_MAX_SAFE_INTEGER = 2**53 - 1
_MAX_URL_CHARS = 2048


# Characters that end or escape an address in Markdown or in HTML: the
# address goes into ``chat.md`` as ``<address>``.
_ADDRESS_STOP = frozenset('<>"\'`\\')


def _viewer_address(value: str) -> bool:
    """An absolute ``http`` or ``https`` address with a host and no user
    information, of printable ASCII without a space and without
    ``_ADDRESS_STOP``."""
    from urllib.parse import urlsplit

    if (
        len(value) > _MAX_URL_CHARS or not all(0x21 <= ord(c) <= 0x7E for c in value)
        or any(c in _ADDRESS_STOP for c in value)
    ):
        return False
    try:
        parts = urlsplit(value)
        parts.port  # noqa: B018 - raises for a port that is not a number
    except ValueError:
        return False
    return parts.scheme in ("https", "http") and bool(parts.hostname) and "@" not in parts.netloc


def published_result(result: Any, is_error: bool, input_title: Any) -> str | None:
    """The result text of a ``publish_artifact`` call in a share: exactly
    the two lines ``Published "<title>" as version <n>.`` and ``Viewer
    address: <address>``. None when the call failed or the stored result has
    no viewer address, no version, or an address that is not an http(s)
    address. The title is the one of the first line; when that line has no
    title in JSON, the title of the call, as the chat card shows it."""
    if is_error:
        return None
    lines = _LINE_BREAK.split(result_text(result))
    address = next((m.group(1) for line in lines if (m := _ADDRESS_LINE.fullmatch(line))), None)
    published = next((m for line in lines if (m := _VERSION_LINE.fullmatch(line))), None)
    if address is None or published is None or not _viewer_address(address):
        return None
    version = int(published.group(2))
    if not 0 < version <= _MAX_SAFE_INTEGER:
        return None
    try:
        title = json.loads(published.group(1))
    except ValueError:
        title = None
    if not isinstance(title, str) or not title.strip():
        title = input_title.strip() if isinstance(input_title, str) and input_title.strip() else "artifact"
    return f"Published {json.dumps(_clean(title), ensure_ascii=False)} as version {version}.\nViewer address: {address}"


# --- Rich fences -----------------------------------------------------------


@dataclass(frozen=True)
class Fence:
    """A fenced code block at the top level of a text: its kind (a picture
    kind or ``widget``) and its source, as remark gives it."""

    kind: str
    source: str

    @property
    def picture(self) -> bool:
        """True for a fence that can have a picture: a picture kind, and a
        source that the chat draws (not above ``MAX_RICH_SOURCE_CHARS``)."""
        return self.kind in PICTURE_KINDS and _utf16_length(self.source) <= MAX_RICH_SOURCE_CHARS


# ``languageOf`` of ``web/src/components/Chat/MarkdownContent.tsx`` reads
# the language from the class ``language-<lang>``.
_LANGUAGE_CLASS = re.compile(r"language-([A-Za-z0-9_+-]+)")
# A backslash escape of ASCII punctuation, or an entity, in an info string.
_INFO_ESCAPE = re.compile(r"\\([!-/:-@\[-`{-~])|&(?:#[0-9]{1,7}|#[xX][0-9a-fA-F]{1,6}|[A-Za-z][A-Za-z0-9]{1,31});")
_FENCE_RUN = re.compile(r"`{3,}|~{3,}")
_THEMATIC_BREAK = re.compile(r"(?:\*[ \t]*){3,}|(?:-[ \t]*){3,}|(?:_[ \t]*){3,}")
_BULLET = re.compile(r"[-+*](?=[ \t]|$)")
_ORDERED = re.compile(r"([0-9]{1,9})[.)](?=[ \t]|$)")
_ATX_HEADING = re.compile(r"#{1,6}(?:[ \t]|$)")
_LINE_END = re.compile(r"\r\n|\r|\n")


def fence_kind(lang: str) -> str | None:
    """The kind of a fence of the info string word ``lang``, as the chat
    finds it (``richKindFor`` of ``rich/kinds.ts``), or None."""
    if not lang:
        return None
    match = _LANGUAGE_CLASS.search("language-" + lang)
    return KIND_BY_LANGUAGE.get(match.group(1).lower()) if match else None


def _unescape_info(info: str) -> str:
    def one(match: re.Match[str]) -> str:
        return match.group(1) if match.group(1) is not None else html.unescape(match.group(0))

    return _INFO_ESCAPE.sub(one, info)


def _lines(text: str) -> list[tuple[str, str]]:
    """The lines of ``text`` with their line ends (``\\n``, ``\\r\\n`` or
    ``\\r``). The end of the text after a last line end is no line."""
    lines: list[tuple[str, str]] = []
    start = 0
    for match in _LINE_END.finditer(text):
        lines.append((text[start:match.start()], match.group(0)))
        start = match.end()
    if start < len(text):
        lines.append((text[start:], ""))
    return lines


def _indent(line: str, start_column: int = 0) -> tuple[int, int]:
    """The columns of the leading spaces and tabs of ``line`` (a tab goes to
    the next multiple of 4) and the index of the first other character."""
    column = start_column
    for index, char in enumerate(line):
        if char == " ":
            column += 1
        elif char == "\t":
            column += 4 - column % 4
        else:
            return column - start_column, index
    return column - start_column, len(line)


def _strip_columns(line: str, columns: int, start_column: int = 0) -> str:
    """``line`` without up to ``columns`` columns of leading spaces and tabs.
    A tab of which only a part is removed leaves the rest as spaces."""
    column = start_column
    end = start_column + columns
    for index, char in enumerate(line):
        if column >= end:
            return line[index:]
        if char == " ":
            column += 1
        elif char == "\t":
            width = 4 - column % 4
            if column + width > end:
                return " " * (column + width - end) + line[index + 1:]
            column += width
        else:
            return line[index:]
    return ""


def _opening(line: str) -> tuple[str, int, int, str] | None:
    """An opening code fence: the fence character, the length of the fence,
    the indent in columns and the first word of the info string."""
    indent, index = _indent(line)
    if indent > 3:
        return None
    run = _FENCE_RUN.match(line, index)
    if run is None:
        return None
    info = line[run.end():]
    char = run.group(0)[0]
    if char == "`" and "`" in info:
        return None
    # The first word ends at a space or a tab, as in micromark.
    lang = re.split(r"[ \t]", info.strip(" \t"), maxsplit=1)[0]
    return char, len(run.group(0)), indent, _unescape_info(lang)


def _closing(line: str, char: str, length: int) -> bool:
    """A closing code fence for a fence of ``char`` and ``length``."""
    indent, index = _indent(line)
    if indent > 3:
        return False
    run = _FENCE_RUN.match(line, index)
    return (
        run is not None and run.group(0)[0] == char and len(run.group(0)) >= length
        and not line[run.end():].strip(" \t")
    )


def _blank(line: str) -> bool:
    return not line.strip(" \t")


def _list_item(line: str, paragraph: bool) -> tuple[int, str] | None:
    """The content column of the list item that ``line`` starts and the
    content of the line after the marker, or None. An ordered item that does
    not start with 1 and an empty item do not start a list in a paragraph."""
    indent, index = _indent(line)
    if indent > 3 or _THEMATIC_BREAK.fullmatch(line, index):
        return None
    marker = _BULLET.match(line, index) or _ORDERED.match(line, index)
    if marker is None:
        return None
    rest = line[marker.end():]
    if paragraph and (_blank(rest) or (marker.re is _ORDERED and marker.group(1) != "1")):
        return None
    marker_end = indent + (marker.end() - index)
    if _blank(rest):
        return marker_end + 1, ""
    spaces, _ = _indent(rest, marker_end)
    # Five spaces or more after the marker start an indented code block in
    # the item: the content starts one column after the marker.
    width = 1 if spaces >= 5 else spaces
    return marker_end + width, _strip_columns(rest, width, marker_end)


def _interrupts(line: str, paragraph: bool) -> bool:
    """True when ``line`` starts a block, so it is no lazy continuation of a
    paragraph in a block quote or a list item."""
    indent, index = _indent(line)
    if indent > 3:
        return False
    return bool(
        _opening(line) or line.startswith(">", index) or _THEMATIC_BREAK.fullmatch(line, index)
        or _ATX_HEADING.match(line, index) or _list_item(line, paragraph) is not None
    )


@dataclass
class _Inner:
    """What the scanner keeps of the content of a block quote or a list
    item: an open fence (its character and length) and an open paragraph."""

    fence: tuple[str, int] | None = None
    paragraph: bool = False

    def step(self, line: str) -> None:
        if self.fence is not None:
            if _closing(line, *self.fence):
                self.fence = None
            return
        if _blank(line):
            self.paragraph = False
            return
        opening = _opening(line)
        if opening is not None:
            self.fence, self.paragraph = (opening[0], opening[1]), False
            return
        indent, _ = _indent(line)
        self.paragraph = self.paragraph or indent < 4


def scan_fences(text: str) -> list[Fence]:
    """The fenced code blocks at the top level of the Markdown ``text``
    whose language the chat draws (a picture kind or ``widget``), in order.

    The rules of CommonMark for a fence: up to 3 spaces of indent, a run of
    at least 3 backticks or tildes (no backtick in the info string of a
    backtick fence), the first word of the info string as the language, a
    closing fence of the same character and at least the same length, or
    the end of the text. The indent of the opening fence is removed from
    each content line. The source has no line end at its end. A fence in a
    list item or a block quote is not at the top level, and is skipped.
    """
    fences: list[Fence] = []
    lines = _lines(text)
    container: str | None = None  # None, "quote" or "list"
    content_column = 0
    inner = _Inner()
    paragraph = False
    i = 0
    while i < len(lines):
        line = lines[i][0]
        indent, index = _indent(line)
        if container == "quote":
            if indent <= 3 and line.startswith(">", index):
                rest = line[index + 1:]
                inner.step(rest[1:] if rest.startswith(" ") else rest)
                i += 1
                continue
            if not _blank(line) and inner.fence is None and inner.paragraph and not _interrupts(line, True):
                i += 1
                continue
            container, inner, paragraph = None, _Inner(), False
        elif container == "list":
            if _blank(line):
                inner.step("")
                i += 1
                continue
            if indent >= content_column:
                inner.step(_strip_columns(line, content_column))
                i += 1
                continue
            if inner.fence is None and inner.paragraph and not _interrupts(line, True):
                i += 1
                continue
            container, inner, paragraph = None, _Inner(), False
        if _blank(line):
            paragraph = False
            i += 1
            continue
        opening = _opening(line)
        if opening is not None:
            char, length, fence_indent, lang = opening
            body: list[str] = []
            j = i + 1
            while j < len(lines) and not _closing(lines[j][0], char, length):
                body.append(_strip_columns(lines[j][0], fence_indent))
                body.append(lines[j][1])
                j += 1
            if body:
                body.pop()  # the line end of the last content line
            kind = fence_kind(lang)
            if kind is not None:
                fences.append(Fence(kind, "".join(body)))
            paragraph = False
            i = j + 1
            continue
        if indent <= 3 and line.startswith(">", index):
            container, inner = "quote", _Inner()
            rest = line[index + 1:]
            inner.step(rest[1:] if rest.startswith(" ") else rest)
            i += 1
            continue
        item = _list_item(line, paragraph)
        if item is not None:
            container, inner = "list", _Inner()
            content_column, first = item
            inner.step(first)
            i += 1
            continue
        if indent >= 4 and not paragraph:
            pass  # an indented code block
        elif indent <= 3 and (_THEMATIC_BREAK.fullmatch(line, index) or _ATX_HEADING.match(line, index)):
            paragraph = False
        else:
            paragraph = True
        i += 1
    return fences


# --- Credentials -----------------------------------------------------------

#: What looks like a credential: a kind, a label for a person, a pattern.
TOKEN_KINDS: tuple[tuple[str, str, re.Pattern[str]], ...] = (
    ("github_token", "GitHub token",
     re.compile(r"(?<![A-Za-z0-9_])(?:(?:ghp|gho|ghs)_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,})")),
    ("aws_access_key", "AWS access key ID",
     re.compile(r"(?<![A-Za-z0-9])(?:AKIA|ASIA)[A-Z0-9]{16}(?![A-Za-z0-9])")),
    ("anthropic_key", "Anthropic API key", re.compile(r"(?<![A-Za-z0-9_-])sk-ant-[A-Za-z0-9_-]{10,}")),
    ("openai_key", "OpenAI API key",
     re.compile(r"(?<![A-Za-z0-9_-])sk-(?:proj-[A-Za-z0-9_-]{10,}|[A-Za-z0-9]{20,})")),
    ("slack_token", "Slack token", re.compile(r"(?<![A-Za-z0-9])xox[abprs]-[A-Za-z0-9-]{10,}")),
    ("private_key", "Private key", re.compile(r"-----BEGIN (?:[A-Z0-9]+ )*PRIVATE KEY-----")),
    ("jwt", "JSON Web Token",
     re.compile(r"(?<![A-Za-z0-9_-])eyJ[A-Za-z0-9_-]{5,}\.[A-Za-z0-9_-]{5,}\.[A-Za-z0-9_-]{5,}")),
)


def scan_tokens(texts: list[str]) -> list[dict[str, Any]]:
    """The kinds of credential that ``texts`` seem to hold, each with its
    label and the number of finds, in the order of ``TOKEN_KINDS``. Only
    counts: no part of a find is kept."""
    counts: Counter[str] = Counter()
    for text in texts:
        for kind, _label, pattern in TOKEN_KINDS:
            counts[kind] += sum(1 for _ in pattern.finditer(text))
    return [
        {"kind": kind, "label": label, "count": counts[kind]}
        for kind, label, _pattern in TOKEN_KINDS if counts[kind]
    ]


# --- Names -----------------------------------------------------------------


def actor_name(ref: dict | None) -> str:
    """The display name of an actor, else its login name, else ``Nerve``
    for the system actor and ``Unknown`` for any other. The name of another
    agent (kind ``agent``) ends in `` (agent)``, as in the web panel."""
    if ref is None:
        return UNNAMED_ACTOR
    name = SYSTEM_ACTOR_NAME if ref.get("kind") == "system" else UNNAMED_ACTOR
    for key in ("display_name", "username"):
        value = ref.get(key)
        if isinstance(value, str) and value.strip():
            name = _clean(" ".join(value.split()))
            break
    return f"{name} (agent)" if ref.get("kind") == "agent" else name


def agent_name(workspace: Path | str) -> str:
    """The display name of the agent: the name of ``IDENTITY.md``, else the
    name that the hosting platform sets, else ``Nerve``. Blocking file I/O."""
    from nerve.notifications.webpush import DEFAULT_AGENT_NAME
    from nerve.onboarding import read_agent_name

    return _clean(read_agent_name(Path(workspace)) or DEFAULT_AGENT_NAME)


# --- The blocks of the export ----------------------------------------------


@dataclass
class _Text:
    content: str


@dataclass
class _Tool:
    tool: str
    is_error: bool
    result: str | None = None


@dataclass
class _File:
    filename: str
    note: str = NOTE_NOT_INCLUDED


@dataclass
class _Wakeup:
    pass


@dataclass
class _Image:
    """An image of a block, before its file is found. ``upload`` is the id
    of an upload; ``path`` the path that ``send_file`` sent."""

    filename: str
    upload: str | None = None
    path: str | None = None
    # Set when the file is found: the names below the workspace and the
    # suffix; else the note.
    parts: tuple[str, ...] | None = None
    suffix: str = ""
    size: int = 0
    note: str | None = None
    number: int = 0


_Block = _Text | _Tool | _File | _Wakeup | _Image


@dataclass
class _Message:
    role: str
    created_at: str | None
    actor_id: str | None
    blocks: list[_Block]


_UPLOAD_URL = re.compile(r"/api/files/uploads/([A-Za-z0-9_-]{1,128})")
_ERROR_RESULT = re.compile(r"Error:\s*")
_SQLITE_TIME = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]+)?")


def _stored_time(value: Any) -> str | None:
    """A stored time as RFC 3339. A time of SQLite (``YYYY-MM-DD
    HH:MM:SS``, UTC) and a time without a zone get ``Z``; a time with a zone
    stays as it is stored. Any other value is no time."""
    if not isinstance(value, str):
        return None
    text = value.strip()
    if _SQLITE_TIME.fullmatch(text):
        text = text.replace(" ", "T", 1)
    if "T" not in text or len(text) > 40:
        return None
    try:
        when = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    return text if when.tzinfo is not None else text + "Z"


def _string(value: Any, default: str) -> str:
    return _clean(value) if isinstance(value, str) and value else default


def _blocks_of(value: Any) -> list:
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return []
    return value if isinstance(value, list) else []


def _image_of(block: dict) -> _Image:
    url = block.get("url")
    match = _UPLOAD_URL.fullmatch(url) if isinstance(url, str) else None
    image = _Image(filename=_string(block.get("filename"), "image"), upload=match.group(1) if match else None)
    if match is None:
        image.note = NOTE_MISSING
    return image


def _tool_of(block: dict) -> _Block:
    tool = _string(block.get("tool"), "unknown")
    is_error = block.get("is_error") is True
    call_input = block.get("input")
    if _nerve_tool(tool, "send_file"):
        path = call_input.get("file_path") if isinstance(call_input, dict) else None
        failed = is_error or bool(_ERROR_RESULT.match(result_text(block.get("result"))))
        if isinstance(path, str) and path and not failed:
            filename = _clean(path.split("/")[-1] or "file")
            if PurePosixPath(filename).suffix.lower() in IMAGE_SUFFIXES:
                kept = sent_copy_id(result_text(block.get("result")))
                if kept is not None:
                    return _Image(filename=filename, upload=kept)
                return _Image(filename=filename, path=path)
            return _File(filename)
        return _Tool(tool, is_error)
    if _nerve_tool(tool, "publish_artifact"):
        title = call_input.get("title") if isinstance(call_input, dict) else None
        return _Tool(tool, is_error, published_result(block.get("result"), is_error, title))
    return _Tool(tool, is_error)


def _message_of(row: dict) -> _Message | None:
    """The blocks of the allowlist of one stored message row. Each block is
    made from the fields that the allowlist names; nothing else of a row or
    of a stored block is read into the share."""
    role = row.get("role")
    if role not in ("user", "assistant"):
        return None
    stored = _blocks_of(row.get("blocks"))
    content = row.get("content")
    blocks: list[_Block] = []
    if role == "user":
        if isinstance(content, str) and content:
            blocks.append(_Text(_clean(content)))
        for block in stored:
            if not isinstance(block, dict):
                continue
            if block.get("type") == "image":
                blocks.append(_image_of(block))
            elif block.get("type") == "file":
                blocks.append(_File(_string(block.get("filename"), "file")))
    else:
        if not stored and isinstance(content, str) and content:
            blocks.append(_Text(_clean(content)))
        for block in stored:
            if not isinstance(block, dict):
                continue
            kind = block.get("type")
            if kind == "text":
                text = block.get("content")
                if isinstance(text, str) and text:
                    blocks.append(_Text(_clean(text)))
            elif kind == "tool_call":
                blocks.append(_tool_of(block))
            elif kind == "image":
                blocks.append(_image_of(block))
            elif kind == "file":
                blocks.append(_File(_string(block.get("filename"), "file")))
            elif kind == "wakeup":
                blocks.append(_Wakeup())
    actor = row.get("actor_id") if role == "user" else None
    return _Message(
        role=role,
        created_at=_stored_time(row.get("created_at")),
        actor_id=actor if isinstance(actor, str) and actor else None,
        blocks=blocks,
    )


def messages_of(rows: list[dict]) -> list[_Message]:
    """The messages of the allowlist of stored rows, in their order."""
    return [m for m in (_message_of(row) for row in rows) if m is not None]


# --- Image files -----------------------------------------------------------


def _single_name(name: str) -> bool:
    return bool(name) and name not in (".", "..") and "/" not in name and "\x00" not in name


class _Files:
    """Find the files of images below the workspace, without following a
    link, and copy them. ``exclude`` holds the patterns of ``files.exclude``
    (``FilesConfig.patterns``): a file that ``send_file`` sent and that they
    exclude is ``outside``, as the download route of the web panel refuses
    it. The route of the uploads does not apply them, so neither does this."""

    def __init__(
        self, workspace: Path | str, session_id: str, uploads: dict[str, dict], exclude: list[str] | tuple = (),
    ) -> None:
        self.workspace = Path(os.path.abspath(workspace))
        try:
            self.workspace_real: Path | None = self.workspace.resolve(strict=True)
        except (OSError, RuntimeError):
            self.workspace_real = None
        self.session_id = session_id
        self.uploads = uploads
        self.exclude = list(exclude)

    def _excluded(self, parts: tuple[str, ...]) -> bool:
        if not self.exclude:
            return False
        from nerve.gateway.routes.workspace import is_excluded

        return is_excluded(parts, False, self.exclude)

    def _parts(self, path: str) -> tuple[str, ...] | None:
        """The names of ``path`` below the workspace (relative to it, or
        absolute below it), or None for a path outside it."""
        if "\x00" in path or self.workspace_real is None:
            return None
        if os.path.isabs(path):
            norm = Path(os.path.normpath(path))
            for base in (self.workspace, self.workspace_real):
                if norm != base and norm.is_relative_to(base):
                    return norm.relative_to(base).parts
            return None
        parts = Path(os.path.normpath(path)).parts
        if not parts or parts[0] in (".", ".."):
            return None
        return parts

    def _upload_parts(self, upload: str) -> tuple[str, ...] | str:
        record = self.uploads.get(upload)
        if record is None:
            return NOTE_MISSING
        disk_path = record.get("disk_path")
        if record.get("session_id") != self.session_id or not isinstance(disk_path, str):
            return NOTE_OUTSIDE
        parts = self._parts(disk_path)
        if (
            parts is None or not _single_name(self.session_id) or len(parts) < 3
            or parts[:2] != (".uploads", self.session_id)
        ):
            return NOTE_OUTSIDE
        return parts

    def locate(self, image: _Image) -> None:
        """Set the names and the suffix of the file of ``image``, or its note."""
        if image.note is not None:
            return
        if image.upload is not None:
            found = self._upload_parts(image.upload)
        else:
            found = self._parts(image.path or "") or NOTE_OUTSIDE
            if not isinstance(found, str) and self._excluded(found):
                found = NOTE_OUTSIDE
        if isinstance(found, str):
            image.note = found
            return
        suffix = PurePosixPath(found[-1]).suffix.lower()
        if suffix not in IMAGE_SUFFIXES:
            image.note = NOTE_NOT_INCLUDED
            return
        assert self.workspace_real is not None
        try:
            st = _lstat_below(self.workspace_real, found)
        except BundleError as e:
            image.note = NOTE_OUTSIDE if e.code is BundleRefusal.LINK else NOTE_MISSING
            return
        if st is None or not stat.S_ISREG(st.st_mode):
            image.note = NOTE_MISSING
        elif st.st_size > MAX_FILE_BYTES:
            image.note = NOTE_NOT_INCLUDED
        else:
            image.parts, image.suffix, image.size = found, suffix, st.st_size

    def copy(self, image: _Image, target: Path, budget: int) -> int | None:
        """Copy the file of ``image`` to ``target``, opened below the
        workspace without following a link, and return the bytes copied.
        None when it cannot be read (then ``target`` does not exist).
        Raises :class:`_OverBudget`, with ``target`` removed, as soon as the
        file has more than ``budget`` bytes (the bytes that the share may
        still copy): a file can grow after its size was checked."""
        assert image.parts is not None and self.workspace_real is not None
        try:
            source = _open_below(self.workspace_real, list(image.parts), "/".join(image.parts))
        except BundleError as e:
            image.note = NOTE_NOT_INCLUDED if e.code is BundleRefusal.FILE_TOO_LARGE else NOTE_MISSING
            return None
        try:
            with source, open(target, "xb") as out:
                copied = 0
                while chunk := source.read(MIB):
                    copied += len(chunk)
                    if copied > budget:
                        raise _OverBudget
                    if copied > MAX_FILE_BYTES:
                        raise _TooLarge
                    out.write(chunk)
        except _OverBudget:
            target.unlink(missing_ok=True)
            raise
        except (_TooLarge, OSError) as e:
            target.unlink(missing_ok=True)
            image.note = NOTE_NOT_INCLUDED if isinstance(e, _TooLarge) else NOTE_MISSING
            return None
        return copied


class _TooLarge(Exception):
    pass


class _OverBudget(Exception):
    """The image files of a share have more than ``MAX_SHARE_IMAGE_BYTES``."""


# --- The export ------------------------------------------------------------


@dataclass
class ChatRows:
    """What a share reads of the database for one export."""

    session: dict
    scope: str
    messages: list[_Message]
    # The uploads that the messages name, by id.
    uploads: dict[str, dict] = field(default_factory=dict)
    # The actor rows of the people of the messages and of the person who
    # shares, by id.
    actors: dict[str, dict | None] = field(default_factory=dict)


@dataclass
class Export:
    """A chat as the data of a share, with what the routes tell a person."""

    data: dict[str, Any]
    # The fences of the export that can have a picture, each once, in order.
    pictures: list[Fence]
    counts: dict[str, int]
    left_out: dict[str, int]
    names: list[str]
    # The data block of the entry page (the escaped JSON text).
    block: str


def _fences(messages: list[_Message]) -> list[Fence]:
    """The fences of the texts of the assistant messages, in order. The chat
    draws the text of a user message as plain text, without fences."""
    return [
        fence
        for m in messages if m.role == "assistant"
        for b in m.blocks if isinstance(b, _Text)
        for fence in scan_fences(b.content)
    ]


def picture_fences(messages: list[_Message]) -> list[Fence]:
    """The fences of ``messages`` that can have a picture, each once, in order."""
    return list(dict.fromkeys(f for f in _fences(messages) if f.picture))


def default_title(session: dict, messages: list[_Message]) -> str:
    """The title of the session, else the first words of the first text,
    else ``Shared chat``. At most ``MAX_TITLE_CHARS`` characters."""
    title = session.get("title")
    text = title if isinstance(title, str) and title.strip() else ""
    if not text:
        first = next((b.content for m in messages for b in m.blocks if isinstance(b, _Text)), "")
        words = first.split()[:8]
        text = " ".join(words)
        if len(text) > 80:
            text = text[:80].rstrip() + "..."
    text = " ".join("".join(" " if unicodedata.category(c) == "Cc" else c for c in _clean(text)).split())
    return text[:MAX_TITLE_CHARS].rstrip() or "Shared chat"


def check_title(title: str) -> str:
    """The title of a share without leading and trailing space: 1 to
    ``MAX_TITLE_CHARS`` characters and no control character. Raises
    :class:`ShareError`."""
    value = _clean(title).strip()
    if not value or len(value) > MAX_TITLE_CHARS or _has_control(value):
        raise ShareError(
            INVALID_TITLE,
            f"Give a title of 1 to {MAX_TITLE_CHARS} characters, without control characters.",
            400,
        )
    return value


def data_block(data: dict[str, Any]) -> str:
    """The text of the data block of the entry page: the JSON of ``data``,
    with ``</`` and ``<!`` as JSON escapes (as ``source_data`` of
    ``bundle.py``)."""
    text = json.dumps(data, ensure_ascii=False, separators=(",", ":"))
    return text.replace("</", "<\\/").replace("<!", "\\u003c!")


def _now() -> datetime:
    return datetime.now(timezone.utc)


def build_export(
    rows: ChatRows,
    *,
    workspace: Path | str,
    session_id: str,
    title: str,
    shared_by: str | None,
    accepted: dict[Fence, bytes] | None = None,
    images_to: Path | None = None,
    exclude: list[str] | tuple = (),
    now: datetime | None = None,
) -> Export:
    """The ``SharedChat`` data of ``rows``. Blocking file I/O.

    ``accepted``: the pictures of the share, by fence; None counts a
    picture for every fence that can have one (the size of the data is then
    the most it can be). ``images_to``: the folder to copy the image files
    to, as ``<n><suffix>``; None only checks them. ``exclude``: the patterns
    of ``files.exclude``. Raises :class:`ShareError` for a limit.
    """
    scope = rows.scope
    files = _Files(workspace, session_id, rows.uploads, exclude)
    messages = [m for m in rows.messages if m.blocks]

    # The files of the images, each file once, in the order of the chat.
    by_file: dict[tuple[str, ...], _Image] = {}
    images: list[_Image] = []
    # The image blocks with a file: each one is an image of the share.
    shown = 0
    for message in messages:
        for block in message.blocks:
            if not isinstance(block, _Image):
                continue
            files.locate(block)
            if block.parts is None:
                continue
            shown += 1
            first = by_file.setdefault(block.parts, block)
            if first is block:
                images.append(block)
    if shown > MAX_SHARE_IMAGES:
        raise _too_large(scope, f"has more than {MAX_SHARE_IMAGES} images")
    # The sizes that the files had when they were found, before any copy;
    # the copy counts the bytes that it reads again.
    over_budget = _too_large(scope, f"has more than {MAX_SHARE_IMAGE_BYTES // MIB} MiB of images")
    if sum(image.size for image in images) > MAX_SHARE_IMAGE_BYTES:
        raise over_budget
    number = 0
    copied = 0
    for image in images:
        if images_to is not None:
            target = images_to / f"{number + 1}{image.suffix}"
            try:
                size = files.copy(image, target, MAX_SHARE_IMAGE_BYTES - copied)
            except _OverBudget:
                raise over_budget from None
            if size is None:
                image.parts = None
                continue
            copied += size
        number += 1
        image.number = number

    fences = _fences(messages)
    pictures = list(dict.fromkeys(f for f in fences if f.picture))
    if len(pictures) > MAX_SHARE_PICTURES:
        raise _too_large(scope, f"has more than {MAX_SHARE_PICTURES} diagrams and charts")

    actors: dict[str, str] = {}
    keys: dict[str, str] = {}
    names: list[str] = []
    out_messages: list[dict[str, Any]] = []
    counts = {"messages": 0, "images": 0, "pictures": 0, "tool_calls": 0}
    left_out = {"files": 0, "images": 0, "widgets": sum(1 for f in fences if f.kind == WIDGET_KIND)}
    tool_number = 0
    for message in messages:
        out: dict[str, Any] = {"role": message.role}
        if message.created_at is not None:
            out["created_at"] = message.created_at
        if message.role == "user" and message.actor_id is not None:
            key = keys.get(message.actor_id)
            if key is None:
                key = keys[message.actor_id] = f"p{len(keys) + 1}"
                ref = rows.actors.get(message.actor_id)
                actors[key] = actor_name(ref)
                if (ref or {}).get("kind") != "system" and actors[key] not in names:
                    names.append(actors[key])
            out["actor"] = key
        blocks: list[dict[str, Any]] = []
        for block in message.blocks:
            if isinstance(block, _Text):
                blocks.append({"type": "text", "content": block.content})
            elif isinstance(block, _Tool):
                tool_number += 1
                call: dict[str, Any] = {
                    "type": "tool_call", "toolUseId": f"t{tool_number}", "tool": block.tool,
                    "input": {}, "status": "complete",
                }
                if block.is_error:
                    call["isError"] = True
                if block.result is not None:
                    call["result"] = block.result
                blocks.append(call)
                counts["tool_calls"] += 1
            elif isinstance(block, _Image):
                first = by_file.get(block.parts) if block.parts is not None else None
                if first is not None and first.parts is not None and first.number:
                    blocks.append({
                        "type": "image", "url": f"{IMAGES_FOLDER}/{first.number}{first.suffix}",
                        "filename": block.filename, "media_type": media_type(f"x{first.suffix}"),
                    })
                    counts["images"] += 1
                else:
                    note = first.note if first is not None and first.note else (block.note or NOTE_MISSING)
                    blocks.append({"type": "file", "url": "", "filename": block.filename, "note": note})
                    left_out["images"] += 1
            elif isinstance(block, _File):
                blocks.append({"type": "file", "url": "", "filename": block.filename, "note": block.note})
                left_out["files"] += 1
            elif isinstance(block, _Wakeup):
                blocks.append({"type": "wakeup"})
        out["blocks"] = blocks
        out_messages.append(out)
    counts["messages"] = len(out_messages)

    shared: list[dict[str, Any]] = []
    for fence in pictures:
        if accepted is None or fence in accepted:
            shared.append({"kind": fence.kind, "source": fence.source, "src": f"{PICTURES_FOLDER}/{len(shared) + 1}.svg"})
    counts["pictures"] = len(pictures)

    when = (now or _now()).astimezone(timezone.utc)
    data: dict[str, Any] = {
        "format": FORMAT,
        "title": title,
        "agent": agent_name(workspace),
        "sharedBy": actor_name(rows.actors.get(shared_by)) if shared_by else UNNAMED_ACTOR,
        "sharedAt": when.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "scope": scope,
        "actors": actors,
        "messages": out_messages,
        "pictures": shared,
        "leftOut": left_out,
    }
    block = data_block(data)
    if len(block.encode("utf-8")) > MAX_CHAT_DATA_BYTES:
        raise _too_large(scope, f"is larger than {MAX_CHAT_DATA_BYTES // MIB} MiB as data")
    return Export(
        data=data, pictures=pictures, counts=counts, left_out=left_out, names=names, block=block,
    )


def share_texts(data: dict[str, Any]) -> list[str]:
    """Every text of the data that a person reads: the title, the names, the
    texts of the messages, the tool names and results, and the file names."""
    texts = [data["title"], data["agent"], data["sharedBy"], *data["actors"].values()]
    for message in data["messages"]:
        for block in message["blocks"]:
            for key in ("content", "tool", "result", "filename"):
                value = block.get(key)
                if isinstance(value, str):
                    texts.append(value)
    return texts


# --- The Markdown file -----------------------------------------------------

_MD_SPECIAL = re.compile(r"([\\`*_\[\]{}()<>#+!|~])")
_NOTE_TEXT = {
    NOTE_NOT_INCLUDED: "File not included",
    NOTE_MISSING: "File not found",
    NOTE_OUTSIDE: "File outside the workspace",
}


def _md_inline(text: str) -> str:
    """``text`` as one line of Markdown that shows as the same text."""
    return _MD_SPECIAL.sub(r"\\\1", " ".join(text.split()))


def _md_time(value: str | None) -> str:
    if not value:
        return ""
    try:
        when = datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)
    except ValueError:
        return ""
    return when.strftime("%Y-%m-%d %H:%M UTC")


def chat_markdown(data: dict[str, Any]) -> str:
    """The chat of ``data`` as Markdown: the title, then for each message
    its author and time, its texts, a line for the tools, its images and a
    line for each file that is not in the share. Made from the data only."""
    out = [f"# {_md_inline(data['title'])}", ""]
    scope = " One answer of a chat." if data["scope"] == SCOPE_ANSWER else ""
    out += [
        f"_Shared by {_md_inline(data['sharedBy'])} on {data['sharedAt'][:10]}. "
        f"Agent: {_md_inline(data['agent'])}.{scope}_",
        "",
    ]
    for message in data["messages"]:
        if message["role"] == "assistant":
            author = data["agent"]
        else:
            author = data["actors"].get(message.get("actor", ""), "User")
        time = _md_time(message.get("created_at"))
        out += [f"**{_md_inline(author)}**" + (f" · {time}" if time else ""), ""]
        tools: list[str] = []

        def flush() -> None:
            if tools:
                out.extend([f"_Tools: {', '.join(_md_inline(t) for t in dict.fromkeys(tools))}_", ""])
                tools.clear()

        for block in message["blocks"]:
            kind = block["type"]
            if kind == "tool_call" and "result" not in block:
                tools.append(tool_base_name(block["tool"]))
                continue
            flush()
            if kind == "text":
                out += [block["content"], ""]
            elif kind == "tool_call":
                first, _, second = block["result"].partition("\n")
                address = second.removeprefix("Viewer address: ")
                out += [f"{_md_inline(first)} Viewer address: <{address}>", ""]
            elif kind == "image":
                out += [f"![{_md_inline(block['filename'])}]({block['url']})", ""]
            elif kind == "file":
                out += [f"_{_NOTE_TEXT[block['note']]}: {_md_inline(block['filename'])}_", ""]
            elif kind == "wakeup":
                out += ["_Scheduled wakeup_", ""]
        flush()
    left = data["leftOut"]
    parts = [
        f"{n} {word}{'' if n == 1 else 's'}"
        for n, word in ((left["files"], "file"), (left["images"], "image"), (left["widgets"], "widget"))
        if n
    ]
    if parts:
        out += [f"_Not in this share: {', '.join(parts)}._", ""]
    return "\n".join(out)


# --- The bundle ------------------------------------------------------------

_PAGE = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{title}</title>
<link rel="stylesheet" href="{folder}/{style}">
<script src="{folder}/{script}" defer></script>
</head>
<body>
<script type="application/json" id="{block_id}">{data}</script>
<main id="nerve-kit-page"></main>
</body>
</html>
"""


def entry_page(export: Export) -> bytes:
    """The ``index.html`` of a share. Both kit files are named in the
    head, before the data block, so that the runtime finds them in the
    first ``KIT_SCAN_BYTES`` of the page; the script runs when the page is
    parsed (``defer``)."""
    return _PAGE.format(
        title=html.escape(export.data["title"]), folder=KIT_FOLDER, style=CHAT_STYLE,
        script=CHAT_SCRIPT, block_id=CHAT_BLOCK_ID, data=export.block,
    ).encode("utf-8")


def write_bundle(folder: Path, export: Export, accepted: dict[Fence, bytes]) -> None:
    """Write the files of a share into ``folder`` (the images are there
    already, in ``images/``): ``index.html``, ``chat.md`` and the pictures."""
    (folder / "index.html").write_bytes(entry_page(export))
    (folder / CHAT_MARKDOWN).write_text(chat_markdown(export.data), encoding="utf-8")
    pictures = folder / PICTURES_FOLDER
    for picture in export.data["pictures"]:
        svg = accepted[Fence(picture["kind"], picture["source"])]
        pictures.mkdir(exist_ok=True)
        (folder / picture["src"]).write_bytes(svg)


# --- Pictures from the browser ---------------------------------------------

_XML_SPACE = " \t\r\n"


def picture_bytes(svg: Any) -> bytes | None:
    """The bytes of an SVG picture from the browser, or None when it is not
    one: after white space and an optional XML declaration it starts with
    ``<svg``, and it has at most ``MAX_PICTURE_BYTES`` in UTF-8."""
    if not isinstance(svg, str):
        return None
    try:
        data = svg.encode("utf-8")
    except UnicodeEncodeError:
        return None
    if len(data) > MAX_PICTURE_BYTES:
        return None
    text = svg.lstrip(_XML_SPACE)
    if text.startswith("<?xml"):
        end = text.find("?>")
        if end < 0:
            return None
        text = text[end + 2:].lstrip(_XML_SPACE)
    if not text.startswith("<svg") or len(text) == 4 or text[4] not in _XML_SPACE + ">/":
        return None
    return data


def check_picture_total(pictures: list[Any]) -> None:
    """Refuse pictures of more than ``MAX_SHARE_PICTURE_TOTAL_BYTES``
    together (UTF-8 of their SVG texts), before any is checked."""
    total = 0
    for picture in pictures:
        svg = getattr(picture, "svg", None)
        if isinstance(svg, str):
            total += len(svg.encode("utf-8", "surrogatepass"))
    if total > MAX_SHARE_PICTURE_TOTAL_BYTES:
        raise ShareError(
            TOO_LARGE,
            f"The diagrams and charts are larger than {MAX_SHARE_PICTURE_TOTAL_BYTES // MIB} MiB together. "
            "A share holds at most that.",
            422,
        )


def accepted_pictures(pictures: list[Any], export_fences: list[Fence]) -> dict[Fence, bytes]:
    """The pictures of a request that the share keeps: a picture whose
    ``(kind, source)`` is a fence of the export that can have a picture, and
    whose SVG passes :func:`picture_bytes`. The first one of each fence."""
    wanted = set(export_fences)
    accepted: dict[Fence, bytes] = {}
    for picture in pictures:
        kind, source, svg = (getattr(picture, name, None) for name in ("kind", "source", "svg"))
        if not isinstance(kind, str) or not isinstance(source, str):
            continue
        fence = Fence(kind, _clean(source))
        if fence not in wanted or fence in accepted:
            continue
        data = picture_bytes(svg)
        if data is not None:
            accepted[fence] = data
    return accepted


# --- Database reads --------------------------------------------------------

# The messages of one read of the database, and the uploads of one query.
_ROW_BATCH = 200
_UPLOAD_BATCH = 500


async def read_chat(db: Any, session_id: str, message_id: int | None, shared_by: str | None) -> ChatRows:
    """The rows of a share of the chat (``message_id`` None) or of one
    answer, through the allowlist. Raises :class:`ShareError` for a session
    that does not exist and for a message that is not an assistant message
    of it."""
    session = await db.get_session(session_id)
    if session is None:
        raise _session_not_found()
    if message_id is None:
        ids = await db.share_message_ids(session_id)
    else:
        ids = await db.share_answer_ids(session_id, message_id)
        if ids is None:
            raise _invalid_scope()
    messages: list[_Message] = []
    for start in range(0, len(ids), _ROW_BATCH):
        rows = await db.share_message_rows(session_id, ids[start:start + _ROW_BATCH])
        messages.extend(await asyncio.to_thread(messages_of, rows))
    upload_ids = list(dict.fromkeys(
        b.upload for m in messages for b in m.blocks if isinstance(b, _Image) and b.upload
    ))
    uploads: dict[str, dict] = {}
    for start in range(0, len(upload_ids), _UPLOAD_BATCH):
        for record in await db.get_uploaded_files_by_ids(upload_ids[start:start + _UPLOAD_BATCH]):
            uploads[record["id"]] = record
    actors: dict[str, dict | None] = {}
    for actor_id in dict.fromkeys([*(m.actor_id for m in messages if m.actor_id), *([shared_by] if shared_by else [])]):
        actors[actor_id] = await db.get_actor_ref(actor_id)
    return ChatRows(
        session=dict(session), scope=SCOPE_CHAT if message_id is None else SCOPE_ANSWER,
        messages=messages, uploads=uploads, actors=actors,
    )


# --- Prepare and share -----------------------------------------------------


@dataclass(frozen=True)
class Prepared:
    """What a person sees before a share."""

    title: str
    counts: dict[str, int]
    left_out: dict[str, int]
    names: list[str]
    warnings: list[dict[str, Any]]
    pictures: list[Fence]


async def prepare_share(
    db: Any, *, workspace: Path | str, session_id: str, message_id: int | None, shared_by: str | None,
    exclude: list[str] | tuple = (),
) -> Prepared:
    """The export of a chat or of one answer, for the dialog before a share:
    the default title, the counts, the names, the credential warnings and
    the fences that the browser draws. Raises :class:`ShareError`."""
    rows = await read_chat(db, session_id, message_id, shared_by)
    title = default_title(rows.session, rows.messages)

    def run() -> Prepared:
        export = build_export(
            rows, workspace=workspace, session_id=session_id, title=title, shared_by=shared_by, exclude=exclude,
        )
        return Prepared(
            title=title, counts=export.counts, left_out=export.left_out, names=export.names,
            warnings=scan_tokens(share_texts(export.data)), pictures=export.pictures,
        )

    return await asyncio.to_thread(run)


# The names of the staging folders of the shares that run in this process.
# The cleanup skips them; after a restart the set is empty, so a folder that
# a stopped process left behind can go.
_ACTIVE_STAGING: set[str] = set()


def _staging_name(name: str) -> bool:
    """True for the name of a staging folder: a canonical lower-case UUID."""
    try:
        return str(uuid.UUID(name)) == name
    except ValueError:
        return False


def remove_stale_staging(root: Path, now: float | None = None) -> int:
    """Remove the staging folders in ``root`` that are older than
    ``STALE_STAGING_SECONDS`` (by their modification time): the folders of
    shares that did not end, for example when the process stopped. Only
    the folders directly in ``root`` with the name of a staging folder; the
    folder of a share that runs in this process, a link and a file stay, and
    no link is followed. Returns the number of folders removed."""
    now = time.time() if now is None else now
    try:
        with os.scandir(root) as it:
            entries = list(it)
    except OSError:
        return 0
    removed = 0
    for entry in entries:
        if not _staging_name(entry.name) or entry.name in _ACTIVE_STAGING:
            continue
        try:
            st = entry.stat(follow_symlinks=False)
        except OSError:
            continue
        if stat.S_ISDIR(st.st_mode) and now - st.st_mtime > STALE_STAGING_SECONDS:
            # rmtree removes a link inside the folder, never its target.
            shutil.rmtree(entry.path, ignore_errors=True)
            removed += 1
    return removed


def _staging_folder() -> Path:
    """A new staging folder of its own for one share, owner-only. The stale
    folders of earlier shares go first."""
    from nerve import paths

    paths.ensure_nerve_home()
    root = paths.chat_shares_dir()
    root.mkdir(mode=0o700, exist_ok=True)
    remove_stale_staging(root)
    name = str(uuid.uuid4())
    _ACTIVE_STAGING.add(name)
    folder = root / name
    try:
        folder.mkdir(mode=0o700)
        (folder / BUNDLE_FOLDER / IMAGES_FOLDER).mkdir(mode=0o700, parents=True)
    except BaseException:
        _ACTIVE_STAGING.discard(name)
        raise
    return folder


@dataclass(frozen=True)
class Shared:
    """A share that the platform completed."""

    published: Any  # nerve.artifacts.publish.Published
    new_artifact: bool


async def publish_share(
    db: Any,
    *,
    workspace: Path | str,
    session_id: str,
    message_id: int | None,
    title: str,
    pictures: list[Any],
    shared_by: str | None,
    artifact_id: str | None,
    servers: list[Any],
    upload_origins: frozenset[tuple[str, str, int]],
    exclude: list[str] | tuple = (),
) -> Shared:
    """Export the chat or the answer again, write the bundle in a staging
    folder of the state directory, and publish it: as a new version of
    ``artifact_id`` when it is given, else as a new artifact. When the
    platform does not know ``artifact_id`` any more (unpublished or
    expired), a new artifact. The staging folder is removed at the end.
    Raises :class:`ShareError` and
    :class:`~nerve.artifacts.publish.PublishError`."""
    from nerve.artifacts.publish import PublishError, publish_artifact

    title = check_title(title)
    check_picture_total(pictures)
    rows = await read_chat(db, session_id, message_id, shared_by)
    folder = await asyncio.to_thread(_staging_folder)
    try:
        bundle = folder / BUNDLE_FOLDER

        def write() -> None:
            accepted = accepted_pictures(pictures, picture_fences(rows.messages))
            export = build_export(
                rows, workspace=workspace, session_id=session_id, title=title, shared_by=shared_by,
                accepted=accepted, images_to=bundle / IMAGES_FOLDER, exclude=exclude,
            )
            write_bundle(bundle, export, accepted)

        await asyncio.to_thread(write)

        async def publish(target: str | None) -> Any:
            return await publish_artifact(
                workspace=folder, servers=servers, path=BUNDLE_FOLDER, title=title, artifact_id=target,
                cause_id=shared_by, upload_origins=upload_origins,
            )

        try:
            return Shared(await publish(artifact_id), new_artifact=False)
        except PublishError as e:
            if artifact_id is None or e.bundle or e.code != "not_found":
                raise
        logger.info("Chat share: the artifact of the share is gone; publishing a new one")
        return Shared(await publish(None), new_artifact=True)
    finally:
        await asyncio.to_thread(shutil.rmtree, folder, True)
        _ACTIVE_STAGING.discard(folder.name)

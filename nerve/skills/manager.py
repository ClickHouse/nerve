"""Skill manager — discovers, loads, and manages skills from the filesystem.

Skills are directories containing a SKILL.md file with YAML frontmatter.
Compatible with Claude SDK's skill format. The filesystem is the source of
truth; the DB indexes metadata and tracks usage statistics.

Directory structure:
    workspace/skills/<skill-id>/
        SKILL.md          (required — YAML frontmatter + markdown body)
        references/       (optional — documentation loaded on demand)
        scripts/          (optional — executable code)
        assets/           (optional — templates, images, etc.)

The skills come from sources (``nerve/skills/sources.py``). The workspace
source is writable. The other sources are read only, and their skill is the
one in effect for an id that is also in the workspace. Platform skills have
the same structure in ``<config_dir>/skills/<skill-id>/``, next to
``platform.md``. The operator or the hosting platform writes them; Nerve only
reads them. A locked instance does not read them.

A session uses the read-only skills that its system prompt was built with
(:class:`SessionSkillSet`). Workspace skills are read live.

A source can give the name, the description and the version of a skill; they
win over the frontmatter of ``SKILL.md``. A source can also tell Nerve not to
parse the frontmatter (``SkillSource.reads_frontmatter``), and mark a skill
required: it is on, and :meth:`SkillManager.toggle_skill` refuses it with
:class:`RequiredSkillError`. The person's choice stays in the database and
applies again when the source does not mark the skill required.
"""

from __future__ import annotations

import asyncio
import datetime
import errno
import io
import itertools
import logging
import os
import re
import secrets
import shutil
import subprocess
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from types import MappingProxyType
from typing import Any, NamedTuple

import yaml

from nerve.config import ensure_not_locked, is_locked
from nerve.db import Database
from nerve.skills.descriptions import description_problem
from nerve.skills.library_files import KIND_IMAGE, file_kind
from nerve.skills.sources import (
    SOURCE_PLATFORM,
    SOURCE_WORKSPACE,
    PlatformSource,
    SkillEntry,
    SkillSource,
    WorkspaceSource,
    is_bare_id,
    is_qualified_id,
    is_skill_id,
)

logger = logging.getLogger(__name__)

__all__ = [
    "ACTION_CREATE",
    "ACTION_GET",
    "ACTION_UPDATE",
    "PLATFORM_SKILL_READ_ONLY",
    "SOURCE_PLATFORM",
    "SOURCE_WORKSPACE",
    "PlatformSkillError",
    "ReadOnlySkillError",
    "RequiredSkillError",
    "SessionSkill",
    "SessionSkillSet",
    "SkillContent",
    "SkillContentError",
    "SkillCopyError",
    "SkillExistsError",
    "SkillFile",
    "SkillFileList",
    "SkillIdError",
    "SkillManager",
    "SkillMeta",
    "SkillNotInSessionError",
    "frontmatter_problem",
    "validate_skill_id",
]

PLATFORM_SKILL_READ_ONLY = (
    "This skill is provided by the platform and cannot be changed here."
)

# What ``skill_usage.action`` records. Only ``get`` counts as an invocation.
ACTION_GET = "get"
ACTION_CREATE = "create"
ACTION_UPDATE = "update"


@dataclass
class SkillMeta:
    """Skill metadata extracted from SKILL.md frontmatter."""
    id: str
    name: str
    description: str
    version: str = "1.0.0"
    enabled: bool = True
    user_invocable: bool = True
    model_invocable: bool = True
    allowed_tools: list[str] | None = None
    has_references: bool = False
    has_scripts: bool = False
    has_assets: bool = False
    metadata: dict = field(default_factory=dict)
    created_at: str = ""
    updated_at: str = ""
    source: str = SOURCE_WORKSPACE


@dataclass
class SkillContent(SkillMeta):
    """Full skill including SKILL.md body content."""
    content: str = ""   # Markdown body (after frontmatter)
    raw: str = ""       # Full SKILL.md file
    digest: str | None = None   # When the source gives one


@dataclass(frozen=True)
class SkillFile:
    """A file of a skill folder (:meth:`SkillManager.read_reference`).
    ``path`` is the real path of the file, and ``rel`` its path relative to
    the skill folder. ``text`` is ``None`` for an image, and for another
    file that is not UTF-8 text."""

    path: Path
    rel: str
    size: int
    text: str | None


@dataclass(frozen=True)
class SessionSkill:
    """One read-only skill of a session, as it was when the session's system
    prompt was built, or when a person installed it from the session."""
    id: str
    source: str
    path: Path
    version: str
    digest: str | None
    name: str
    description: str
    model_invocable: bool


@dataclass(frozen=True)
class SessionSkillSet:
    """The read-only skills of one session.

    The engine takes it when it builds the session's system prompt, from
    the same scan as the prompt's skill index, and keeps it in memory. A
    skill that a person installs from the session joins it at once
    (``AgentEngine.add_session_skills``). The skill tools resolve a read-only
    skill through it: a skill that is not in it is refused, and a skill that
    is in it uses the folder that it names. Workspace skills are not in it;
    they are read live.
    """
    skills: Mapping[str, SessionSkill]

    def get(self, skill_id: str) -> SessionSkill | None:
        return self.skills.get(skill_id)


def _slugify(name: str) -> str:
    """Convert a name to a valid directory slug."""
    slug = name.lower().replace(" ", "-")
    slug = re.sub(r"[^a-z0-9-]", "", slug)
    slug = re.sub(r"-+", "-", slug).strip("-")
    return slug[:60] or "unnamed-skill"


class SkillIdError(ValueError):
    """Raised for a string that is not a skill id."""


class SkillContentError(ValueError):
    """Raised for a SKILL.md text whose frontmatter has a problem
    (:func:`frontmatter_problem`), and for a new description that is too long
    (:func:`~nerve.skills.descriptions.description_problem`). The message is
    the sentence of the problem. Nerve wrote nothing."""


class ReadOnlySkillError(RuntimeError):
    """Raised for a change to a skill that a read-only source provides."""


# Another name of ReadOnlySkillError, for code that refuses a platform skill.
PlatformSkillError = ReadOnlySkillError


class RequiredSkillError(RuntimeError):
    """Raised for a person's on or off choice for a skill that a read-only
    source marks required."""


class SkillExistsError(RuntimeError):
    """Raised for a create whose id already has a folder under ``skills/``."""

    def __init__(self, skill_id: str):
        self.skill_id = skill_id
        super().__init__(
            f"A skill with the id {skill_id!r} exists. Choose another name."
        )


class SkillCopyError(RuntimeError):
    """Raised for an own copy whose frontmatter Nerve cannot write so that
    it reads back as the name, the description and the version."""


class SkillNotInSessionError(LookupError):
    """Raised for a read-only skill that is not in the session's skill set."""

    def __init__(self, skill_id: str, hint: str):
        self.skill_id = skill_id
        super().__init__(f"Skill {skill_id} is not available in this session. {hint}")


class SkillWithheldError(SkillNotInSessionError):
    """Raised for a skill of the session's skill set that its source holds
    back now (:meth:`SkillSource.withheld`)."""

    def __init__(self, skill_id: str, message: str):
        self.skill_id = skill_id
        LookupError.__init__(self, f"Skill {skill_id} is not available. {message}")


def validate_skill_id(skill_id: object) -> str:
    """Validate a caller-supplied skill id before it is used.

    Every entry point takes the id straight from an HTTP path segment or a
    tool argument, and the workspace source joins a bare id to
    ``skills_dir``. Delete removes the whole directory tree that the id
    names, so an id such as ``..`` must never get there: with it,
    ``DELETE /api/skills/../config`` would remove the workspace's config
    folder.

    An id has one of two shapes, checked as a *shape* rather than by
    containing a path afterwards:

    - bare: one path component, letters, digits, '.', '_', '+' and '-', not
      starting with a dot. The leading dot rule keeps ``.`` and ``..`` out.
    - qualified: ``@<scope>/<slug>``, with a scope of lowercase letters,
      digits and '-', and a bare slug.
    """
    if not is_skill_id(skill_id):
        raise SkillIdError(
            f"invalid skill id {skill_id!r}: a skill id is either one name of "
            f"letters, digits, '.', '_', '+' and '-', not starting with a dot, "
            f"or @<scope>/<name>, with a scope of lowercase letters, digits "
            f"and '-'"
        )
    return skill_id  # type: ignore[return-value]


def _workspace_id(skill_id: str) -> str:
    """Validate an id for the workspace source, which takes only bare ids."""
    skill_id = validate_skill_id(skill_id)
    if not is_bare_id(skill_id):
        raise SkillIdError(
            f"invalid skill id {skill_id!r} for this agent's skills: a skill "
            f"in skills/ has an id with no '@' and no '/'"
        )
    return skill_id


# The line that opens and closes a frontmatter block.
FRONTMATTER_DELIMITER = "---"
# The byte-order mark. Nerve skips it at the start of a SKILL.md.
_BOM = "\ufeff"


class FrontmatterBlock(NamedTuple):
    """The frontmatter block of a SKILL.md text (:func:`_frontmatter_block`)."""

    #: Whether the text opens a block.
    opened: bool
    #: The YAML text of the block, without outer white space. ``None`` when
    #: the text opens no block, or opens a block and does not close it.
    yaml: str | None
    #: The line of the text where the YAML text starts, from 1.
    yaml_line: int
    #: The text after the block, without outer white space. For a text
    #: without a closed block: the text as it is, after the byte-order mark.
    body: str


def _frontmatter_block(raw: str) -> FrontmatterBlock:
    """The frontmatter block of the SKILL.md text ``raw``: the block that
    :func:`_parse_skill_md`, :func:`frontmatter_problem` and the checks of
    a proposal read. A byte-order mark at the start is skipped. The block
    opens with ``---`` at the start of the text without its outer white
    space, and closes at the next ``---``."""
    text = raw.removeprefix(_BOM)
    stripped = text.strip()
    delimiter = len(FRONTMATTER_DELIMITER)
    if not stripped.startswith(FRONTMATTER_DELIMITER):
        return FrontmatterBlock(False, None, 1, text)
    end = stripped.find(FRONTMATTER_DELIMITER, delimiter)
    if end == -1:
        return FrontmatterBlock(True, None, 1, text)
    head = stripped[delimiter:end]
    start = len(text) - len(text.lstrip()) + delimiter + len(head) - len(head.lstrip())
    return FrontmatterBlock(
        True, head.strip(), text.count("\n", 0, start) + 1, stripped[end + delimiter:].strip(),
    )


def _parse_skill_md(raw: str) -> tuple[dict, str]:
    """Parse SKILL.md into (frontmatter_dict, body_content).

    The frontmatter is the YAML of the block of :func:`_frontmatter_block`.
    It is ``{}`` when the text has no closed block, and when the YAML does
    not load or is not a mapping.
    """
    block = _frontmatter_block(raw)
    frontmatter: dict = {}
    if block.yaml is not None:
        try:
            loaded = yaml.safe_load(block.yaml)
        except yaml.YAMLError as e:
            logger.warning("Failed to parse SKILL.md frontmatter: %s", e)
        else:
            if isinstance(loaded, dict):
                frontmatter = loaded
            elif loaded is not None:
                logger.warning(
                    "SKILL.md frontmatter is not a mapping (%s): Nerve uses no key of it",
                    type(loaded).__name__,
                )
    return frontmatter, block.body


def _yaml_kind(value: Any) -> str:
    """What YAML read ``value`` as, for a sentence: a value that is not text."""
    if value is None:
        return "null (no value)"
    if isinstance(value, bool):
        return "true or false"
    if isinstance(value, (int, float)):
        return "a number"
    if isinstance(value, list):
        return "a list"
    if isinstance(value, dict):
        return "a mapping"
    if isinstance(value, datetime.date):
        return "a date"
    return "a value that is not text"


def frontmatter_problem(raw: str, subject: str = "The frontmatter") -> str | None:
    """What is wrong with the frontmatter of the SKILL.md text ``raw``, as
    one or two sentences that start with ``subject``; ``None`` when nothing
    is. The block is the block of :func:`_frontmatter_block`.

    A problem is: a block with no closing ``---``; YAML that does not load
    (with the line of ``raw`` where the YAML reader stopped, when it gives
    one); YAML that is not a mapping; a ``name`` that is not text or is
    empty; a ``description`` that is not text (an empty description is
    correct). A text with no block has no problem: the name is then the id
    of the skill, and the description is empty."""
    block = _frontmatter_block(raw)
    if not block.opened:
        return None
    if block.yaml is None:
        return f"{subject} opens with --- and has no closing --- line."
    try:
        loaded = yaml.safe_load(block.yaml)
    except (yaml.YAMLError, RecursionError) as e:
        mark = getattr(e, "problem_mark", None) or getattr(e, "context_mark", None)
        if mark is None:
            return f"{subject} is not valid YAML."
        return f"{subject} is not valid YAML: look at line {block.yaml_line + mark.line} of the file."
    if loaded is None:
        return None
    if not isinstance(loaded, dict):
        return (
            f"{subject} is not a YAML mapping: YAML reads it as {_yaml_kind(loaded)}. Write it as "
            "lines of key: value, for example name: and description:."
        )
    for key in ("name", "description"):
        if key in loaded and not isinstance(loaded[key], str):
            return (
                f"{subject} has a {key} that is not text: YAML reads it as {_yaml_kind(loaded[key])}. "
                f"Write the {key} as text, in quotes if necessary."
            )
    if "name" in loaded and not loaded["name"].strip():
        return f"{subject} has an empty name. Write a name, or remove the name line."
    return None


def _body_after_frontmatter(raw: str) -> str:
    """The body of a SKILL.md whose frontmatter Nerve does not parse: the
    text after the frontmatter block, with no parse. A block opens with a
    first line that is exactly ``---`` and closes at the next line that is
    exactly ``---``. A file with no such block is the body as it is.
    Nerve reads SKILL.md in text mode, so each line ends in ``\\n``."""
    after = _text_after_frontmatter(raw)
    return after.strip() if after is not None else raw


def _text_after_frontmatter(raw: str) -> str | None:
    """The text of a SKILL.md after the line that closes its frontmatter
    block, as it is, with its line ends; ``None`` for a file with no such
    block (see :func:`_body_after_frontmatter`). A line ends at ``\\n``,
    ``\\r\\n`` or ``\\r``."""
    # newline="": universal newlines, with each line end as it is.
    lines = io.StringIO(raw, newline="").readlines()
    if lines and lines[0].rstrip("\r\n") == FRONTMATTER_DELIMITER:
        for index in range(1, len(lines)):
            if lines[index].rstrip("\r\n") == FRONTMATTER_DELIMITER:
                return "".join(lines[index + 1:])
    return None


# The characters of a value of the frontmatter of an own copy that Nerve
# writes as an escape: the YAML line breaks and the other characters that a
# YAML reader does not take as they are.
_COPY_ESCAPED = re.compile(r'["\\\x00-\x1f\x7f-\x9f\u2028\u2029\ufeff\ufffe\uffff]')
# A "-" after two others: no value has a run of three, which the workspace
# reader takes as the end of the frontmatter.
_COPY_DASH_RUN = re.compile(r"(?<=--)-")


def _copy_scalar(value: str) -> str:
    """``value`` as a double-quoted YAML scalar for the frontmatter of an
    own copy. Line breaks, control characters, ``"`` and ``\\`` are
    escapes, and so is a ``-`` that would make a run of three."""
    def escape(match: re.Match[str]) -> str:
        ch = match.group()
        if ch in '"\\':
            return "\\" + ch
        code = ord(ch)
        return f"\\x{code:02x}" if code < 0x100 else f"\\u{code:04x}"

    escaped = _COPY_ESCAPED.sub(escape, value)
    return '"' + _COPY_DASH_RUN.sub(r"\\x2d", escaped) + '"'


def _description_of(fm: Mapping[str, Any]) -> str:
    """The description of a parsed frontmatter; empty when it is not text."""
    description = fm.get("description")
    return description if isinstance(description, str) else ""


def _copy_frontmatter(name: str, description: str, version: str, eol: str) -> str:
    """The frontmatter of an own copy: only these three fields, with the
    line end ``eol``."""
    fields = (("name", name), ("description", description), ("version", version))
    lines = ["---", *(f"{key}: {_copy_scalar(value)}" for key, value in fields), "---"]
    return eol.join(lines) + eol


def _build_skill_md(name: str, description: str, body: str = "", version: str = "1.0.0", **extra) -> str:
    """Build a SKILL.md file from components."""
    fm: dict[str, Any] = {"name": name, "description": description, "version": version}
    fm.update(extra)
    yaml_str = yaml.dump(fm, default_flow_style=False, allow_unicode=True).strip()
    parts = [f"---\n{yaml_str}\n---"]
    if body:
        parts.append(body)
    return "\n\n".join(parts) + "\n"


# The name of the folder of an own copy before it is in place: beside
# ``skills/``, hidden. A crash can leave one behind.
COPY_FOLDER_PREFIX = ".skill-copy-"


def _files_under(root: Path) -> list[str]:
    """The files under ``root``, as paths relative to it, sorted."""
    if not root.is_dir():
        return []
    return sorted(str(f.relative_to(root)) for f in root.rglob("*") if f.is_file())


# The folder of a skill whose files skill_run_script runs.
SCRIPTS_DIR = "scripts"
# The most files of a skill that skill_get names, in path order.
MAX_LISTED_FILES = 200
# The most entries (files and folders) of a skill folder that one listing
# looks at. A larger folder is not read in full.
MAX_WALKED_ENTRIES = 10_000


class SkillFileList(NamedTuple):
    """The files of a skill folder that the skill tools name
    (:meth:`SkillManager.list_files`). ``paths`` are the first
    :data:`MAX_LISTED_FILES` of them in path order, and ``more`` is the
    number of the other files that the walk found. ``walked`` is the number
    of entries that the walk looked at. ``complete`` is false when the walk
    stopped at its bound before it looked at the whole folder: then the
    folder can have more files than ``paths`` and ``more`` count."""

    paths: list[str]
    more: int
    complete: bool
    walked: int


def _skill_files(folder: Path, max_entries: int) -> SkillFileList:
    """The files of the skill folder ``folder`` that the skill tools name:
    each file other than ``SKILL.md`` and the files under ``scripts/``, as
    paths relative to the folder. A file or folder whose name starts with a
    dot is left out, and so is all that a hidden folder holds. A link to a
    folder is not followed. The walk looks at no more than ``max_entries``
    entries. Blocking."""
    files: list[str] = []
    left = max_entries
    complete = True
    # The folders to read, as (path relative to the skill folder, path).
    pending: list[tuple[str, str]] = [("", os.fspath(folder))]
    while pending and complete:
        here, path = pending.pop()
        try:
            with os.scandir(path) as scan:
                # One more than is left, to see that the bound is passed.
                entries = list(itertools.islice(scan, left + 1))
        except OSError:
            continue
        if len(entries) > left:
            entries, complete = entries[:left], False
        left -= len(entries)
        # The last folder in name order goes on the stack first.
        for entry in sorted(entries, key=lambda e: e.name, reverse=True):
            if entry.name.startswith("."):
                continue
            rel = f"{here}/{entry.name}" if here else entry.name
            try:
                is_folder = entry.is_dir()
                linked = entry.is_symlink()
            except OSError:
                is_folder = linked = False
            if is_folder:
                if not linked and rel != SCRIPTS_DIR:
                    pending.append((rel, entry.path))
            elif rel != "SKILL.md":
                files.append(rel)
    files.sort()
    return SkillFileList(
        paths=files[:MAX_LISTED_FILES], more=max(0, len(files) - MAX_LISTED_FILES),
        complete=complete, walked=max_entries - left,
    )


class SkillManager:
    """Discovers, loads, and manages skills from the filesystem."""

    def __init__(
        self,
        workspace: Path,
        db: Database,
        config_dir: Path | None = None,
        *,
        sources: Sequence[SkillSource] = (),
        on_toggle: Callable[[str], None] | None = None,
        on_scan: Callable[[], None] | None = None,
    ):
        """``sources`` are more read-only sources, after the platform's.
        Each must refuse bare ids that the platform or the workspace can
        hold, or come after them in precedence. ``on_toggle`` gets the id of
        each skill that a person turned on or off. ``on_scan`` runs at the
        end of each scan (:meth:`discover`), whoever runs it."""
        self.skills_dir = workspace / "skills"
        self.workspace_source = WorkspaceSource(self.skills_dir)
        # Platform skills: ``<config_dir>/skills``, next to ``platform.md``.
        # When the config directory is the workspace, the two are one
        # directory, and its skills are workspace skills.
        self.platform_dir: Path | None = None
        if config_dir is not None:
            platform_dir = Path(config_dir) / "skills"
            if platform_dir.resolve() != self.skills_dir.resolve():
                self.platform_dir = platform_dir
        read_only: list[SkillSource] = []
        if self.platform_dir is not None:
            read_only.append(PlatformSource(self.platform_dir, is_locked=is_locked))
        for source in sources:
            if not source.read_only:
                raise ValueError(f"skill source {source.name!r} must be read only")
            read_only.append(source)
        self._read_only_sources = read_only
        self._on_toggle = on_toggle
        self._on_scan = on_scan
        self.db = db
        self._cache: dict[str, SkillMeta] = {}
        # The entry of each skill of the last scan: its source and folder.
        self._entries: dict[str, SkillEntry] = {}
        # False when the last scan could not write the index row of a
        # skill of a read-only source other than the platform (a library
        # item): the caller scans again.
        self.read_only_index_complete = True
        # One scan at a time (the start, Skills Sync, a configuration
        # reload, the scans of the library): scans share the cache, the
        # entries and the index rows. A scan awaits only the database and
        # its worker thread, and on_scan is synchronous, so a scan never
        # waits for a lock that its caller holds.
        self._scan_lock = asyncio.Lock()

    @property
    def sources(self) -> list[SkillSource]:
        """All sources, in precedence order: the read-only ones, then the
        workspace."""
        return [*self._read_only_sources, self.workspace_source]

    def _read_only_entry(self, skill_id: str) -> tuple[SkillSource, SkillEntry] | None:
        """The read-only source that has ``skill_id`` now, and its entry."""
        for source in self._read_only_sources:
            if not source.available() or not source.accepts(skill_id):
                continue
            entry = source.resolve(skill_id)
            if entry is not None:
                return source, entry
        return None

    def _withheld(self, skill_id: str) -> str | None:
        """The sentence of the read-only source that holds ``skill_id``
        back now, ``None`` when no source does."""
        for source in self._read_only_sources:
            if source.available() and source.accepts(skill_id):
                message = source.withheld(skill_id)
                if message is not None:
                    return message
        return None

    def source_available(self, name: str) -> bool:
        """Whether the read-only source ``name`` is read now. False for a
        name that no source of this manager has."""
        return any(
            source.name == name and source.available()
            for source in self._read_only_sources
        )

    def resolve(
        self, skill_id: str, skill_set: SessionSkillSet | None = None,
    ) -> SkillEntry | None:
        """The skill in effect for ``skill_id``: its source and its folder.

        A read-only source's skill comes first. With ``skill_set``, a
        read-only skill comes from the set, and one that is not in it raises
        :class:`SkillNotInSessionError`. A skill of the set whose source is
        not read now (the platform source after lockdown) is left out, as a
        live lookup leaves it out. A skill of the set that its source holds
        back now raises :class:`SkillWithheldError`. A bare id that no read-only source has
        gives the workspace folder, also when it has no ``SKILL.md``.
        ``None`` for a qualified id that no source has.
        """
        skill_id = validate_skill_id(skill_id)
        live = self._read_only_entry(skill_id)
        if skill_set is not None:
            held = skill_set.get(skill_id)
            if held is not None and self.source_available(held.source):
                withheld = self._withheld(skill_id)
                if withheld is not None:
                    raise SkillWithheldError(skill_id, withheld)
                return SkillEntry(held.id, held.source, held.path, held.digest)
            if live is not None:
                raise SkillNotInSessionError(skill_id, live[0].unavailable_hint)
        elif live is not None:
            return live[1]
        if self.workspace_source.accepts(skill_id):
            return SkillEntry(skill_id, SOURCE_WORKSPACE, self.workspace_source.folder(skill_id))
        return None

    def skill_dir(self, skill_id: str, skill_set: SessionSkillSet | None = None) -> Path:
        """The directory of the skill in effect for ``skill_id``: a read-only
        source's when it has the skill, else the workspace's."""
        entry = self.resolve(skill_id, skill_set)
        if entry is None:
            raise LookupError(f"Skill not found: {skill_id}")
        return entry.path

    def source(self, skill_id: str) -> str:
        """The name of the source of the skill in effect for ``skill_id``:
        ``"platform"`` for a platform skill, ``"workspace"`` for a workspace
        skill. Never raises: a string that is not an id is ``"workspace"``,
        as the scan indexes any folder name in ``skills/``."""
        if is_skill_id(skill_id):
            live = self._read_only_entry(skill_id)
            if live is not None:
                return live[1].source
            if is_qualified_id(skill_id) and skill_id in self._cache:
                return self._cache[skill_id].source
        return SOURCE_WORKSPACE

    def _refuse_read_only(self, skill_id: str) -> None:
        live = self._read_only_entry(skill_id)
        if live is not None:
            raise ReadOnlySkillError(live[0].read_only_message)

    def _required_by(self, skill_id: str) -> SkillSource | None:
        """The read-only source that marks ``skill_id`` required, also when
        it cannot serve the skill now. ``None`` for another id or a string
        that is not an id."""
        if not is_skill_id(skill_id):
            return None
        for source in self._read_only_sources:
            if source.available() and source.accepts(skill_id) and source.required(skill_id):
                return source
        return None

    def _skill_md(self, source: str, raw: str) -> tuple[dict, str]:
        """The frontmatter and the body of a SKILL.md of ``source``. For a
        source that does not read frontmatter: no frontmatter, and the body
        split off as text."""
        reads = all(
            s.reads_frontmatter for s in self._read_only_sources if s.name == source
        )
        if reads:
            return _parse_skill_md(raw)
        return {}, _body_after_frontmatter(raw)

    async def discover(self) -> list[SkillMeta]:
        """Scan the skill sources for SKILL.md files, parse frontmatter,
        sync to DB.

        Returns all discovered skills. Also removes the index rows of skills
        that no longer exist on the filesystem. Their preferences and usage
        records stay, so a skill that is missing for one scan is still off
        when it comes back. A missing platform directory is not an error.
        Scans run one at a time, in the order that they start.
        """
        async with self._scan_lock:
            return await self._discover()

    async def _discover(self) -> list[SkillMeta]:
        await asyncio.to_thread(self.skills_dir.mkdir, parents=True, exist_ok=True)
        discovered: list[SkillMeta] = []
        found_ids: set[str] = set()
        index_complete = True
        preferences = await self.db.get_skill_preferences()
        if (
            self.platform_dir is not None
            and is_locked()
            and os.path.isdir(self.platform_dir)
        ):
            logger.info(
                "This instance is in lockdown: platform skills in %s are not read",
                self.platform_dir,
            )

        def _scan() -> list[tuple[SkillEntry, str]]:
            """Collect (entry, raw SKILL.md) off the event loop.

            One entry for each id. The sources are read in precedence order,
            so the first source's skill is the one in effect for an id that
            is in two. A read-only source that cannot be read gives no
            skills, and the scan goes on.
            """
            claimed: dict[str, SkillEntry] = {}
            out: list[tuple[SkillEntry, str]] = []
            for source in self.sources:
                if not source.available():
                    continue
                if source is self.workspace_source:
                    entries = source.list_skills()
                else:
                    try:
                        entries = source.list_skills()
                    except OSError as e:
                        logger.error("Failed to read %s skills: %s", source.name, e)
                        continue
                for entry in entries:
                    if entry.id in claimed:
                        first = claimed[entry.id]
                        logger.warning(
                            "Skill %s is in %s and in %s: the %s skill is in effect",
                            entry.id, first.path, entry.path, first.source,
                        )
                        continue
                    claimed[entry.id] = entry
                    try:
                        raw = (entry.path / "SKILL.md").read_text(encoding="utf-8")
                    except OSError as e:
                        logger.error("Failed to read skill %s: %s", entry.id, e)
                        continue
                    out.append((entry, raw))
            return sorted(out, key=lambda item: item[0].id)

        entries: dict[str, SkillEntry] = {}
        for entry, raw in await asyncio.to_thread(_scan):
            skill_id = entry.id
            skill_dir = entry.path
            found_ids.add(skill_id)

            try:
                fm, body = self._skill_md(entry.source, raw)

                # The source's values win over the frontmatter.
                name = entry.name if entry.name is not None else fm.get("name", skill_id)
                if entry.description is not None:
                    description = entry.description
                else:
                    description = fm.get("description", "")
                    if not description:
                        # Use first non-empty line of body as fallback
                        for line in body.split("\n"):
                            line = line.strip()
                            if line and not line.startswith("#"):
                                description = line[:200]
                                break

                version = entry.version if entry.version is not None else fm.get("version", "1.0.0")
                user_invocable = fm.get("user-invocable", True)
                model_invocable = not fm.get("disable-model-invocation", False)
                allowed_tools_raw = fm.get("allowed-tools")
                allowed_tools = None
                if allowed_tools_raw:
                    if isinstance(allowed_tools_raw, str):
                        allowed_tools = [t.strip() for t in allowed_tools_raw.split(",")]
                    elif isinstance(allowed_tools_raw, list):
                        allowed_tools = allowed_tools_raw

                # Check for optional subdirectories
                has_references = (skill_dir / "references").is_dir()
                has_scripts = (skill_dir / "scripts").is_dir()
                has_assets = (skill_dir / "assets").is_dir()

                # Extra metadata (everything not in known fields)
                known_keys = {"name", "description", "version", "user-invocable",
                              "disable-model-invocation", "allowed-tools", "license",
                              "argument-hint", "context", "agent"}
                extra_meta = {k: v for k, v in fm.items() if k not in known_keys}

                meta = SkillMeta(
                    id=skill_id,
                    name=name,
                    description=description,
                    version=str(version),
                    enabled=entry.required or preferences.get(skill_id, True),
                    user_invocable=user_invocable,
                    model_invocable=model_invocable,
                    allowed_tools=allowed_tools,
                    has_references=has_references,
                    has_scripts=has_scripts,
                    has_assets=has_assets,
                    metadata=extra_meta,
                    source=entry.source,
                )
                discovered.append(meta)
                self._cache[skill_id] = meta
                entries[skill_id] = entry

                # Sync to DB
                await self.db.upsert_skill(
                    skill_id=skill_id,
                    name=name,
                    description=description,
                    version=str(version),
                    user_invocable=user_invocable,
                    model_invocable=model_invocable,
                    allowed_tools=allowed_tools,
                    metadata=extra_meta,
                    required=entry.required,
                )

            except Exception as e:
                logger.error("Failed to load skill %s: %s", skill_id, e)
                if entry.source not in (SOURCE_WORKSPACE, SOURCE_PLATFORM):
                    index_complete = False
                    # At once: a later step of this scan can fail too, and
                    # the flag must still say that a row is missing.
                    self.read_only_index_complete = False

        # Remove the index rows of skills that no longer exist on the
        # filesystem. The preference and the usage records stay.
        db_skills = await self.db.list_skills()
        for db_skill in db_skills:
            if db_skill["id"] not in found_ids:
                logger.info("Removing stale skill from DB: %s", db_skill["id"])
                await self.db.delete_skill_row(db_skill["id"])
        # The system prompt's skill list reads the cache.
        for skill_id in set(self._cache) - found_ids:
            del self._cache[skill_id]
        self._entries = entries
        self.read_only_index_complete = index_complete
        if self._on_scan is not None:
            self._on_scan()

        logger.info("Discovered %d skills", len(discovered))
        return discovered

    def session_skill_set(self) -> SessionSkillSet:
        """The read-only skills of the last scan, for a new session.

        It has every read-only skill, on or off: the off check stays live,
        so a skill that a person turns on during the session works in it.
        """
        skills: dict[str, SessionSkill] = {}
        for skill_id, entry in self._entries.items():
            meta = self._cache.get(skill_id)
            if entry.source == SOURCE_WORKSPACE or meta is None:
                continue
            skills[skill_id] = SessionSkill(
                id=skill_id,
                source=entry.source,
                path=entry.path,
                version=meta.version,
                digest=entry.digest,
                name=meta.name,
                description=meta.description,
                model_invocable=meta.model_invocable,
            )
        return SessionSkillSet(MappingProxyType(skills))

    async def get_skill(
        self, skill_id: str, skill_set: SessionSkillSet | None = None,
    ) -> SkillContent | None:
        """Load full SKILL.md content + metadata for a skill."""
        entry = self.resolve(skill_id, skill_set)
        if entry is None:
            return None
        skill_dir = entry.path
        skill_md = skill_dir / "SKILL.md"
        if not await asyncio.to_thread(os.path.isfile, skill_md):
            return None

        raw = await asyncio.to_thread(skill_md.read_text, encoding="utf-8")
        fm, body = self._skill_md(entry.source, raw)

        held = skill_set.get(skill_id) if skill_set is not None else None
        if held is not None and (held.source != entry.source or held.path != skill_dir):
            held = None
        cached = self._cache.get(skill_id)
        scanned = self._entries.get(skill_id)
        if cached and (scanned is None or scanned.path == skill_dir):
            # Releases can share a content-addressed folder. Keep the pinned
            # release label; unversioned folders still use their live metadata.
            label = held if held is not None and held.digest is not None else cached
            return SkillContent(
                id=cached.id, name=label.name, description=label.description,
                version=label.version,
                enabled=cached.enabled,
                user_invocable=cached.user_invocable,
                model_invocable=cached.model_invocable,
                allowed_tools=cached.allowed_tools,
                has_references=cached.has_references,
                has_scripts=cached.has_scripts,
                has_assets=cached.has_assets,
                metadata=cached.metadata,
                created_at=cached.created_at,
                updated_at=cached.updated_at,
                source=entry.source,
                content=body,
                raw=raw,
                digest=entry.digest,
            )

        # Fallback: the session's values for its folder, else the source's,
        # else the file's
        if held is not None:
            name, description, version = held.name, held.description, held.version
        else:
            name = entry.name if entry.name is not None else fm.get("name", skill_id)
            description = (
                entry.description if entry.description is not None
                else fm.get("description", "")
            )
            version = (
                entry.version if entry.version is not None
                else str(fm.get("version", "1.0.0"))
            )
        return SkillContent(
            id=skill_id, name=name, description=description,
            version=version,
            content=body, raw=raw,
            has_references=(skill_dir / "references").is_dir(),
            has_scripts=(skill_dir / "scripts").is_dir(),
            has_assets=(skill_dir / "assets").is_dir(),
            source=entry.source,
            digest=entry.digest,
        )

    async def create_skill(
        self,
        name: str,
        description: str,
        content: str = "",
        version: str = "1.0.0",
    ) -> SkillMeta:
        """Create a new skill directory + SKILL.md and index in DB.

        Raises :class:`SkillExistsError` when ``skills/`` already has a
        folder for the id, also one with no ``SKILL.md``: a create never
        writes into a folder that it did not make. Raises
        :class:`SkillContentError` for a description that is too long.
        """
        ensure_not_locked("create a skill")
        if is_qualified_id(name.strip()):
            # A name in the shape of a qualified id names a skill of a
            # read-only source, never a new workspace skill.
            live = self._read_only_entry(name.strip())
            if live is not None:
                raise ReadOnlySkillError(
                    f"A skill with the id {name.strip()!r} is provided by "
                    f"{live[0].label} and cannot be changed here. Choose a "
                    f"different name."
                )
            raise SkillIdError(
                f"invalid name {name!r} for a new skill: a skill that this "
                f"agent makes has an id with no '@' and no '/'"
            )
        skill_id = _workspace_id(_slugify(name))
        skill_dir = self.workspace_source.folder(skill_id)
        live = self._read_only_entry(skill_id)
        if live is not None:
            raise ReadOnlySkillError(
                f"A skill with the id {skill_id!r} is provided by {live[0].label} "
                f"and cannot be changed here. Choose a different name."
            )

        problem = description_problem(description)
        if problem is not None:
            raise SkillContentError(problem)

        # Build SKILL.md
        raw = _build_skill_md(name, description, content, version)

        def _write_skill() -> None:
            self.skills_dir.mkdir(parents=True, exist_ok=True)
            # One step that fails when the folder exists, so two creates
            # with one id cannot both write.
            try:
                skill_dir.mkdir()
            except FileExistsError:
                raise SkillExistsError(skill_id) from None
            try:
                (skill_dir / "SKILL.md").write_text(raw, encoding="utf-8")
            except BaseException:
                shutil.rmtree(skill_dir, ignore_errors=True)
                raise

        await asyncio.to_thread(_write_skill)

        # A new skill is on. A preference that a removed folder left behind
        # does not apply to it.
        await self.db.delete_skill_preference(skill_id)
        # Sync to DB
        await self.db.upsert_skill(
            skill_id=skill_id, name=name, description=description,
            version=version,
        )

        meta = SkillMeta(
            id=skill_id, name=name, description=description,
            version=version,
        )
        self._cache[skill_id] = meta
        self._entries[skill_id] = SkillEntry(skill_id, SOURCE_WORKSPACE, skill_dir)
        return meta

    async def make_own_copy(
        self, skill_id: str, copy_id: str, source: Path, *,
        name: str, description: str, version: str,
    ) -> None:
        """Make ``skills/<copy_id>`` an own copy of the read-only skill
        ``skill_id`` from the folder ``source``, then turn ``skill_id`` off.

        Nerve writes the frontmatter of the copy from ``name``,
        ``description`` and ``version``. After it comes the text of
        ``source/SKILL.md`` after its frontmatter block, as it is and with
        no parse, so no frontmatter key of that file gets into the copy.
        Each other file of ``source`` is copied byte for byte, at the same
        path. The copy is
        written into a new hidden folder beside ``skills/`` and renamed into
        place; an existing ``skills/<copy_id>`` is never changed. When the
        off step fails, the copy is removed.

        Raises :class:`SkillExistsError` when ``skills/`` has an entry for
        ``copy_id``, :class:`ReadOnlySkillError` when a read-only source has
        the id ``copy_id``, :class:`RequiredSkillError` when a source marks
        ``skill_id`` required, and :class:`SkillCopyError` when the
        frontmatter does not read back or ``skills/`` is on another file
        system than the workspace.
        """
        ensure_not_locked("make an own copy of a skill")
        skill_id = validate_skill_id(skill_id)
        copy_id = _workspace_id(copy_id)
        required_by = self._required_by(skill_id)
        if required_by is not None:
            raise RequiredSkillError(required_by.required_message)
        live = self._read_only_entry(copy_id)
        if live is not None:
            raise ReadOnlySkillError(
                f"A skill with the id {copy_id!r} is provided by {live[0].label}. "
                f"Nerve cannot make an own copy with this id."
            )
        target = self.workspace_source.folder(copy_id)
        skills_dir = self.skills_dir

        def _copy() -> None:
            # The bytes as text, with the line ends of the file.
            raw = (source / "SKILL.md").read_bytes().decode("utf-8").removeprefix(_BOM)
            eol = "\r\n" if "\r\n" in raw else "\n"
            after = _text_after_frontmatter(raw)
            # Only the frontmatter is new: the rest keeps each space, line
            # and line end.
            text = _copy_frontmatter(name, description, version, eol) + (
                after if after is not None else eol + raw
            )
            expected = {"name": name, "description": description, "version": version}
            # As the scan reads it: text mode, then the workspace reader.
            if _parse_skill_md(io.StringIO(text, newline=None).read())[0] != expected:
                raise SkillCopyError(
                    "Nerve cannot write the name and the description of this skill "
                    "as the frontmatter of a copy."
                )
            others = [rel for rel in _files_under(source) if rel != "SKILL.md"]
            skills_dir.mkdir(parents=True, exist_ok=True)
            if os.path.lexists(target):
                raise SkillExistsError(copy_id)
            # On the file system of skills/, so the rename puts the whole
            # copy in place in one step. os.mkdir gives the folder the mode
            # of a new folder of the agent.
            folder = skills_dir.parent / f"{COPY_FOLDER_PREFIX}{copy_id}-{secrets.token_hex(4)}"
            os.mkdir(folder)
            try:
                (folder / "SKILL.md").write_bytes(text.encode("utf-8"))
                for rel in others:
                    (folder / rel).parent.mkdir(parents=True, exist_ok=True)
                    shutil.copyfile(source / rel, folder / rel)
                if os.path.lexists(target):
                    raise SkillExistsError(copy_id)
                try:
                    os.rename(folder, target)
                except OSError as e:
                    if os.path.lexists(target):
                        raise SkillExistsError(copy_id) from None
                    if e.errno == errno.EXDEV:
                        raise SkillCopyError(
                            "skills/ is on another file system than the workspace, so "
                            "Nerve cannot put a copy in place in one step."
                        ) from None
                    raise
            except BaseException:
                shutil.rmtree(folder, ignore_errors=True)
                raise

        await asyncio.to_thread(_copy)
        try:
            await self._set_enabled(skill_id, False)
        except BaseException:
            await asyncio.to_thread(shutil.rmtree, target, True)
            raise

    async def update_skill(self, skill_id: str, content: str) -> SkillMeta | None:
        """Update SKILL.md content (full raw file), re-parse frontmatter, sync DB.

        Raises :class:`SkillContentError` for a frontmatter with a problem
        (:func:`frontmatter_problem`), before Nerve writes: the file stays
        as it is. A text with no frontmatter block is written: its name is
        the id, and its description is empty. A description that the text
        changes and that is too long raises it too; a long one that the
        skill has already can stay.
        """
        ensure_not_locked("update a skill")
        skill_id = validate_skill_id(skill_id)
        self._refuse_read_only(skill_id)
        skill_dir = self.workspace_source.folder(_workspace_id(skill_id))
        skill_md = skill_dir / "SKILL.md"
        if not skill_md.exists():
            return None
        problem = frontmatter_problem(content)
        if problem is not None:
            raise SkillContentError(problem)
        # The name and the description come only from text.
        fm, _ = _parse_skill_md(content)
        name = fm.get("name")
        name = name if isinstance(name, str) and name.strip() else skill_id
        description = _description_of(fm)
        problem = description_problem(description)
        if problem is not None:
            before = await asyncio.to_thread(skill_md.read_text, encoding="utf-8", errors="replace")
            if description != _description_of(_parse_skill_md(before)[0]):
                raise SkillContentError(problem)
        version = fm.get("version", "1.0.0")

        await asyncio.to_thread(skill_md.write_text, content, encoding="utf-8")

        await self.db.upsert_skill(
            skill_id=skill_id, name=name, description=description,
            version=str(version),
            user_invocable=fm.get("user-invocable", True),
            model_invocable=not fm.get("disable-model-invocation", False),
        )

        meta = SkillMeta(
            id=skill_id, name=name, description=description,
            version=str(version),
            enabled=await self.db.skill_enabled(skill_id),
            has_references=(skill_dir / "references").is_dir(),
            has_scripts=(skill_dir / "scripts").is_dir(),
            has_assets=(skill_dir / "assets").is_dir(),
        )
        self._cache[skill_id] = meta
        self._entries[skill_id] = SkillEntry(skill_id, SOURCE_WORKSPACE, skill_dir)
        return meta

    async def delete_skill(self, skill_id: str) -> bool:
        """Remove the skill directory, the index row, the preference and the
        usage records."""
        ensure_not_locked("delete a skill")
        skill_id = validate_skill_id(skill_id)
        self._refuse_read_only(skill_id)
        skill_dir = self.workspace_source.folder(_workspace_id(skill_id))
        if skill_dir.exists():
            await asyncio.to_thread(shutil.rmtree, skill_dir)
        await self.db.delete_skill_records(skill_id)
        self._cache.pop(skill_id, None)
        self._entries.pop(skill_id, None)
        return True

    async def toggle_skill(self, skill_id: str, enabled: bool) -> bool:
        """Turn a skill on or off. The choice is kept apart from the index,
        so it holds across a restart, a reload and a sync. A required skill
        is refused first, also on a locked instance."""
        skill_id = validate_skill_id(skill_id)
        required_by = self._required_by(skill_id)
        if required_by is not None:
            raise RequiredSkillError(required_by.required_message)
        ensure_not_locked("toggle a skill")
        existing = await self.db.get_skill_row(skill_id)
        if not existing:
            return False
        await self._set_enabled(skill_id, enabled)
        return True

    async def turn_on(self, skill_id: str) -> None:
        """Turn a skill on for a person's add of a library item, also when
        the scan did not index it (its archive did not arrive). The caller
        checks the lock."""
        await self._set_enabled(validate_skill_id(skill_id), True)

    async def _set_enabled(self, skill_id: str, enabled: bool) -> None:
        await self.db.update_skill_enabled(skill_id, enabled)
        if skill_id in self._cache:
            self._cache[skill_id].enabled = enabled
        if self._on_toggle is not None:
            self._on_toggle(skill_id)

    async def is_enabled(self, skill_id: str) -> bool:
        """Whether the skill is on now: required by its source, or on in the
        database. It reads both at each call, so a change on the Skills page
        or of the source applies to a running session."""
        skill_id = validate_skill_id(skill_id)
        if self._required_by(skill_id) is not None:
            return True
        return await self.db.skill_enabled(skill_id)

    async def list_references(
        self, skill_id: str, skill_set: SessionSkillSet | None = None,
    ) -> list[str]:
        """List reference files in a skill's references/ directory."""
        entry = self.resolve(skill_id, skill_set)
        if entry is None:
            return []
        return await asyncio.to_thread(_files_under, entry.path / "references")

    async def list_files(
        self, skill_id: str, skill_set: SessionSkillSet | None = None,
    ) -> SkillFileList:
        """The files of a skill that ``skill_read_reference`` reads: each
        file of the skill folder other than ``SKILL.md`` and the files under
        ``scripts/``, as paths relative to the skill folder. Hidden names are
        left out. At most :data:`MAX_LISTED_FILES` paths in path order, and
        the walk looks at no more than :data:`MAX_WALKED_ENTRIES` entries
        (:class:`SkillFileList`)."""
        entry = self.resolve(skill_id, skill_set)
        if entry is None:
            return SkillFileList(paths=[], more=0, complete=True, walked=0)
        return await asyncio.to_thread(_skill_files, entry.path, MAX_WALKED_ENTRIES)

    async def list_scripts(
        self, skill_id: str, skill_set: SessionSkillSet | None = None,
    ) -> list[str]:
        """List script files in a skill's scripts/ directory."""
        entry = self.resolve(skill_id, skill_set)
        if entry is None:
            return []
        return await asyncio.to_thread(_files_under, entry.path / "scripts")

    async def read_reference(
        self, skill_id: str, rel_path: str, skill_set: SessionSkillSet | None = None,
    ) -> SkillFile | None:
        """A file of a skill. ``rel_path`` is first a path relative to the
        ``references/`` folder of the skill, then, when no file is there, a
        path relative to the skill folder. The real path of the file (after
        each link) must be inside the skill folder. ``None`` when no such
        file exists.

        The text of a text file is read as text. An image
        (:func:`~nerve.skills.library_files.file_kind`) has no text, and
        neither does another file that is not UTF-8 text."""
        entry = self.resolve(skill_id, skill_set)
        if entry is None:
            return None
        skill_dir = entry.path

        def _read() -> SkillFile | None:
            root = skill_dir.resolve()
            for candidate in (skill_dir / "references" / rel_path, skill_dir / rel_path):
                # Prevent path traversal, also through a link.
                real = candidate.resolve()
                try:
                    rel = real.relative_to(root).as_posix()
                except ValueError:
                    continue
                if not real.is_file():
                    continue
                size = real.stat().st_size
                if file_kind(rel) == KIND_IMAGE:
                    return SkillFile(real, rel, size, None)
                try:
                    text = real.read_text(encoding="utf-8")
                except UnicodeDecodeError:
                    text = None
                return SkillFile(real, rel, size, text)
            return None

        return await asyncio.to_thread(_read)

    async def run_script(
        self,
        skill_id: str,
        rel_path: str,
        args: str = "",
        skill_set: SessionSkillSet | None = None,
    ) -> str:
        """Execute a script from a skill's scripts/ directory."""
        entry = self.resolve(skill_id, skill_set)
        if entry is None:
            return f"Error: skill not found: {skill_id}"
        skill_dir = entry.path
        script_file = skill_dir / "scripts" / rel_path
        # Prevent path traversal
        try:
            script_file.resolve().relative_to(skill_dir.resolve())
        except ValueError:
            return "Error: path traversal detected"
        if not script_file.exists() or not script_file.is_file():
            return f"Error: script not found: {rel_path}"

        # Detect interpreter
        suffix = script_file.suffix.lower()
        if suffix == ".py":
            cmd = ["python3", str(script_file)]
        elif suffix in (".sh", ".bash"):
            cmd = ["bash", str(script_file)]
        else:
            cmd = [str(script_file)]

        if args:
            cmd.extend(args.split())

        try:
            result = await asyncio.to_thread(
                subprocess.run,
                cmd,
                capture_output=True,
                text=True,
                timeout=30,
                cwd=str(skill_dir),
            )
            output = result.stdout
            if result.returncode != 0:
                output += f"\nSTDERR: {result.stderr}\nExit code: {result.returncode}"
            return output
        except subprocess.TimeoutExpired:
            return "Error: script timed out (30s)"
        except Exception as e:
            return f"Error running script: {e}"

    async def get_enabled_summaries(self) -> list[dict]:
        """Return name+description+source for all enabled model-invocable skills.

        Used for system prompt injection (progressive disclosure level 1).
        """
        db_skills = await self.db.list_skills()
        summaries = []
        for s in db_skills:
            # A suspended skill can stay in the index until the scan after
            # the read.
            if s["enabled"] and s["model_invocable"] and self._withheld(s["id"]) is None:
                summaries.append({
                    "id": s["id"],
                    "name": s["name"],
                    "description": s["description"],
                    "source": self.source(s["id"]),
                })
        return summaries

    async def session_summaries(self, skill_set: SessionSkillSet) -> list[dict]:
        """The skills of a session that are on and model invocable: the
        read-only skills of ``skill_set`` and the live workspace skills.
        Sorted by name, as :meth:`get_enabled_summaries`."""
        preferences = await self.db.get_skill_preferences()
        summaries = [
            {
                "id": skill.id,
                "name": skill.name,
                "description": skill.description,
                "source": skill.source,
            }
            for skill in skill_set.skills.values()
            if skill.model_invocable
            and (preferences.get(skill.id, True) or self._required_by(skill.id) is not None)
            and self.source_available(skill.source)
            and self._withheld(skill.id) is None
        ]
        held = {
            skill.id for skill in skill_set.skills.values()
            if self.source_available(skill.source)
        }
        summaries.extend(
            s for s in await self.get_enabled_summaries()
            if s["source"] == SOURCE_WORKSPACE and s["id"] not in held
        )
        return sorted(summaries, key=lambda s: (s["name"], s["id"]))

    async def record_usage(
        self,
        skill_id: str,
        session_id: str | None = None,
        invoked_by: str = "model",
        duration_ms: int | None = None,
        success: bool = True,
        error: str | None = None,
        *,
        source: str | None = None,
        version: str | None = None,
        digest: str | None = None,
        action: str = ACTION_GET,
    ) -> None:
        """Log a skill invocation (``action="get"``), a create or an
        update, for statistics."""
        await self.db.record_skill_usage(
            skill_id=skill_id,
            session_id=session_id,
            invoked_by=invoked_by,
            duration_ms=duration_ms,
            success=success,
            error=error,
            source=source,
            version=version,
            digest=digest,
            action=action,
        )

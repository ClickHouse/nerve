"""Skill sources: where the skills of an instance come from.

A source has a name, a label for messages, and a read-only flag. It lists its
skills and resolves one id to a folder that holds ``SKILL.md``. The folder of
an id is the source's own choice: it need not be ``<root>/<id>``, and two
reads can give two folders.

The sources of Nerve:

- ``workspace``: ``<workspace>/skills/<id>/``. Writable, bare ids.
- ``platform``: ``<config_dir>/skills/<id>/``, next to ``platform.md``.
  Read only, bare ids. A locked instance does not read it.
- ``library`` (``nerve/skills/library.py``), in external mode only: the
  library of the MCP gateway. Read only, qualified ids.

An id is bare (``deploy``) or qualified (``@<scope>/<slug>``). Only a source
that is not ``workspace`` can serve a qualified id.
"""

from __future__ import annotations

import logging
import os
import re
from abc import ABC, abstractmethod
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

logger = logging.getLogger(__name__)

SOURCE_WORKSPACE = "workspace"
SOURCE_PLATFORM = "platform"

# A bare id is one path component and nothing else: no separator, on either
# platform, and no drive or UNC prefix. It is wider than what _slugify gives,
# because the filesystem is the source of truth here and discover() takes the
# folder names that it finds: a folder `My_Skill` that exists must stay
# editable.
BARE_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._+-]{0,127}\Z")

# ``@<scope>/<slug>``: a scope of lowercase letters, digits and '-', and a slug
# that is a bare id.
QUALIFIED_ID_RE = re.compile(
    r"@(?P<scope>[a-z0-9][a-z0-9-]{0,62})/(?P<slug>[A-Za-z0-9][A-Za-z0-9._+-]{0,127})\Z"
)


def is_bare_id(skill_id: object) -> bool:
    return isinstance(skill_id, str) and BARE_ID_RE.match(skill_id) is not None


def is_qualified_id(skill_id: object) -> bool:
    return isinstance(skill_id, str) and QUALIFIED_ID_RE.match(skill_id) is not None


def is_skill_id(skill_id: object) -> bool:
    """Whether ``skill_id`` has the shape of a bare or a qualified id."""
    return is_bare_id(skill_id) or is_qualified_id(skill_id)


@dataclass(frozen=True)
class SkillEntry:
    """One skill as a source gives it."""

    id: str
    source: str
    path: Path
    # The digest of the skill's content, when the source gives one.
    digest: str | None = None
    # The name, the description and the version that the source gives. Each
    # one that is not None wins over the value in SKILL.md.
    name: str | None = None
    description: str | None = None
    version: str | None = None
    # A required skill is on, and a person cannot turn it off.
    required: bool = False


class SkillSource(ABC):
    """The interface of a skill source."""

    name: str = ""
    # Used in messages: "This skill is provided by <label> ...".
    label: str = ""
    unavailable_hint = "It is available in a new session."
    read_only: bool = True
    # Whether Nerve reads the YAML frontmatter of the source's SKILL.md
    # files. A source that does not gives the name, the description and the
    # version in its entries; Nerve then takes the body after the
    # frontmatter block as text and parses nothing.
    reads_frontmatter: bool = True

    @property
    def read_only_message(self) -> str:
        return f"This skill is provided by {self.label} and cannot be changed here."

    @property
    def required_message(self) -> str:
        return f"Required by {self.label}"

    def available(self) -> bool:
        """Whether the source is read now. A locked instance does not read
        the platform source, for example."""
        return True

    def required(self, skill_id: str) -> bool:
        """Whether the source marks ``skill_id`` required, also when it
        cannot serve the skill now. Blocking."""
        return False

    def withheld(self, skill_id: str) -> str | None:
        """A sentence for the model when the source holds ``skill_id`` back
        now, also from a session whose skill set has it; ``None`` when it
        does not. Blocking."""
        return None

    @abstractmethod
    def accepts(self, skill_id: str) -> bool:
        """Whether ``skill_id`` has a shape that this source can serve."""

    @abstractmethod
    def list_skills(self) -> list[SkillEntry]:
        """All skills of the source, one entry for each id.

        Blocking. A read-only source that cannot be read logs an error and
        gives the skills that it could read.
        """

    @abstractmethod
    def resolve(self, skill_id: str) -> SkillEntry | None:
        """The skill for ``skill_id`` when the source has it now. Blocking."""


class WorkspaceSource(SkillSource):
    """``<workspace>/skills``: the agent's own skills, writable, bare ids."""

    name = SOURCE_WORKSPACE
    label = "this agent"
    read_only = False

    def __init__(self, root: Path):
        self.root = root

    def accepts(self, skill_id: str) -> bool:
        return is_bare_id(skill_id)

    def folder(self, skill_id: str) -> Path:
        """Where the skill for a bare id is, or would be."""
        return self.root / skill_id

    def list_skills(self) -> list[SkillEntry]:
        entries = []
        for sdir in sorted(self.root.iterdir()):
            if sdir.is_dir() and (sdir / "SKILL.md").exists():
                entries.append(SkillEntry(sdir.name, self.name, sdir))
        return entries

    def resolve(self, skill_id: str) -> SkillEntry | None:
        if not self.accepts(skill_id):
            return None
        sdir = self.folder(skill_id)
        return SkillEntry(skill_id, self.name, sdir) if (sdir / "SKILL.md").is_file() else None


class PlatformSource(SkillSource):
    """``<config_dir>/skills``: skills that the operator or the hosting
    platform writes. Read only, bare ids. Another party owns the folder, so
    a part that Nerve cannot read is logged and skipped."""

    name = SOURCE_PLATFORM
    label = "the platform"
    read_only = True

    def __init__(self, root: Path, *, is_locked: Callable[[], bool]):
        self.root = root
        self._is_locked = is_locked

    def available(self) -> bool:
        return not self._is_locked()

    def accepts(self, skill_id: str) -> bool:
        return is_bare_id(skill_id)

    def list_skills(self) -> list[SkillEntry]:
        try:
            sdirs = sorted(self.root.iterdir()) if self.root.is_dir() else []
        except OSError as e:
            logger.error("Failed to read platform skills in %s: %s", self.root, e)
            return []
        entries = []
        for sdir in sdirs:
            try:
                if not (sdir / "SKILL.md").is_file():
                    continue
            except OSError as e:
                logger.error("Failed to read platform skill %s: %s", sdir.name, e)
                continue
            if not is_bare_id(sdir.name):
                logger.warning(
                    "Skipping platform skill %r: not a valid skill id", sdir.name,
                )
                continue
            entries.append(SkillEntry(sdir.name, self.name, sdir))
        return entries

    def resolve(self, skill_id: str) -> SkillEntry | None:
        """``os.path.isfile`` gives False for a path that Nerve cannot
        search, where ``Path.exists`` raises ``PermissionError``, so such a
        path means "no platform skill" and the lookup of every other skill
        still works."""
        if not self.accepts(skill_id):
            return None
        sdir = self.root / skill_id
        if not os.path.isfile(sdir / "SKILL.md"):
            return None
        return SkillEntry(skill_id, self.name, sdir)

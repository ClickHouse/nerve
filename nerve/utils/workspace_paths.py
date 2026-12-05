"""Path resolution and file exclusions shared by workspace tools and routes."""

from __future__ import annotations

import os
from fnmatch import fnmatchcase
from pathlib import Path


def is_excluded(rel_parts: tuple[str, ...], is_dir: bool, patterns: list[str]) -> bool:
    """Whether a workspace-relative path, or any directory above it, is excluded.

    ``rel_parts`` are the path's components from the workspace root. Every
    prefix is tested, so excluding ``tmp`` hides ``tmp/a/b.txt`` too.
    """
    for i in range(len(rel_parts)):
        name = rel_parts[i]
        sub = "/".join(rel_parts[: i + 1])
        component_is_dir = is_dir if i == len(rel_parts) - 1 else True
        for raw in patterns:
            pat = raw.strip()
            dir_only = pat.endswith("/")
            pat = pat.strip("/")
            if not pat or (dir_only and not component_is_dir):
                continue
            if "/" in pat:
                if fnmatchcase(sub, pat):
                    return True
            elif fnmatchcase(name, pat):
                return True
    return False


def resolve_workspace_path(workspace: Path, rel: str, patterns: list[str]) -> Path | None:
    """The path ``rel`` names inside the workspace, or None.

    None when it resolves outside the workspace, or when either the path as
    asked or the path it resolves to is excluded.
    """
    root = workspace.resolve()
    rel = (rel or "").strip()
    if rel.startswith("/"):
        return None
    try:
        asked = root / rel
        resolved = asked.resolve()
    except (OSError, RuntimeError, ValueError):
        return None
    if not resolved.is_relative_to(root):
        return None
    if resolved == root:
        return resolved
    try:
        is_dir = resolved.is_dir()
    except (OSError, ValueError):
        return None
    try:
        # Lexical, so ".." is folded without following symlinks.
        asked_parts = Path(os.path.normpath(asked)).relative_to(root).parts
    except ValueError:
        return None
    resolved_parts = resolved.relative_to(root).parts
    if is_excluded(asked_parts, is_dir, patterns) or is_excluded(resolved_parts, is_dir, patterns):
        return None
    return resolved


def workspace_download_is_allowed(
    workspace: Path, path: str, resolved: Path, patterns: list[str],
) -> bool:
    """Whether the requested file path passes the web download rules."""
    root = workspace.resolve()
    if not resolved.is_relative_to(root):
        return False

    # Keep the requested name under either spelling of the workspace root.
    # Resolving it first would lose excluded names of links within a
    # workspace configured through a symlink.
    asked = Path(os.path.abspath(path))
    configured_root = Path(os.path.abspath(workspace))
    if asked.is_relative_to(configured_root):
        rel = asked.relative_to(configured_root)
    elif asked.is_relative_to(root):
        rel = asked.relative_to(root)
    else:
        rel = resolved.relative_to(root)
    # A symlink before ".." can make the normalized path and the path
    # that would be served differ. Both must point to the approved file.
    return resolve_workspace_path(root, rel.as_posix(), patterns) == resolved

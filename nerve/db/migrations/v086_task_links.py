"""V86: links from tasks to GitHub pull requests.

``pull_requests`` has one row for each pull request that a task links to, with
the last state that Nerve read from GitHub. ``seen_at`` is the time of that
state and ``tried_at`` the time of the last attempt, which can have failed
with ``error``. ``state`` is NULL until the first answer.

``task_links`` says which tasks link to it. ``role``: the task ends with the
pull request (``closes``), or it is only ``related``. NULL: Nerve found the
link and has not read the pull request yet, which decides the role.
``found_by`` tells where the link comes from. The actor columns follow v048.
Both tables compare URLs without case, as GitHub does.

An existing install gets the links of its open tasks: the pull request URLs
below ``## Updates``, where the notes of a task are. They come from the search
index, so no task file is read and a missing one does not matter. The text is
read as bytes, so that invalid UTF-8 cannot stop the update. GitHub is not
asked here. A second run adds nothing.
"""

from __future__ import annotations

import logging
import re
from datetime import datetime, timezone

import aiosqlite

logger = logging.getLogger(__name__)

SQL = """
CREATE TABLE IF NOT EXISTS pull_requests (
    url            TEXT PRIMARY KEY COLLATE NOCASE,
    repo           TEXT NOT NULL,
    number         INTEGER NOT NULL,
    state          TEXT,
    title          TEXT,
    review         TEXT,
    checks_failed  INTEGER NOT NULL DEFAULT 0,
    checks_running INTEGER NOT NULL DEFAULT 0,
    own            INTEGER,
    merged_at      TEXT,
    closed_at      TEXT,
    seen_at        TEXT,
    tried_at       TEXT,
    error          TEXT
);

CREATE TABLE IF NOT EXISTS task_links (
    task_id            TEXT NOT NULL REFERENCES tasks(id),
    url                TEXT NOT NULL COLLATE NOCASE REFERENCES pull_requests(url),
    role               TEXT,
    found_by           TEXT NOT NULL,
    created_at         TEXT NOT NULL,
    actor_id           TEXT REFERENCES actor_refs(id),
    caused_by_actor_id TEXT REFERENCES actor_refs(id),
    PRIMARY KEY (task_id, url)
);

CREATE INDEX IF NOT EXISTS idx_task_links_url ON task_links(url);
"""

# Copies of the rules in the code of today. A migration must not change with it.
_UPDATES = re.compile(rb"^## Updates[ \t\r]*$", re.MULTILINE)
_PULL_URL = re.compile(
    rb"https://github\.com/"
    rb"([A-Za-z0-9][A-Za-z0-9-]{0,38}/(?!\.+/)[A-Za-z0-9._-]{1,100})/"
    rb"pull/([1-9][0-9]{0,8})(?![A-Za-z0-9-])"
)
_LINK_LIMIT = 50


def _links(text: bytes) -> list[tuple[str, int]]:
    """Repository and number of each pull request in the notes of a task."""
    headings = [match.end() for match in _UPDATES.finditer(text)]
    if not headings:
        return []
    found: dict[bytes, tuple[str, int]] = {}
    for match in _PULL_URL.finditer(text, headings[-1]):
        found.setdefault(match[0].lower(), (match[1].decode(), int(match[2])))
    return list(found.values())[:_LINK_LIMIT]


async def up(db: aiosqlite.Connection) -> None:
    await db.executescript(SQL)
    # CROSS JOIN keeps this order: one scan of the index, which has no fast
    # way to find a task. The other order scans it once for each open task.
    links = []
    async with db.execute(
        "SELECT t.id, CAST(f.content AS BLOB) FROM tasks_fts f "
        "CROSS JOIN tasks t ON t.id = f.task_id WHERE t.status != 'done'",
    ) as cursor:
        async for task_id, text in cursor:  # a few texts in memory, not all
            links += [
                (task_id, f"https://github.com/{repo}/pull/{number}", repo, number)
                for repo, number in _links(text or b"")
            ]
    now = datetime.now(timezone.utc).isoformat()
    await db.executemany(
        "INSERT OR IGNORE INTO pull_requests (url, repo, number) VALUES (?, ?, ?)",
        [link[1:] for link in links],
    )
    await db.executemany(
        "INSERT OR IGNORE INTO task_links (task_id, url, found_by, created_at) "
        "VALUES (?, ?, 'old', ?)",
        [(task_id, url, now) for task_id, url, _, _ in links],
    )
    logger.info("v086: %d pull requests found in the notes of open tasks", len(links))

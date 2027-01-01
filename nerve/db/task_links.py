"""Links from tasks to GitHub pull requests (tables ``task_links`` and ``pull_requests``).

A change here does not touch the task row: ``updated_at`` and ``revision``
stay, so a card does not jump and no agent gets a conflict because a check of
a pull request failed.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Iterable
from datetime import datetime, timezone

from nerve.identity import UNATTRIBUTED, Attribution
from nerve.utils.github_pulls import PULL_URL

logger = logging.getLogger(__name__)

# The task ends with the pull request, or is only related to it. A link has no
# role until Nerve has read its pull request for the first time.
CLOSES = "closes"
RELATED = "related"

# ``found_by`` of a link that the agent set itself. The others: ``note``,
# ``source``, ``chat``, and ``old`` for the links that v086 made.
BY_TOOL = "tool"

MAX_TASK_LINKS = 50

# A pull request in a task row. The title is not here: it is text of other
# people, and only the detail of a task shows it.
_PULL_COLUMNS = (
    "p.url, p.repo, p.number, p.state, p.review, p.checks_failed, p.checks_running, "
    "p.seen_at, p.error"
)
# A change of one of these is news for somebody who looks at the task.
_VISIBLE = ("state", "title", "review", "checks_failed", "checks_running", "error")


class TaskLinkStore:
    """Mixin providing the links of tasks and the state of their pull requests."""

    async def add_task_links(
        self, task_id: str, urls: Iterable[str], *, found_by: str, role: str | None = None,
        linked_at: str | None = None, attribution: Attribution = UNATTRIBUTED,
    ) -> list[str]:
        """Link pull requests to a task; return the URLs whose link is new or changed.

        A link that exists stays as it is, except that :data:`BY_TOOL` sets its
        role. A new link without a ``role`` gets one when Nerve knows the pull
        request already. Above :data:`MAX_TASK_LINKS` a new link is left out.
        ``linked_at`` defaults to now.
        """
        urls = list(urls)
        if not urls:
            return []  # most calls of a task tool name no pull request
        changed, left_out = [], 0
        async with self._atomic():
            async with self.db.execute(
                "SELECT url, role FROM task_links WHERE task_id = ?", (task_id,),
            ) as cursor:
                roles = {row["url"].lower(): row["role"] async for row in cursor}
            for url in urls:
                key = url.lower()
                if key in roles:
                    if found_by == BY_TOOL and roles[key] != role:
                        await self.db.execute(
                            "UPDATE task_links SET role = ?, found_by = ?, actor_id = ?, "
                            "caused_by_actor_id = ? WHERE task_id = ? AND url = ?",
                            (role, found_by, attribution.actor_id,
                             attribution.caused_by_actor_id, task_id, url),
                        )
                        changed.append(url)
                    continue
                if len(roles) >= MAX_TASK_LINKS:
                    left_out += 1
                    continue
                match = PULL_URL.fullmatch(url)
                if match is None:
                    raise ValueError("not the URL of a pull request")
                await self.db.execute(
                    "INSERT OR IGNORE INTO pull_requests (url, repo, number) VALUES (?, ?, ?)",
                    (url, f"{match['owner']}/{match['repo']}", int(match["number"])),
                )
                await self.db.execute(
                    "INSERT INTO task_links (task_id, url, role, found_by, created_at, "
                    "actor_id, caused_by_actor_id) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (task_id, url, role, found_by,
                     linked_at or datetime.now(timezone.utc).isoformat(),
                     attribution.actor_id, attribution.caused_by_actor_id),
                )
                await self._give_roles(url)
                roles[key] = role
                changed.append(url)
        if left_out:
            logger.warning(
                "Task %s has %d links already; %d more were left out",
                task_id, MAX_TASK_LINKS, left_out,
            )
        return changed

    async def _give_roles(self, url: str) -> None:
        """Give the links to ``url`` their role, when GitHub has told about the
        pull request: ``closes`` when it is of the own account and had not
        ended before the task was created, else ``related``. Each answer of
        GitHub does this again, because a stored state can be old. A role that
        the agent set stays. Caller must hold ``_atomic()``."""
        await self.db.execute(
            """UPDATE task_links SET role = (
                   SELECT CASE WHEN p.own AND NOT coalesce(
                       julianday(coalesce(p.merged_at, p.closed_at)) < julianday(t.created_at), 0)
                       THEN ? ELSE ? END
                   FROM pull_requests p, tasks t
                   WHERE p.url = task_links.url AND t.id = task_links.task_id)
               WHERE url = ? AND found_by != ?
                   AND (SELECT own FROM pull_requests WHERE url = ?) IS NOT NULL""",
            (CLOSES, RELATED, url, BY_TOOL, url),
        )

    async def list_task_links(self, task_id: str) -> list[dict]:
        """All pull requests of a task, by number, each with its title, ``role`` and ``found_by``."""
        async with self.db.execute(
            f"SELECT {_PULL_COLUMNS}, p.title, l.role, l.found_by FROM task_links l "
            "JOIN pull_requests p ON p.url = l.url WHERE l.task_id = ? ORDER BY p.number, p.url",
            (task_id,),
        ) as cursor:
            return [dict(row) async for row in cursor]

    async def _with_pull_requests(self, rows: list[dict]) -> list[dict]:
        """Add ``pull_requests`` to task rows: the ones that the task ends with, by number.

        One query for all rows.
        """
        of_task: dict[str, list[dict]] = {row["id"]: [] for row in rows}
        if rows:
            # One row is a lookup by key, see ``_read``.
            read = self._read if len(rows) > 1 else self.db.execute
            async with read(
                f"SELECT l.task_id, {_PULL_COLUMNS} FROM task_links l "
                "JOIN pull_requests p ON p.url = l.url "
                "WHERE l.role = ? AND l.task_id IN (SELECT value FROM json_each(?)) "
                "ORDER BY p.number, p.url",
                (CLOSES, json.dumps(list(of_task))),
            ) as cursor:
                async for row in cursor:
                    pull = dict(row)
                    of_task[pull.pop("task_id")].append(pull)
        for row in rows:
            row["pull_requests"] = of_task[row["id"]]
        return rows

    async def list_unread_pull_requests(self) -> list[str]:
        """The pull requests of open tasks that GitHub has never told the state of."""
        async with self._read(
            "SELECT p.url FROM pull_requests p WHERE p.seen_at IS NULL AND EXISTS "
            "(SELECT 1 FROM task_links l JOIN tasks t ON t.id = l.task_id "
            "WHERE l.url = p.url AND t.status != 'done') ORDER BY p.rowid",
        ) as cursor:
            return [row[0] async for row in cursor]

    async def list_stale_pull_requests(self, task_id: str, tried_before: str) -> list[str]:
        """The pull requests of a task that can have changed since the last
        attempt to read them, when that was before ``tried_before``. A merged
        one cannot change any more."""
        async with self.db.execute(
            "SELECT p.url FROM task_links l JOIN pull_requests p ON p.url = l.url "
            "WHERE l.task_id = ? AND p.state IS NOT 'merged' "
            "AND (p.tried_at IS NULL OR p.tried_at < ?) ORDER BY p.number",
            (task_id, tried_before),
        ) as cursor:
            return [row[0] async for row in cursor]

    async def store_pull_requests(self, pulls: dict[str, dict]) -> list[str]:
        """Store what :func:`~nerve.utils.github_pulls.read_pull_requests` found.

        An answer with an error keeps the last state. Returns the tasks that
        show a change.
        """
        now = datetime.now(timezone.utc).isoformat()
        tasks: dict[str, None] = {}
        async with self._atomic():
            for url, facts in pulls.items():
                async with self.db.execute(
                    "SELECT * FROM pull_requests WHERE url = ?", (url,),
                ) as cursor:
                    row = await cursor.fetchone()
                if row is None:
                    continue
                new = {**facts, "tried_at": now}
                if not facts["error"]:
                    new["seen_at"] = now
                await self.db.execute(
                    f"UPDATE pull_requests SET {', '.join(f'{name} = ?' for name in new)} "
                    "WHERE url = ?",
                    (*new.values(), url),
                )
                if "own" in new:
                    await self._give_roles(url)
                if any(row[name] != new[name] for name in _VISIBLE if name in new):
                    async with self.db.execute(
                        "SELECT task_id FROM task_links WHERE url = ?", (url,),
                    ) as cursor:
                        tasks.update({link[0]: None async for link in cursor})
        return list(tasks)

    async def list_chat_tasks(self, session_id: str) -> list[str]:
        """The open tasks that a chat was started for: by the approval of a
        plan, or by :func:`~nerve.session_origin.task_origin`."""
        async with self.db.execute(
            """SELECT id FROM tasks WHERE status != 'done' AND id IN (
                   SELECT task_id FROM plans WHERE impl_session_id = :session
                   UNION
                   SELECT CASE WHEN json_valid(origin_detail)
                       THEN json_extract(origin_detail, '$.task_id') END
                       FROM sessions WHERE id = :session AND trigger = 'chat'
               )""",
            {"session": session_id},
        ) as cursor:
            return [row[0] async for row in cursor]

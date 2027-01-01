"""Relations between tasks: sub-tasks (``tasks.parent_id``) and waits (``task_waits``).

A task waits for other tasks and for GitHub pull requests. A wait is over when
the task is done or the pull request is merged. The state of a pull request
comes from ``pull_requests``, as for the links (:mod:`nerve.db.task_links`).
"""

from __future__ import annotations

import json
from datetime import datetime, timezone

from nerve.db.task_statuses import TERMINAL_STATUS
from nerve.identity import UNATTRIBUTED, Attribution
from nerve.utils.github_pulls import PULL_URL, pull_name

MAX_TASK_WAITS = 20

# The name of a task that has no ID yet, in a dry run and its refusal.
NEW_TASK = "the new task"

# The chat shows it next to the time of the wakeup.
_WAKE_REASON = "A task waits for nothing any more"

_WAITS = (
    "SELECT w.*, b.title, b.status, p.repo, p.number, p.state, p.error FROM task_waits w "
    "LEFT JOIN tasks b ON b.id = w.on_task_id LEFT JOIN pull_requests p ON p.url = w.on_url"
)


class RelationRefused(ValueError):
    """A parent or a wait that a task cannot have. The message says why."""


class _DryRun(Exception):
    """Rolls a dry run back."""


def _shown(wait: dict) -> dict:
    """A row of ``_WAITS`` as an entry of ``waits_for``."""
    if wait["on_task_id"]:
        return {"task_id": wait["on_task_id"], "title": wait["title"]}
    return {"url": wait["on_url"], "repo": wait["repo"], "number": wait["number"],
            "state": wait["state"], "error": wait["error"]}


def wait_name(wait: dict) -> str:
    """The ID of the task or ``owner/repo#12``, for an entry of ``waits_for``.
    Never a title: that of a pull request is text of other people."""
    return wait["task_id"] if "task_id" in wait else f"{wait['repo']}#{wait['number']}"


def _key(target: str) -> str:
    """The ID of a task or the URL of a pull request, which has no case, as a key."""
    return target.lower() if PULL_URL.fullmatch(target) else target


def _wanted_waits(raw: str | list[str]) -> tuple[list[str], list[str] | None]:
    """What ``waits_for`` adds and removes. ``None``: it is the full list, and
    each wait that is not in it goes.

    A list is always full. A text with commas is full, or has ``+x`` and ``-x``.
    """
    entries = raw.split(",") if isinstance(raw, str) else raw
    entries = [entry.strip() for entry in entries if entry.strip()]
    if isinstance(raw, list) or not entries or entries[0][0] not in "+-":
        return entries, None
    signed: dict[str, list[str]] = {"+": [], "-": []}
    for entry in entries:
        if entry[0] not in signed:
            raise RelationRefused(
                f"waits_for takes '+x' and '-x', or only IDs and URLs, got {entry!r}."
            )
        signed[entry[0]].append(entry[1:].strip())
    return signed["+"], signed["-"]


class TaskRelationStore:
    """Mixin providing the sub-tasks and the waits of tasks."""

    async def set_task_relations(
        self, task_id: str, *, parent: str | None = None, waits_for: str | list[str] | None = None,
        session_id: str = "", attribution: Attribution = UNATTRIBUTED, dry_run: bool = False,
    ) -> dict | None:
        """Change the parent and the waits of a task, both or nothing.

        ``parent`` is the ID of a task, or ``""`` for no parent. ``waits_for``
        has IDs of tasks and URLs of pull requests: see :func:`_wanted_waits`.
        ``None`` leaves each as it is. ``session_id`` is the chat that sets new
        waits. Raises :class:`RelationRefused`, and then nothing is written.
        All checks are in the transaction of the write, so two calls at the
        same time cannot make a cycle together. A ``dry_run`` does the same and
        writes nothing; with :data:`NEW_TASK` it is for a task that comes next.

        Returns ``None`` when nothing changed, or the ``added`` waits and
        ``old_parent``, the one that the task left.
        """
        try:
            async with self._atomic():
                # After the wait for the lock, so the times have the order of the writes.
                now = datetime.now(timezone.utc).isoformat()
                if task_id == NEW_TASK:
                    await self.db.execute(
                        "INSERT INTO tasks (id, file_path, title, created_at, updated_at) "
                        "VALUES (?, '', '', ?, ?)", (task_id, now, now),
                    )
                task = await self._task_state(task_id)
                if task is None:
                    return None
                # Removes first: one call can turn a wait into a parent, or back.
                added, removed = [], False
                if waits_for is not None:
                    added, removed = await self._remove_waits(task_id, waits_for)
                moved = parent is not None and (parent.strip() or None) != task["parent_id"]
                if moved:
                    await self._set_parent(task_id, parent.strip() or None)
                for target in added:
                    await self._add_wait(task_id, target, now, session_id, attribution)
                if dry_run:
                    raise _DryRun
                if not (added or removed or moved):
                    return None
                await self.db.execute(
                    "UPDATE tasks SET updated_at = ?, revision = revision + 1 WHERE id = ?",
                    (now, task_id),
                )
                return {"added": added, "old_parent": task["parent_id"] if moved else None}
        except _DryRun:
            return None

    async def _task_state(self, task_id: str) -> dict | None:
        async with self.db.execute(
            "SELECT status, parent_id FROM tasks WHERE id = ?", (task_id,),
        ) as cursor:
            row = await cursor.fetchone()
        return dict(row) if row else None

    async def _set_parent(self, task_id: str, parent: str | None) -> None:
        """Caller must hold ``_atomic()``, as for the methods below."""
        if parent is not None:
            if parent == task_id:
                raise RelationRefused("A task cannot be its own sub-task.")
            row = await self._task_state(parent)
            if row is None:
                raise RelationRefused(f"Task not found: {parent}")
            if row["status"] == TERMINAL_STATUS:
                raise RelationRefused(f"{parent} is done, so it gets no new sub-task.")
            if row["parent_id"]:
                raise RelationRefused(
                    f"{parent} is a sub-task of {row['parent_id']}, and a sub-task has no sub-tasks."
                )
            async with self.db.execute(
                "SELECT 1 FROM tasks WHERE parent_id = ? LIMIT 1", (task_id,),
            ) as cursor:
                if await cursor.fetchone():
                    raise RelationRefused(
                        f"{task_id} has sub-tasks, so it cannot be a sub-task itself."
                    )
            await self._refuse_cycle(task_id, parent)
        await self.db.execute("UPDATE tasks SET parent_id = ? WHERE id = ?", (parent, task_id))

    async def _remove_waits(
        self, task_id: str, waits_for: str | list[str],
    ) -> tuple[list[str], bool]:
        """Remove the waits that ``waits_for`` drops. Returns the ones to add,
        and whether one was removed."""
        add, remove = _wanted_waits(waits_for)
        async with self.db.execute(
            "SELECT id, coalesce(on_task_id, lower(on_url)) FROM task_waits "
            "WHERE task_id = ? AND over_at IS NULL", (task_id,),
        ) as cursor:
            waits = {key: wait_id async for wait_id, key in cursor}
        wanted = {_key(target): target for target in add}
        gone = waits.keys() - wanted.keys() if remove is None else waits.keys() & map(_key, remove)
        for key in gone:
            await self.db.execute("DELETE FROM task_waits WHERE id = ?", (waits.pop(key),))
        new = [target for key, target in wanted.items() if key not in waits]
        if new and len(waits) + len(new) > MAX_TASK_WAITS:
            raise RelationRefused(f"A task can wait for at most {MAX_TASK_WAITS} things.")
        return new, bool(gone)

    async def _add_wait(
        self, task_id: str, target: str, now: str, session_id: str, attribution: Attribution,
    ) -> None:
        nothing = "so there is nothing to wait for."
        on_url = target if PULL_URL.fullmatch(target) else None
        if target == task_id:
            raise RelationRefused("A task cannot wait for itself.")
        if on_url:
            if await self._add_pull_request(on_url) == "merged":
                raise RelationRefused(f"{pull_name(on_url)} is merged, {nothing}")
        elif "://" in target:
            raise RelationRefused(
                "waits_for takes the ID of a task, or "
                f"https://github.com/<owner>/<repo>/pull/<number>, got {target!r}."
            )
        else:
            row = await self._task_state(target)
            if row is None:
                raise RelationRefused(f"Task not found: {target}")
            if row["status"] == TERMINAL_STATUS:
                raise RelationRefused(f"{target} is done, {nothing}")
            await self._refuse_cycle(target, task_id)
        await self.db.execute(
            "INSERT INTO task_waits (task_id, on_task_id, on_url, session_id, created_at, "
            "actor_id, caused_by_actor_id) "
            "VALUES (?, ?, ?, (SELECT id FROM sessions WHERE id = ?), ?, ?, ?)",
            (task_id, None if on_url else target, on_url, session_id, now,
             attribution.actor_id, attribution.caused_by_actor_id),
        )

    async def _refuse_cycle(self, first: str, last: str) -> None:
        """Refuse when ``first`` waits for ``last``, through any number of tasks.

        A task also waits for its sub-tasks: it ends after them. What is done
        now counts too, because somebody can reopen it.
        """
        before: dict[str, str] = {first: ""}
        level = [first]
        while level:
            tasks = json.dumps(level)
            async with self.db.execute(
                "SELECT task_id, on_task_id FROM task_waits WHERE over_at IS NULL "
                "AND on_task_id IS NOT NULL AND task_id IN (SELECT value FROM json_each(?)) "
                "UNION ALL SELECT parent_id, id FROM tasks "
                "WHERE parent_id IN (SELECT value FROM json_each(?))", (tasks, tasks),
            ) as cursor:
                steps = [(start, end) async for start, end in cursor if end not in before]
            before.update((end, start) for start, end in steps)
            if last in before:
                break
            level = [end for _, end in steps]
        else:
            return
        between, task = [], before[last]
        while task != first:
            between.insert(0, task)
            task = before[task]
        if not between and (await self._task_state(last))["parent_id"] == first:
            raise RelationRefused(f"{last} is a sub-task of {first}, which ends after it.")
        through = f" (through {', '.join(between)})" if between else ""
        raise RelationRefused(f"{first} already waits for {last}{through}.")

    # ── Reading ──────────────────────────────────────────────────────────

    async def _with_relations(self, rows: list[dict]) -> list[dict]:
        """Add ``subtasks_done``, ``subtasks_total`` and ``waits_for`` to task rows.

        Two queries for all rows. What is done or merged is not in
        ``waits_for``, also before :meth:`end_waits`. A task that is done waits
        for nothing.
        """
        of_task = {row["id"]: row for row in rows}
        for row in rows:
            row.update(subtasks_done=0, subtasks_total=0, waits_for=[])
        if not rows:
            return rows
        ids = json.dumps(list(of_task))
        # One row is a lookup by key, see ``_read``.
        read = self._read if len(rows) > 1 else self.db.execute
        async with read(
            "SELECT parent_id, COUNT(*), SUM(status = 'done') FROM tasks "
            "WHERE parent_id IN (SELECT value FROM json_each(?)) GROUP BY parent_id", (ids,),
        ) as cursor:
            async for parent, total, done in cursor:
                of_task[parent].update(subtasks_total=total, subtasks_done=done)
        async with read(
            f"{_WAITS} WHERE w.over_at IS NULL "
            "AND b.status IS NOT 'done' AND p.state IS NOT 'merged' "
            "AND w.task_id IN (SELECT value FROM json_each(?)) ORDER BY w.id", (ids,),
        ) as cursor:
            async for wait in cursor:
                row = of_task[wait["task_id"]]
                if row["status"] != TERMINAL_STATUS:
                    row["waits_for"].append(_shown(wait))
        return rows

    async def get_committed_task(self, task_id: str) -> dict | None:
        """The row of a task, without what a transaction that still runs has
        written. A dry run takes that back."""
        async with self._read_snapshot():
            return await self.get_task(task_id)

    async def get_task_family(self, task_id: str) -> dict:
        """``parent`` of a task, or ``None``, and its ``subtasks``, the oldest
        first. Each with ``id``, ``title`` and ``status``."""
        async with self.db.execute(
            "SELECT id, title, status, parent_id IS ? AS below FROM tasks "
            "WHERE parent_id = ? OR id = (SELECT parent_id FROM tasks WHERE id = ?) "
            "ORDER BY created_at, id", (task_id, task_id, task_id),
        ) as cursor:
            rows = [dict(row) async for row in cursor]
        below = [row for row in rows if row.pop("below")]
        return {"parent": next((row for row in rows if row not in below), None), "subtasks": below}

    # ── The end of a wait ────────────────────────────────────────────────

    async def list_ended_waits(self) -> list[str]:
        """The tasks with a wait whose task is done or whose pull request is merged."""
        async with self._read(
            f"SELECT DISTINCT task_id FROM ({_WAITS} WHERE w.over_at IS NULL) "
            "WHERE status = ? OR state = 'merged'", (TERMINAL_STATUS,),
        ) as cursor:
            return [row[0] async for row in cursor]

    async def end_waits(self, task_id: str) -> tuple[str, str] | None:
        """End the waits of a task that are over. When it then waits for nothing
        more, wake the newest chat that set one of them and that can be woken.

        ``over_at`` and the wakeup are one transaction, so a wait never wakes a
        chat two times, also after a restart. When no chat can be woken, returns
        the title of the task and a text for a person, else ``None``. A task
        that is done itself wakes nobody.
        """
        async with self._atomic():
            async with self.db.execute(
                "SELECT title, status FROM tasks WHERE id = ?", (task_id,),
            ) as cursor:
                title, status = await cursor.fetchone()
            async with self.db.execute(
                f"{_WAITS} WHERE w.task_id = ? ORDER BY w.id DESC", (task_id,),
            ) as cursor:
                waits = [dict(row) async for row in cursor]
            still_open = [wait for wait in waits if wait["over_at"] is None]
            over = [
                wait for wait in still_open
                if wait["status"] == TERMINAL_STATUS or wait["state"] == "merged"
            ]
            await self.db.execute(
                "UPDATE task_waits SET over_at = ? WHERE id IN (SELECT value FROM json_each(?))",
                (datetime.now(timezone.utc).isoformat(), json.dumps([wait["id"] for wait in over])),
            )
            if not over or len(over) < len(still_open) or status == TERMINAL_STATUS:
                return None
            # With the waits that were open at the same time and ended before.
            since = min(wait["created_at"] for wait in over)
            waits = [w for w in waits if w["over_at"] is None or w["over_at"] > since]
            text = f"Task {task_id} waits for nothing any more: " + ", ".join(
                f"{wait_name(_shown(w))} is {'done' if w['on_task_id'] else 'merged'}"
                for w in reversed(waits)
            ) + "."
            for wait in waits:
                if wait["session_id"] and await self._wake_now(
                    wait["session_id"], f"{text} Read the task and go on with it.", _WAKE_REASON,
                    Attribution(self.system_actor_id, wait["caused_by_actor_id"]),
                ):
                    return None
        return title, text

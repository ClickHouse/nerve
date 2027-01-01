"""Task status definition data access.

This manages the *configurable set* of statuses a task may hold — the
rows of the ``task_statuses`` table — which is distinct from a task's
*current* status value (stored on ``tasks.status`` and managed by
:class:`nerve.db.tasks.TaskStore`).
"""

from __future__ import annotations

import json
import random
import re
from datetime import datetime, timezone

from nerve.identity import UNATTRIBUTED, Attribution

# Status names are slug-like so they're safe to store on tasks.status and
# render without escaping: lowercase alphanumerics + underscores, starting
# with an alphanumeric.
STATUS_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9_]*$")

# Statuses with special semantics — protected from deletion (see migration
# v030 for the rationale). Kept here so handlers/routes share one source.
DEFAULT_STATUS = "pending"   # initial status assigned to new tasks
TERMINAL_STATUS = "done"     # task_done moves file to done/, hidden by default
# A plan for the task waits for a human decision (migration v059). The plan
# tools move a task to it only from these statuses, never from a custom one.
PLAN_REVIEW_STATUS = "plan_review"
PLAN_REVIEW_FROM = ("pending", "backlog", "in_progress")
# Only the merge of its pull requests is left for a task in this status.
PR_OPEN_STATUS = "pr_open"

# Curated palette for "random by default" colors — pleasant, distinct hues
# that read well on both light and dark themes.
_COLOR_PALETTE = [
    "#ef4444", "#f97316", "#f59e0b", "#eab308", "#84cc16", "#22c55e",
    "#10b981", "#14b8a6", "#06b6d4", "#3b82f6", "#6366f1", "#8b5cf6",
    "#a855f7", "#d946ef", "#ec4899", "#f43f5e",
]

_HEX_RE = re.compile(r"^#[0-9a-fA-F]{6}$")


def random_status_color() -> str:
    """Return a random color from the curated palette."""
    return random.choice(_COLOR_PALETTE)


def normalize_color(color: str | None) -> str:
    """Normalize a color to ``#rrggbb`` form, or pick a random one.

    Accepts ``#rgb``/``#rrggbb`` (with or without leading ``#``). Falls
    back to a random palette color when the input is empty or invalid so
    the UI always has a renderable hex value.
    """
    if not color:
        return random_status_color()
    c = color.strip()
    if not c.startswith("#"):
        c = "#" + c
    # Expand shorthand #rgb -> #rrggbb
    if re.fullmatch(r"#[0-9a-fA-F]{3}", c):
        c = "#" + "".join(ch * 2 for ch in c[1:])
    if not _HEX_RE.match(c):
        return random_status_color()
    return c.lower()


class TaskStatusStore:
    """Mixin providing CRUD for the configurable ``task_statuses`` table.

    Every change also appends a row to ``task_status_events`` in the same
    transaction, with the ``attribution`` that the caller passes.
    """

    async def _record_status_def_event(
        self,
        change: str,
        status_name: str | None,
        detail: dict | None,
        attribution: Attribution,
    ) -> None:
        """Append a status definition change. Caller must hold ``_atomic()``."""
        await self.db.execute(
            """INSERT INTO task_status_events
                   (change, status_name, detail, actor_id, caused_by_actor_id, created_at)
               VALUES (?, ?, ?, ?, ?, ?)""",
            (
                change, status_name,
                json.dumps(detail, sort_keys=True) if detail else None,
                attribution.actor_id, attribution.caused_by_actor_id,
                datetime.now(timezone.utc).isoformat(),
            ),
        )

    async def list_task_status_events(self, limit: int = 200) -> list[dict]:
        """Status definition changes, oldest first."""
        async with self.db.execute(
            "SELECT * FROM task_status_events ORDER BY created_at ASC, id ASC LIMIT ?",
            (limit,),
        ) as cursor:
            return [dict(row) async for row in cursor]

    async def list_task_statuses(self) -> list[dict]:
        """Return all status definitions ordered by sort_order then name."""
        async with self.db.execute(
            "SELECT * FROM task_statuses ORDER BY sort_order ASC, name ASC"
        ) as cursor:
            return [dict(row) async for row in cursor]

    async def reorder_task_statuses(
        self, names: list[str], *, attribution: Attribution = UNATTRIBUTED,
    ) -> list[dict]:
        """Rewrite ``sort_order`` to match the given sequence of names.

        Takes the whole desired order rather than one status's new index:
        board columns are reordered by dragging, which shifts several
        statuses at once, and sending the full sequence makes the write
        idempotent and free of the intermediate states a per-row PATCH
        storm would leave behind if one of them failed.

        Names not present in the list keep their relative order after the
        ones that are, so an unknown or omitted status can't be silently
        dropped from the board.
        """
        async with self._atomic():
            async with self.db.execute(
                "SELECT name FROM task_statuses ORDER BY sort_order ASC, name ASC"
            ) as cursor:
                existing = [row[0] async for row in cursor]

            wanted = [n for n in names if n in existing]
            ordered = wanted + [n for n in existing if n not in wanted]
            await self.db.executemany(
                "UPDATE task_statuses SET sort_order = ? WHERE name = ?",
                [(i, name) for i, name in enumerate(ordered)],
            )
            await self._record_status_def_event(
                "reordered", None, {"order": ordered}, attribution,
            )

        return await self.list_task_statuses()

    async def get_task_status_def(self, name: str) -> dict | None:
        async with self.db.execute(
            "SELECT * FROM task_statuses WHERE name = ?", (name,)
        ) as cursor:
            row = await cursor.fetchone()
            return dict(row) if row else None

    async def task_status_names(self) -> list[str]:
        """Return the set of valid status names (ordered)."""
        async with self.db.execute(
            "SELECT name FROM task_statuses ORDER BY sort_order ASC, name ASC"
        ) as cursor:
            return [row[0] async for row in cursor]

    async def create_task_status(
        self,
        name: str,
        label: str,
        color: str | None = None,
        description: str = "",
        is_system: int = 0,
        *,
        attribution: Attribution = UNATTRIBUTED,
    ) -> dict:
        """Insert a new status definition. Caller validates name uniqueness."""
        now = datetime.now(timezone.utc).isoformat()
        async with self.db.execute(
            "SELECT COALESCE(MAX(sort_order), -1) FROM task_statuses"
        ) as cur:
            next_order = (await cur.fetchone())[0] + 1
        color = normalize_color(color)
        async with self._atomic():
            await self.db.execute(
                """INSERT INTO task_statuses
                       (name, label, color, description, is_system, sort_order, created_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?)""",
                (name, label, color, description,
                 1 if is_system else 0, next_order, now),
            )
            await self._record_status_def_event(
                "created", name,
                {"label": label, "color": color, "description": description},
                attribution,
            )
        return await self.get_task_status_def(name)  # type: ignore[return-value]

    async def update_task_status_def(
        self,
        name: str,
        *,
        label: str | None = None,
        color: str | None = None,
        description: str | None = None,
        sort_order: int | None = None,
        attribution: Attribution = UNATTRIBUTED,
    ) -> None:
        """Patch mutable fields of a status definition (never the name)."""
        changes: dict = {}
        if label is not None:
            changes["label"] = label
        if color is not None:
            changes["color"] = normalize_color(color)
        if description is not None:
            changes["description"] = description
        if sort_order is not None:
            changes["sort_order"] = sort_order
        if not changes:
            return
        async with self._atomic():
            cursor = await self.db.execute(
                f"UPDATE task_statuses SET {', '.join(f'{c} = ?' for c in changes)} "
                "WHERE name = ?",
                (*changes.values(), name),
            )
            updated = (cursor.rowcount or 0) == 1
            await cursor.close()
            if updated:
                await self._record_status_def_event("updated", name, changes, attribution)

    async def delete_task_status_def(
        self, name: str, *, attribution: Attribution = UNATTRIBUTED,
    ) -> None:
        """Delete a status definition. Caller enforces protection rules."""
        async with self._atomic():
            cursor = await self.db.execute(
                "DELETE FROM task_statuses WHERE name = ?", (name,),
            )
            deleted = (cursor.rowcount or 0) == 1
            await cursor.close()
            if deleted:
                await self._record_status_def_event("deleted", name, None, attribution)

    async def count_tasks_with_status(self, name: str) -> int:
        """Count tasks currently set to the given status."""
        async with self.db.execute(
            "SELECT COUNT(*) FROM tasks WHERE status = ?", (name,)
        ) as cursor:
            row = await cursor.fetchone()
            return row[0] if row else 0

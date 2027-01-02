"""V87: the built-in task status ``pr_open``.

Only the merge of the pull requests of the task is left. The rules of
``nerve/tasks/moves.py`` move a task to it and out of it. It is an ordinary
status: it can be deleted, and then these rules move nothing.

It goes immediately after ``in_progress``. The other statuses keep their
relative order, and ``sort_order`` is written again from 0. An install that
has a status with this name keeps it as it is, as in v059.
"""

from __future__ import annotations

import logging

import aiosqlite

logger = logging.getLogger(__name__)


async def up(db: aiosqlite.Connection) -> None:
    async with db.execute(
        "SELECT name FROM task_statuses ORDER BY sort_order ASC, name ASC"
    ) as cursor:
        order = [row[0] async for row in cursor]
    if "pr_open" in order:
        logger.info("v087: task status pr_open already present")
        return
    await db.execute(
        """INSERT INTO task_statuses
               (name, label, color, description, is_system, sort_order)
           VALUES ('pr_open', 'PR open', '#14b8a6', ?, 0, 0)""",
        ("Only the merge of the pull requests is left. If work is left after it, "
         "use another status.",),
    )
    anchor = order.index("in_progress") + 1 if "in_progress" in order else len(order)
    order.insert(anchor, "pr_open")
    await db.executemany(
        "UPDATE task_statuses SET sort_order = ? WHERE name = ?",
        [(i, name) for i, name in enumerate(order)],
    )
    logger.info("v087: task status pr_open added")

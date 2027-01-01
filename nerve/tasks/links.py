"""Finds the pull requests that a task is about, and reads their state.

The task tools and the turn loop only write a link and wake the reader, so no
tool call waits for GitHub. The reader also looks at all pull requests of open
tasks after each run of a GitHub source, and then the rules of
:mod:`nerve.tasks.moves` can move a task. Without a link there is no request,
no ``gh`` process and no timer.

What a change of one task means for others goes the same way: the row of its
parent, and the end of the waits for it (:mod:`nerve.db.task_relations`).
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Iterable
from datetime import datetime, timedelta, timezone
from itertools import batched
from typing import TYPE_CHECKING

from nerve.agent.streaming import emit_task_event
from nerve.db import Database
from nerve.db.task_statuses import TERMINAL_STATUS
from nerve.identity import Attribution
from nerve.tasks.locks import task_mutation
from nerve.tasks.moves import move_tasks
from nerve.utils.github_pulls import (
    GH_UNAVAILABLE,
    READ_BATCH,
    find_pull_urls,
    read_pull_requests,
)

if TYPE_CHECKING:
    from nerve.agent.engine import AgentEngine

logger = logging.getLogger(__name__)

# A pull request is read at most once in this time when somebody asks for it.
REFRESH_SECONDS = 10

# After a run of one of these sources, the reader looks at the pull requests of
# the open tasks. It reads the ones that it read last before this time, which
# is a little less than the 15 minutes between two runs, and at most so many.
GITHUB_SOURCES = frozenset({"github", "github_repos", "github_events"})
READ_AGAIN_MINUTES = 14
MAX_READ_AGAIN = 200


async def _emit_row(db: Database, task_id: str) -> None:
    """Send the row of a task whose links or relations changed. The lock keeps
    the order: without it, an old row could follow the one of a move, and the
    card would go back."""
    async with task_mutation(task_id):
        await emit_task_event(await db.get_task(task_id), "updated")


class PullRequestReader:
    """Reads the pull requests of tasks from GitHub, one batch at a time, ends
    the waits that are over, and applies the rules to what is stored."""

    def __init__(self) -> None:
        self._db: Database | None = None
        self._engine: AgentEngine | None = None
        self._wanted: dict[str, None] = {}
        self._changed: dict[str, None] = {}
        self._look = False
        self._run: asyncio.Task | None = None
        self._reading = asyncio.Lock()
        self._moving = asyncio.Lock()

    async def start(self, db: Database, engine: AgentEngine) -> None:
        """Take the database, and do what a stop left open: read what GitHub
        has not told yet, also the links of an update, and end the waits."""
        self._db, self._engine = db, engine
        self._reading, self._moving = asyncio.Lock(), asyncio.Lock()
        self.wake(await db.list_unread_pull_requests(), await db.list_ended_waits())

    async def stop(self) -> None:
        self._db = None
        self._wanted.clear()
        self._changed.clear()
        self._look = False
        if self._run is not None:
            async with self._moving:  # a move that has begun ends first
                self._run.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._run
            self._run = None

    def wake(self, urls: Iterable[str], changed: Iterable[str] = ()) -> None:
        """Read these pull requests soon, and send the rows of the tasks in
        ``changed``, whose sub-tasks or waits changed. Does nothing in a
        process without a started reader."""
        if self._db is None:
            return
        self._wanted.update(dict.fromkeys(urls))
        self._changed.update(dict.fromkeys(changed))
        if (self._wanted or self._look or self._changed) and (
            self._run is None or self._run.done()
        ):
            self._run = asyncio.create_task(self._work())

    async def task_changed(self, task: dict | None) -> None:
        """Do soon what the change of a task means for its parent and for the
        tasks that wait for it."""
        if self._db is None or task is None:
            return
        changed = [task["parent_id"]] if task["parent_id"] else []
        if task["status"] == TERMINAL_STATUS:
            changed += await self._db.list_ended_waits()
        self.wake((), changed)

    def source_ran(self, source: str) -> None:
        """Look at the pull requests of all open tasks soon, if ``source`` is a GitHub source."""
        if self._db is not None and source in GITHUB_SOURCES:
            self._look = True
            self.wake(())

    async def _work(self) -> None:
        while (self._wanted or self._look or self._changed) and (db := self._db) is not None:
            urls, self._wanted = self._wanted, {}
            look, self._look = self._look, False
            changed, self._changed = self._changed, {}
            try:
                if look:
                    urls |= dict.fromkeys(await self._due(db))
                for batch in batched(urls, READ_BATCH):
                    async with self._reading:
                        if not await self._read(db, batch):
                            break
            except Exception:
                logger.exception("Could not read %d pull requests", len(urls))
            try:
                await self._move(None if look or urls else changed, changed)
            except Exception:
                logger.exception("Could not apply the rules for pull requests")

    async def _due(self, db: Database) -> list[str]:
        """Store what the hosted GitHub source told, and list what to read from GitHub."""
        async with self._reading:
            await self._store(db, await db.list_pull_request_records())
        before = datetime.now(timezone.utc) - timedelta(minutes=READ_AGAIN_MINUTES)
        return await db.list_due_pull_requests(before.isoformat(), MAX_READ_AGAIN)

    async def _move(
        self, task_ids: Iterable[str] | None = None, changed: Iterable[str] = (),
    ) -> None:
        """Send the rows that changed, apply the rules to ``task_ids``, or to
        all tasks, and end the waits that are over. The end of a wait or of a
        sub-task can let its task move too."""
        # With the lock of the reads, no new state comes between the look of a
        # rule and its move, and an answer that is on its way counts first.
        async with self._reading, self._moving:
            if (db := self._db) is None:
                return
            for task_id in changed:
                await _emit_row(db, task_id)
            over = await db.list_ended_waits()
            for task_id in [None] if task_ids is None else dict.fromkeys([*task_ids, *over]):
                await move_tasks(db, self._engine, task_id)
            # After the rules: a task that they closed wakes nobody.
            for task_id in over:
                if untold := await db.end_waits(task_id):
                    await self._tell_person(task_id, *untold)

    async def _tell_person(self, task_id: str, title: str, text: str) -> None:
        """Send the one notification about waits that could not wake a chat."""
        service = self._engine.notification_service
        if service is None:
            logger.info("Nobody was told: %s", text)
            return
        try:
            await service.send_notification(
                session_id="system", title=f"Task can go on: {title}",
                body=f"{text} No chat goes on with it by itself.", metadata={"task_id": task_id},
            )
        except Exception:
            logger.exception("Could not send the notification about task %s", task_id)

    async def refresh(self, db: Database, task_id: str) -> None:
        """Read the pull requests of a task now, without the ones that are
        merged or that were read in the last :data:`REFRESH_SECONDS`, and
        apply the rules to the task."""
        async with self._reading:
            before = datetime.now(timezone.utc) - timedelta(seconds=REFRESH_SECONDS)
            urls = await db.list_stale_pull_requests(task_id, before.isoformat())
            for batch in batched(urls, READ_BATCH):
                if not await self._read(db, batch):
                    break
        await self._move([task_id])

    async def _read(self, db: Database, urls: Iterable[str]) -> bool:
        """Read and store one batch. ``False`` when GitHub did not answer at all."""
        asked_at = datetime.now(timezone.utc).isoformat()
        pulls = await read_pull_requests(urls)
        await self._store(db, pulls, asked_at=asked_at)
        return any(pull["error"] != GH_UNAVAILABLE for pull in pulls.values())

    async def _store(
        self, db: Database, pulls: dict[str, dict], *, asked_at: str | None = None,
    ) -> None:
        for task_id in await db.store_pull_requests(pulls, asked_at=asked_at):
            await _emit_row(db, task_id)


# The reader of this process. The gateway starts it.
pull_requests = PullRequestReader()


async def link_created_pull_request(
    db: Database, session_id: str, output: str, attribution: Attribution,
) -> None:
    """Link the pull request in the ``output`` of ``gh pr create`` to the task of the chat.

    Only when the output names exactly one pull request, and the chat works on
    exactly one open task. The first read gives the role, as for a note.
    """
    urls = find_pull_urls(output)
    tasks = await db.list_chat_tasks(session_id) if len(urls) == 1 else []
    if len(tasks) != 1:
        return
    async with task_mutation(tasks[0]):
        linked = await db.add_task_links(
            tasks[0], urls, found_by="chat", attribution=attribution,
        )
        if linked:
            await _emit_row(db, tasks[0])
            pull_requests.wake(linked)

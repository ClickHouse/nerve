"""Finds the pull requests that a task is about, and reads their state.

The task tools and the turn loop only write a link and wake the reader, so no
tool call waits for GitHub. The reader runs while there is something to read:
without a link there is no request, no ``gh`` process and no timer.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Iterable
from datetime import datetime, timedelta, timezone
from itertools import batched

from nerve.agent.streaming import emit_task_event
from nerve.db import Database
from nerve.identity import Attribution
from nerve.tasks.locks import task_mutation
from nerve.utils.github_pulls import (
    GH_UNAVAILABLE,
    READ_BATCH,
    find_pull_urls,
    read_pull_requests,
)

logger = logging.getLogger(__name__)

# In this status only the merge of the pull requests is left, so a task that
# is created in it names them in its text.
PR_OPEN_STATUS = "pr_open"

# A pull request is read at most once in this time when somebody asks for it.
REFRESH_SECONDS = 10


async def _emit_links(db: Database, task_id: str) -> None:
    """Send the row of a task whose links changed. The lock keeps the order:
    without it, an old row could follow the one of a move, and the card would
    go back."""
    async with task_mutation(task_id):
        await emit_task_event(await db.get_task(task_id), "updated")


class PullRequestReader:
    """Reads the pull requests of tasks from GitHub, one batch at a time."""

    def __init__(self) -> None:
        self._db: Database | None = None
        self._wanted: dict[str, None] = {}
        self._run: asyncio.Task | None = None
        self._reading = asyncio.Lock()

    async def start(self, db: Database) -> None:
        """Take the database, and read what GitHub has not told yet: the links
        of an update, and those from before a stop."""
        self._db = db
        self._reading = asyncio.Lock()
        self.wake(await db.list_unread_pull_requests())

    async def stop(self) -> None:
        self._db = None
        self._wanted.clear()
        if self._run is not None:
            self._run.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._run
            self._run = None

    def wake(self, urls: Iterable[str]) -> None:
        """Read these pull requests soon. Does nothing in a process without a started reader."""
        if self._db is None:
            return
        self._wanted.update(dict.fromkeys(urls))
        if self._wanted and (self._run is None or self._run.done()):
            self._run = asyncio.create_task(self._read_wanted())

    async def _read_wanted(self) -> None:
        while self._wanted and self._db is not None:
            urls = list(self._wanted)
            self._wanted.clear()
            try:
                for batch in batched(urls, READ_BATCH):
                    async with self._reading:
                        if not await self._read(self._db, batch):
                            break
            except Exception:
                logger.exception("Could not read %d pull requests", len(urls))

    async def refresh(self, db: Database, task_id: str) -> None:
        """Read the pull requests of a task now, without the ones that are
        merged or that were read in the last :data:`REFRESH_SECONDS`."""
        async with self._reading:
            before = datetime.now(timezone.utc) - timedelta(seconds=REFRESH_SECONDS)
            urls = await db.list_stale_pull_requests(task_id, before.isoformat())
            for batch in batched(urls, READ_BATCH):
                if not await self._read(db, batch):
                    break

    async def _read(self, db: Database, urls: Iterable[str]) -> bool:
        """Read and store one batch. ``False`` when GitHub did not answer at all."""
        pulls = await read_pull_requests(urls)
        for task_id in await db.store_pull_requests(pulls):
            await _emit_links(db, task_id)
        return any(pull["error"] != GH_UNAVAILABLE for pull in pulls.values())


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
            await _emit_links(db, tasks[0])
            pull_requests.wake(linked)

"""Tells the platform what waits for a person on this agent.

A platform that parks idle machines cannot ask a parked one. So Nerve sends
the complete list of the chats that wait, from the rows that the session list
counts, with the ``platform_attention`` operation of a hosted channel
connection that advertises it:

* when the list changes. An event asks for a comparison, and one runs each
  minute as well, because not every change has an event;
* each ten minutes without a change, so that a list that is still true does
  not look like a report that broke;
* at the start.

A change holds the keep-awake lease :data:`LEASE_ATTENTION` until the platform
has answered the newest list, for a minute at most, so that the machine is not
parked with an older list on the platform. A comparison and a report without a
change hold none: the machine can be parked between them.

An item names the chat, its title, the kind, how many wait, and since when and
until when. It has no text of a question, a plan or a notification. A title is
private text, so no log line has one, nor the text of an error that can quote it.
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import logging
import math
import time
import unicodedata
import uuid
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

from nerve.agent.interactive import get_pending
from nerve.agent.streaming import broadcaster
from nerve.channels.hosted.contract import (
    PLATFORM_ATTENTION,
    PlatformAttentionItem,
    PlatformAttentionOperation,
    Rejected,
)
from nerve.channels.hosted.contract.model import (
    MAX_ATTENTION_BYTES,
    MAX_ATTENTION_CHAT_ID_BYTES,
    MAX_ATTENTION_COUNT,
    MAX_ATTENTION_ITEMS,
    MAX_ATTENTION_TITLE_BYTES,
    MIN_ATTENTION_YEAR,
    valid_identifier,
)
from nerve.channels.hosted.contract.wire import dumps
from nerve.channels.hosted.operations import OperationFailed
from nerve.config import get_config
from nerve.notifications.platform_push import cut_bytes
from nerve.platform.activity import LEASE_ATTENTION, _FailureLog, keep_awake
from nerve.utils.aio import stop_background_task

if TYPE_CHECKING:
    from nerve.channels.hosted.operations import OperationRunner
    from nerve.db import Database

logger = logging.getLogger(__name__)

#: How long a change waits for others that come with it.
COLLECT_SECONDS = 2.0
#: How often the list is compared without an event.
COMPARE_SECONDS = 60.0
#: How old the last report gets before the same list is sent again.
REPORT_SECONDS = 600.0
#: How long a change can hold the machine awake.
HOLD_SECONDS = 60.0
#: The first delay after a list that the platform did not take. Each next one
#: is twice as long, up to REPORT_SECONDS.
RETRY_SECONDS = 2.0

#: The global events, besides those of notifications, after which the list can differ.
_EVENTS = frozenset({"session_awaiting_input", "review_loop_update", "task_updated", "session_updated"})
#: The ``title_source`` of a title that a person wrote or that a model made as
#: a title. Any other title can hold words of a message: the one of a new chat
#: does, and a fork and a workflow step copy the one of their parent.
_SAFE_TITLES = ("manual", "generated", "outcome")
#: The ``since`` of an item whose time cannot be read, until a report gives it one.
_UNKNOWN = datetime.max.replace(tzinfo=UTC)


async def waiting_items(db: Database, reviews: bool = True) -> tuple[tuple[PlatformAttentionItem, ...], bool]:
    """The first items of the list, and whether more wait than they name.

    Items that block the agent come before plans, then the oldest first. What
    has expired is not in it. *reviews* says whether review loops are on. A
    read that fails raises: an empty list says that nothing waits.
    """
    rows = [(chat, kind, _time(at), _time(ends)) for chat, kind, at, ends in await db.list_pending_asks()]
    # A plan waits for as many days as it holds its chat in "Needs you".
    days = get_config().sessions.plan_attention_days
    rows += [
        (chat, "plan", _time(at), _time(at, days) if days else None) for chat, at in await db.list_pending_plan_times()
    ]
    # From the database, because after a failed start there is no service to ask.
    if reviews:
        rows += [(chat, "review", _time(at), None) for chat, at in await db.list_waiting_review_loops()]
    rows += [(chat, "input", ask.asked_at, ask.expires_at) for chat, asks in get_pending().items() for ask in asks]

    waiting: dict[str, dict[str, list[tuple[datetime, datetime | None]]]] = {}
    now = datetime.now(UTC)
    for chat, kind, since, ends in rows:
        if ends is None or ends > now:
            waiting.setdefault(chat, {}).setdefault(kind, []).append((since or _UNKNOWN, ends))
    # The session list shows no archived session as waiting either.
    chats = await db.list_unarchived_sessions(list(waiting))
    found = [
        PlatformAttentionItem(
            chat_id=chat["id"], title=_title(chat), kind=kind, count=min(len(times), MAX_ATTENTION_COUNT),
            since=min(since for since, _ in times),
            expires_at=None if any(ends is None for _, ends in times) else max(ends for _, ends in times),
        )
        for chat in chats for kind, times in waiting[chat["id"]].items()
    ]
    named = [item for item in found if valid_identifier(item.chat_id, MAX_ATTENTION_CHAT_ID_BYTES)]
    named.sort(key=lambda item: (item.kind == "plan", item.since, item.chat_id, item.kind))
    return tuple(named[:MAX_ATTENTION_ITEMS]), len(found) > min(len(named), MAX_ATTENTION_ITEMS)


def _time(value: Any, days: int = 0) -> datetime | None:
    """A time of the database, which is UTC when it names no zone, and *days* later.

    ``None`` when it is no time that a report can have: the agent can write
    the expiry of an approval as any text.
    """
    try:
        time = datetime.fromisoformat(value)
        time = (time if time.tzinfo else time.replace(tzinfo=UTC)).astimezone(UTC) + timedelta(days=days)
    except (TypeError, ValueError, OverflowError):
        return None
    return time if time.year >= MIN_ATTENTION_YEAR else None


def _title(chat: dict[str, Any]) -> str | None:
    """The title of *chat* on one line, or ``None`` when it has none that may be sent."""
    if chat["title_source"] not in _SAFE_TITLES:
        return None
    line = "".join(" " if unicodedata.category(character) == "Cc" else character for character in chat["title"] or "")
    return cut_bytes(line.strip(), MAX_ATTENTION_TITLE_BYTES).strip() or None


def _fitted(operation: PlatformAttentionOperation) -> PlatformAttentionOperation:
    """*operation* without the titles, from the last one, that do not fit its size."""
    items = list(operation.items)
    for index in reversed(range(len(items))):
        if len(dumps(operation).encode()) <= MAX_ATTENTION_BYTES:
            break
        items[index] = dataclasses.replace(items[index], title=None)
        operation = dataclasses.replace(operation, items=tuple(items))
    return operation


class AttentionReporter:
    """Keeps the list of the platform current while the platform offers to take it.

    *operations* is the operation runner of the hosted channel runtime. One
    task compares and sends, so there is one operation at a time.
    """

    def __init__(self, operations: OperationRunner, db: Database) -> None:
        self._operations = operations
        self._db = db
        self._task: asyncio.Task | None = None
        # Review loops are on or off until a restart, as their service.
        workflows = get_config().workflows
        self._reviews = workflows.enabled and workflows.review_loop.enabled
        # An event says that the list can differ.
        self._event = asyncio.Event()
        # The connection that offers the operation, or did and can come back (see _offer).
        self._offered: uuid.UUID | None = None
        # The newest list, when it was read first, and its generation.
        self._list: tuple[tuple[PlatformAttentionItem, ...], bool] | None = None
        self._read_at = datetime.now(UTC)
        self._generation = 0
        # The loop time of the next try of a list that has no answer, else
        # inf, and the delay after that try.
        self._retry_at = math.inf
        self._delay = RETRY_SECONDS
        # The wall time of the last report: the loop clock stands still while
        # the machine is parked. None while the same list is not sent again.
        self._reported_at: float | None = None
        self._step_failures = _FailureLog("list of what waits for a person", "Attention reporter")
        self._report_failures = _FailureLog("report", "Attention reporter")

    async def start(self) -> None:
        await broadcaster.register("__global__", "platform-attention", self._on_event)
        self._task = asyncio.create_task(self._run(), name="platform-attention-reporter")

    async def stop(self) -> None:
        await broadcaster.unregister("__global__", "platform-attention")
        task, self._task = self._task, None
        if task is not None:
            await stop_background_task(task, None, "Attention reporter", timeout=1.0)

    async def _on_event(self, _channel: str, message: dict[str, Any]) -> None:
        kind = str(message.get("type"))
        if kind in _EVENTS or kind.startswith("notification"):
            self._event.set()

    # ------------------------------------------------------------------ #
    #  The loop                                                           #
    # ------------------------------------------------------------------ #

    async def _run(self) -> None:
        while True:
            try:
                await self._step()
                self._step_failures.succeeded()
            except Exception as error:  # noqa: BLE001 - the loop outlives any one step
                # Any other text can quote a title.
                self._step_failures.failed(str(error) if isinstance(error, Rejected) else type(error).__name__)
                await asyncio.sleep(COMPARE_SECONDS)

    async def _step(self) -> None:
        """One comparison, the report when one is due, and the wait for the next."""
        await self._offer()
        if await self._changed():
            self._delay = RETRY_SECONDS
            with keep_awake(LEASE_ATTENTION), contextlib.suppress(TimeoutError):
                async with asyncio.timeout(HOLD_SECONDS):
                    await self._deliver()
            self._offered = min(self._operations.streams.connections(PLATFORM_ATTENTION), default=None)
        elif self._due():
            await self._send()
        await self._pause()

    async def _offer(self) -> None:
        """Wait until a stream offers the operation. Until then no timer runs
        and nothing reads the database.

        While the streams of an earlier offer are away, as after a wake, an
        event ends the wait too: a change then holds the machine until a
        stream is back. A hold that ends without one ends this as well, and so
        does a stream on which the connection offers the operation no more.
        """
        streams = self._operations.streams
        while not (offered := streams.connections(PLATFORM_ATTENTION)):
            if self._offered is None or streams.capabilities_for(self._offered) is not None:
                self._offered = None
                await streams.wait_for_change(None)
                continue
            if self._event.is_set():
                return
            waits = [asyncio.ensure_future(wait) for wait in (self._event.wait(), streams.wait_for_change(None))]
            try:
                await asyncio.sleep(0)  # until both wait, so that no stream is missed
                if not streams.connections(PLATFORM_ATTENTION):
                    done, _ = await asyncio.wait(waits, return_when=asyncio.FIRST_COMPLETED)
                    for wait in done:
                        wait.result()  # a wait that failed ends the step
            finally:
                for wait in waits:
                    wait.cancel()
        self._offered = min(offered)

    async def _pause(self) -> None:
        """Wait for an event and what comes with it, for a try, or for the next comparison."""
        retry = self._retry_at - asyncio.get_running_loop().time()
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(self._event.wait(), min(COMPARE_SECONDS, max(retry, 0.0)))
            await asyncio.sleep(COLLECT_SECONDS)

    async def _changed(self) -> bool:
        """Read the list. True when it differs, and then it has a higher generation."""
        self._event.clear()
        newest = await waiting_items(self._db, self._reviews)
        if newest == self._list:
            return False
        self._list, self._read_at = newest, datetime.now(UTC)
        # The clock keeps the generation rising over a restart without a
        # stored one. The answer "stale" repairs a clock that was set back.
        self._generation = max(self._generation + 1, int(time.time() * 1000))
        self._retry_at = asyncio.get_running_loop().time()
        return True

    def _due(self) -> bool:
        """Whether to send the list again without a change."""
        if asyncio.get_running_loop().time() >= self._retry_at:
            return True
        return self._reported_at is not None and not 0 <= time.time() - self._reported_at < REPORT_SECONDS

    async def _deliver(self) -> None:
        """Send the list until the platform has answered the newest one."""
        while True:
            await self._operations.connections(PLATFORM_ATTENTION, stream_wait=HOLD_SECONDS)
            # What changed during a wait goes out, not the list from before it.
            await self._changed()
            await self._send()
            if self._retry_at < math.inf:
                await asyncio.sleep(self._retry_at - asyncio.get_running_loop().time())
                continue
            # An event since the list was read can name a newer one, also an
            # event during the comparison for the event before it.
            while self._event.is_set():
                await asyncio.sleep(COLLECT_SECONDS)
                if await self._changed():
                    break
            else:
                return

    async def _send(self) -> None:
        """Send the list once, and set when it goes out again."""
        loop = asyncio.get_running_loop()
        items, more = self._list
        self._retry_at, self._reported_at = math.inf, None
        operation = _fitted(PlatformAttentionOperation(
            generation=self._generation, reported_at=datetime.now(UTC), more=more,
            items=tuple(dataclasses.replace(item, since=min(item.since, self._read_at)) for item in items),
        ))
        # The gateway closes the stream, with every channel on it, on a value
        # that it refuses. Such a list is not sent, and the next one is tried.
        operation.validate()
        delay, self._delay = self._delay, min(2 * self._delay, REPORT_SECONDS)
        # Until an answer says otherwise, also when the hold ends first.
        self._retry_at, self._reported_at = loop.time() + delay, time.time()
        connections = self._operations.streams.connections(PLATFORM_ATTENTION)
        if not connections:
            return
        try:
            # One try: the next one has the newest list.
            result = await self._operations.perform(
                min(connections), PLATFORM_ATTENTION, operation, rate_limit_retries=0, stream_wait=0,
            )
        except OperationFailed as error:
            self._report_failures.failed(error.detailed)
            if error.reason_code == "internal_error":
                self._retry_at, self._reported_at = math.inf, None  # refused each time
            elif error.outcome == "unsupported":
                self._retry_at = math.inf
            else:
                self._retry_at = loop.time() + (error.retry_after or delay)
            return
        answer = result.attention
        if not answer.answers(operation.generation):
            self._report_failures.failed("the answer is not one to this list")
            return
        self._report_failures.succeeded()
        self._retry_at, self._delay = math.inf, RETRY_SECONDS
        if answer.outcome == "stale":
            # The platform has another list, as after a clock that was set
            # back. This one is newer: one process reports for the agent.
            self._generation = answer.generation + 1
            self._retry_at = loop.time() + RETRY_SECONDS


__all__ = ["AttentionReporter", "waiting_items"]

"""The report of the library skills to the MCP gateway, for external mode.

Nerve tells the gateway what it applied from the library document
(``nerve/skills/library.py``): ``POST <mcp_gateway_url>/library/applied``.
The organization's console shows it as reported by the agent.

- Nerve sends a report when the applied set changes (the items, their state,
  or whether Nerve accepted the last document), and every 15 minutes. A read
  or a write of the library and a person's on or off choice wake the check.
- At most one report in 10 seconds. After 429 or 503, Nerve sends again after
  ``Retry-After``. After 404 (the gateway offers no library), it sends no
  report until it reads a document with another revision, or until the
  gateway offers no library document and then offers one again. After
  another answer, or no answer, it sends again at the next change or after
  15 minutes.
- Each send includes the skill reads recorded during the current UTC day and
  the preceding six. The console replaces the previous counts, including on
  retry. The window is based on the time of the read, not report delivery.
- Only the gateway process reports. A one-shot command does not: its
  sessions are not the agent's sessions.

docs/config.md, "Skills from the MCP gateway", has the protocol.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import math
import time
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any

from nerve.skills.library import (
    DIGEST_RE,
    FETCH_TIMEOUT_SECONDS,
    MAX_ITEMS,
    SCHEMA_VERSION,
    SOURCE_LIBRARY,
    GatewayLibrary,
    is_library_item_id,
    parse_version,
)

if TYPE_CHECKING:
    from nerve.db import Database

logger = logging.getLogger(__name__)

# The report path after ``GatewayLibrary.library_url``.
REPORT_PATH_SUFFIX = "/applied"

STATUS_ACCEPTED = "accepted"
STATUS_REFUSED = "refused"
STATE_ON = "on"
STATE_OFF = "off"
# The content of the item is not in the cache.
STATE_FAILED = "failed"

# A report every 15 minutes, and at most one in 10 seconds.
REPORT_INTERVAL_SECONDS = 15 * 60.0
MIN_REPORT_INTERVAL_SECONDS = 10.0

# Bounds of one report.
MAX_REPORT_ITEMS = MAX_ITEMS
MAX_IN_USE = 400
MAX_USAGE_VERSIONS = 400
USAGE_DAYS = 7
MAX_REASON_BYTES = 512
MAX_NERVE_VERSION_BYTES = 64

# The answers after which Nerve sends again after Retry-After.
RETRY_STATUSES = frozenset({429, 503})
NOT_FOUND = 404


def reportable(item_id: str, digest: str, version: str | None) -> bool:
    """Whether the report can name this release. ``version`` is the text
    form of the version number, as a skill of a session and a recorded read
    hold it; the report sends the number."""
    if not isinstance(item_id, str) or not isinstance(digest, str):
        return False
    return (
        is_library_item_id(item_id)
        and DIGEST_RE.fullmatch(digest) is not None
        and parse_version(version) is not None
    )


def _utc_today() -> date:
    return datetime.now(timezone.utc).date()


def _cut(text: str, max_bytes: int) -> str:
    """``text`` cut to at most ``max_bytes`` bytes of UTF-8, at a character
    boundary."""
    return text.encode("utf-8")[:max_bytes].decode("utf-8", "ignore")


def retry_after(value: str | None) -> float:
    """The wait after a 429 or 503 answer, from the answer: ``Retry-After``
    in seconds, 0 to the report interval. A value that is missing or not a
    number of seconds gives the shortest report interval. The caller keeps
    the shortest report interval from the send too."""
    try:
        seconds = float(value) if value is not None else math.nan
    except ValueError:
        seconds = math.nan
    if not math.isfinite(seconds):
        return MIN_REPORT_INTERVAL_SECONDS
    return min(max(seconds, 0.0), REPORT_INTERVAL_SECONDS)


@dataclass(frozen=True)
class _Applied:
    """The report without the usage, and the part of it whose change sends
    a report at once."""

    report: dict[str, Any]
    applied_set: tuple
    read_revision: str


class LibraryReporter:
    """Send the report of the library skills to the MCP gateway.

    ``in_use`` gives the (id, digest, version text) of each release loaded by
    a live client at report time. :meth:`start` runs the reports in a task;
    :meth:`poke` wakes it after a change.
    """

    def __init__(
        self,
        library: GatewayLibrary,
        db: Database,
        *,
        in_use: Callable[[], Iterable[tuple[str, str, str]]],
        nerve_version: str,
        clock: Callable[[], float] = time.monotonic,
    ):
        self.library = library
        self.report_url = library.library_url + REPORT_PATH_SUFFIX
        self._db = db
        self._in_use = in_use
        self._nerve_version = _cut(nerve_version, MAX_NERVE_VERSION_BYTES)
        self._clock = clock
        self._wake = asyncio.Event()
        self._task: asyncio.Task | None = None
        # The applied set of the last report that Nerve does not send again:
        # it got an answer other than 429 or 503, or no answer. Another
        # applied set is a change.
        self._answered: tuple | None = None
        # The monotonic times of the next periodic report, and of the
        # earliest next report.
        self._periodic_at = 0.0
        self._not_before = 0.0
        self._problem: str | None = None
        # After a 404 answer: the revision of the last document then. No
        # report goes while it is the revision of the last document read.
        self._halted: str | None = None

    def poke(self) -> None:
        """Check for a change of the applied set now."""
        self._wake.set()

    def start(self) -> None:
        if self._task is None:
            self._task = asyncio.create_task(self._run(), name="library-report")

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None

    async def _run(self) -> None:
        while True:
            self._wake.clear()
            try:
                delay = await self.report_if_due()
            except Exception:  # noqa: BLE001 - the next check tries again
                logger.exception("Library report failed")
                self._not_before = self._clock() + REPORT_INTERVAL_SECONDS
                delay = REPORT_INTERVAL_SECONDS
            with contextlib.suppress(TimeoutError):
                async with asyncio.timeout(delay):
                    await self._wake.wait()

    async def report_if_due(self) -> float:
        """Send a report when one is due and the rate limit permits it.
        Return the seconds until the next check."""
        now = self._clock()
        applied = await self._applied()
        if applied is None:
            # No library: a read that finds one wakes the check, and the
            # first report then goes at once.
            self._halted = None
            self._answered = None
            return REPORT_INTERVAL_SECONDS
        if self._halted is not None:
            if self._halted == applied.read_revision:
                return REPORT_INTERVAL_SECONDS
            self._halted = None
            self._answered = None
        if applied.applied_set == self._answered and now < self._periodic_at:
            return self._periodic_at - now
        if now < self._not_before:
            return self._not_before - now
        if await self._send(applied, now):
            # Retry at the deadline even if the next periodic report is later.
            return max(0.0, self._not_before - self._clock())
        return max(0.0, max(self._not_before, self._periodic_at) - self._clock())

    async def _applied(self) -> _Applied | None:
        """What Nerve applies now. ``None`` when it read no library."""
        library = self.library
        # A refresh can finish during cache or preference I/O. Attribute this
        # report to the catalog and read outcome observed before the first await.
        catalog, revision, refusal = library.catalog, library.read_revision, library.refusal
        if catalog is None and not refusal:
            return None
        # The items that Nerve serves: an item with a kind, an availability
        # or an installedBy that Nerve does not serve is not in the report.
        listed = [
            item for item in (catalog.items if catalog is not None else ())
            if item.usable and reportable(item.id, item.digest, str(item.version))
        ][:MAX_REPORT_ITEMS]
        cached = await asyncio.to_thread(
            lambda: {item.digest for item in listed if library.cached(item.digest)},
        )
        preferences = await self._db.get_skill_preferences()
        items = []
        for item in listed:
            if item.digest not in cached:
                state = STATE_FAILED
            elif item.required or preferences.get(item.id, True):
                state = STATE_ON
            else:
                state = STATE_OFF
            items.append({
                "id": item.id, "installedBy": item.installed_by, "state": state,
                "version": item.version, "digest": item.digest,
                "pinned": item.pin is not None and item.pin.in_effect,
            })
        in_use = sorted({
            (item_id, digest, int(version))
            for item_id, digest, version in self._in_use() if reportable(item_id, digest, version)
        })[:MAX_IN_USE]
        status = STATUS_REFUSED if refusal else STATUS_ACCEPTED
        reason = _cut(refusal, MAX_REASON_BYTES)
        report = {
            "schemaVersion": SCHEMA_VERSION,
            "revision": revision if DIGEST_RE.fullmatch(revision) else "",
            "status": status,
            "reason": reason,
            "nerveVersion": self._nerve_version,
            "items": items,
            "inUse": [{"id": item_id, "digest": digest, "version": version} for item_id, digest, version in in_use],
        }
        applied_set = (status, reason, tuple(tuple(item.values()) for item in items))
        return _Applied(report, applied_set, revision)

    async def _send(self, applied: _Applied, now: float) -> bool:
        """Send the report. True when reporting must retry after
        ``Retry-After`` (429 or 503)."""
        today = _utc_today()
        since = today - timedelta(days=USAGE_DAYS - 1)
        usage, truncated = await self._db.skill_reads_in_window(
            SOURCE_LIBRARY, since=since, until=today + timedelta(days=1),
            limit=MAX_USAGE_VERSIONS, keep=reportable,
        )
        report = {
            **applied.report,
            "usageSince": since.isoformat(),
            "usageTruncated": truncated,
            "usage": [{**entry, "version": int(entry["version"])} for entry in usage],
        }
        body = json.dumps(report, separators=(",", ":")).encode("utf-8")
        self._not_before = now + MIN_REPORT_INTERVAL_SECONDS
        try:
            status, wait = await self._post(body)
        except Exception as e:  # noqa: BLE001 - the next report tries again
            self._done(applied, now)
            self._failed(f"request failed ({type(e).__name__})")
            return False
        if status in RETRY_STATUSES:
            # Respect both Retry-After from the response and the minimum send interval.
            self._not_before = max(self._not_before, self._clock() + wait)
            logger.debug("MCP gateway answered the library report with HTTP %d", status)
            return True
        self._done(applied, now)
        if 200 <= status < 300:
            if self._problem is not None:
                logger.info("Library report sent again")
                self._problem = None
            logger.debug(
                "Library report sent: %d item(s), %d usage entries",
                len(report["items"]), len(report["usage"]),
            )
        elif status == NOT_FOUND:
            # No library: no report until another document.
            self._halted = applied.read_revision
            logger.debug("MCP gateway offers no library for the report (HTTP 404)")
        else:
            self._failed(f"MCP gateway answered HTTP {status}")
        return False

    def _done(self, applied: _Applied, now: float) -> None:
        """The report got an answer that ends its tries, or no answer: the
        next one goes at the next change or after the report interval."""
        self._answered = applied.applied_set
        self._periodic_at = now + REPORT_INTERVAL_SECONDS

    def _failed(self, problem: str) -> None:
        # One warning for each new problem.
        log = logger.debug if problem == self._problem else logger.warning
        log("Library report not sent: %s", problem)
        self._problem = problem

    async def _post(self, body: bytes) -> tuple[int, float]:
        """POST the report. The status and the wait of a 429 or 503 answer.
        The body of the answer is not read."""
        async with asyncio.timeout(FETCH_TIMEOUT_SECONDS):
            async with self.library._http().stream(
                "POST", self.report_url, content=body,
                headers={"Content-Type": "application/json", "Accept-Encoding": "identity"},
            ) as response:
                return response.status_code, retry_after(response.headers.get("Retry-After"))

"""The time of a turn, for the notes that tell the model how long it has run.

The engine adds the current time to the message that starts a turn. A turn
can then run for a long time (a cron job, a workflow run, a plan that is
implemented) without seeing the clock again. A :class:`TurnClock` is started
with each turn; after a tool call, the backend asks it for a note, and the
note says the current time, when the turn started and how many minutes ago.

A note comes only when the turn has run ``interval`` or more since the last
note of the same agent (or since the start), so the model sees one at most
once per interval. The main loop and each sub-agent have their own interval:
a note given to a sub-agent does not hold back the note of the main loop.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta, tzinfo
from zoneinfo import ZoneInfo

logger = logging.getLogger(__name__)

# The key of the main loop. A sub-agent's key is its agent id.
MAIN_AGENT = ""


def local_zone(timezone_name: str) -> tzinfo | None:
    """The zone of ``timezone_name``, or ``None`` (local time) for a name
    that is not a known zone."""
    try:
        return ZoneInfo(timezone_name)
    except Exception:  # noqa: BLE001 (a bad name falls back to local time)
        return None


def format_time(moment: datetime, zone: tzinfo | None) -> str:
    """Minute resolution, in the form of the turn-start reminder
    (:func:`nerve.agent.prompts.current_time_str`)."""
    if zone is not None:
        return moment.astimezone(zone).strftime("%Y-%m-%d %H:%M %Z")
    return moment.astimezone().strftime("%Y-%m-%d %H:%M")


# Reads the next scheduled run of the cron job that runs the turn, when a
# note is built: the scheduler moves it on while the turn runs.
NextRunFn = Callable[[], "datetime | None"]


def next_run_sentence(next_run: datetime | None, zone: tzinfo | None, now: datetime) -> str:
    """The sentence about the next scheduled run of a cron job, or ``""``
    for no time or a time that is not after ``now``. The next run never
    stops the current one, and the sentence says so: it is no deadline."""
    if next_run is None or next_run <= now:
        return ""
    return (
        f" The next scheduled run of this job is at {format_time(next_run, zone)}; "
        "it does not stop this run."
    )


@dataclass
class TurnClock:
    """The start of one turn and the last note each agent of it got."""

    started: datetime
    interval: timedelta
    zone: tzinfo | None = None
    # Reads the next scheduled run of the cron job that started the turn.
    next_run: NextRunFn | None = None
    _last_note: dict[str, datetime] = field(default_factory=dict)

    def next_run_time(self) -> datetime | None:
        """The next scheduled run now, or ``None`` (no cron job, or the
        scheduler cannot say)."""
        if self.next_run is None:
            return None
        try:
            return self.next_run()
        except Exception:  # noqa: BLE001 (a note never fails a tool)
            logger.debug("next scheduled run unknown", exc_info=True)
            return None

    def note(self, agent: str = MAIN_AGENT, now: datetime | None = None) -> str | None:
        """The note for a tool call of ``agent``, or ``None`` when it is too
        early for one. A returned note counts as given."""
        if self.interval <= timedelta(0):
            return None
        now = now or datetime.now(self.started.tzinfo)
        if now - self._last_note.get(agent, self.started) < self.interval:
            return None
        self._last_note[agent] = now
        minutes = int((now - self.started).total_seconds() // 60)
        return (
            f"Current time: {format_time(now, self.zone)}. This turn started at "
            f"{format_time(self.started, self.zone)}, "
            f"{minutes} minute{'' if minutes == 1 else 's'} ago."
            + next_run_sentence(self.next_run_time(), self.zone, now)
        )

"""Continue the work that a restart of Nerve ended.

A restart ends the turns that run, and the sub-agents, background commands
and monitors of every session. The conversation of a session stays, but
nothing in it runs until its next turn. At startup, :func:`recover` finds the
sessions with such work and starts one turn in each. The turn carries the note
``restarted``, and the note ``background`` with the work that ended (see
:mod:`nerve.notes`). One notification names the sessions that continue and
those that do not.

Where the facts come from:

- Background work: the agent records with the end reason ``gateway_restart``
  that no turn reported yet.
- Turns: the end ``RESTARTED`` that the startup gives to a turn that the last
  process left open, and the event ``CUT_EVENT`` that a clean shutdown writes
  for each turn that it cuts (see :mod:`nerve.agent.turn_records`).
- The time at which the last process stopped: the modification time of the
  file ``last-alive`` in the state directory (:func:`last_alive`). After a
  kill, the records above have the time of the next start. A backup does not
  contain the file: without it, the work can be of any age, and no session
  continues.

The event :data:`RECOVERY_EVENT` of a session records each decision. Work from
before that event is not looked at again.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING

from nerve import paths
from nerve.agent.agents.model import iso_z, parse_iso
from nerve.agent.sessions import SessionStatus
from nerve.agent.turn_records import (
    CUT_EVENT,
    RESTARTED,
    TURN_EVENT,
    latest_turn,
    record_cut_turn,
)
from nerve.db.sessions import SPAWNED_SOURCE, SYSTEM_SOURCES
from nerve.links import markdown_link, session_url

if TYPE_CHECKING:
    from nerve.agent.engine import AgentEngine
    from nerve.db import Database
    from nerve.notifications.service import NotificationService

logger = logging.getLogger(__name__)

RECOVERY_EVENT = "restart_recovery"
CONTINUED = "continued"
RESUMED = "resumed"
SKIPPED = "skipped"

ALIVE_SECONDS = 30.0
# Work that ended longer ago than this is not continued, and a session gets at
# most one automatic turn in this time.
WINDOW_SECONDS = 60 * 60.0
MAX_PARALLEL = 3
# Sessions named in each list of the notification.
MAX_LISTED = 10

# Runs of their own services, and conversations of another runtime.
_LEFT_OUT_SOURCES = frozenset({"workflow", "external"})

TOO_OLD = "it stopped more than 60 minutes before the start"
NO_TIME = "the time at which it stopped is not known"
AGAIN = "Nerve already continued it in the last 60 minutes"
SCHEDULED = "a scheduled job or a hook started it"
SPAWNED = "another session started it"
NOT_RESUMABLE = "its conversation cannot be resumed"

_KIND_WORDS = {
    "shell": ("background command", "background commands"),
    "monitor": ("monitor", "monitors"),
    "workflow": ("workflow", "workflows"),
}
_AGENT_WORDS = ("sub-agent", "sub-agents")


@dataclass
class CutWork:
    """What the restart ended in one session."""

    session: dict
    kinds: Counter = field(default_factory=Counter)
    turn: bool = False
    ended: float = 0.0
    # Why the session does not continue, or ``None``.
    reason: str | None = None

    def words(self) -> str:
        parts = ["its turn"] if self.turn else []
        for kind, count in sorted(self.kinds.items()):
            one, many = _KIND_WORDS.get(kind, _AGENT_WORDS)
            parts.append(f"{count} {one if count == 1 else many}")
        return ", ".join(parts)


def _alive_file() -> Path:
    return paths.nerve_path("last-alive")


def last_alive() -> float | None:
    """When the last process of this instance was alive, or ``None``. Read it
    before :func:`mark_alive` starts."""
    try:
        return _alive_file().stat().st_mtime
    except OSError:
        return None


async def mark_alive() -> None:
    """Keep the time that :func:`last_alive` reads current, until cancelled."""
    while True:
        try:
            _alive_file().touch(mode=0o600)
        except OSError as e:
            logger.warning("Could not record that this process is alive: %s", e)
        await asyncio.sleep(ALIVE_SECONDS)


async def record_cut_turns(engine: AgentEngine) -> None:
    """Record the turns that a clean shutdown is about to cut. The engine
    records a turn whose runtime the stop signal ended before that."""
    for sid in engine.sessions.get_running_ids():
        await record_cut_turn(engine.db, sid)


async def recover(
    engine: AgentEngine, notifications: NotificationService, stopped: float | None,
) -> None:
    """Continue the sessions named by ``nerve restart --resume``, and those
    whose work the restart ended. ``stopped``: see :func:`last_alive`."""
    enrolled = engine.take_resume_queue()
    seen = 0
    work: list[CutWork] = []
    try:
        seen = await engine.db.max_session_event_id()
        if engine.config.sessions.continue_after_restart:
            now = time.time()
            work = await _decide(engine, enrolled, stopped, now)
        await _notify(engine, notifications, work)
    except Exception:  # noqa: BLE001 - the enrolled sessions continue anyway
        logger.exception("The search for the work that the restart ended failed")
    limit = asyncio.Semaphore(MAX_PARALLEL)
    results = await asyncio.gather(
        _resume_enrolled(engine, enrolled, limit),
        *(_continue(engine, w.session["id"], seen, limit) for w in work if not w.reason),
        return_exceptions=True,
    )
    for error in results:
        if isinstance(error, Exception):
            logger.error("A session did not continue after the restart", exc_info=error)


async def _decide(
    engine: AgentEngine, enrolled: list[str], stopped: float | None, now: float,
) -> list[CutWork]:
    """The work that the restart ended, with the reason where a session does
    not continue."""
    decided = []
    for sid, work in (await _find(engine.db, min(stopped or now, now))).items():
        source = work.session.get("source")
        archived = work.session.get("status") == SessionStatus.ARCHIVED.value
        if archived or sid in enrolled or source in _LEFT_OUT_SOURCES:
            continue
        if engine.sessions.is_running(sid):
            continue
        if source in SYSTEM_SOURCES:
            work.reason = SCHEDULED
        elif source == SPAWNED_SOURCE:
            work.reason = SPAWNED
        elif not work.session.get("sdk_session_id") or await asyncio.to_thread(
            engine.native_history_missing, work.session,
        ):
            work.reason = NOT_RESUMABLE
        elif stopped is None:
            work.reason = NO_TIME
        elif now - work.ended > WINDOW_SECONDS:
            work.reason = TOO_OLD
        elif await _continued_since(engine.db, sid, now - WINDOW_SECONDS):
            work.reason = AGAIN
        if work.reason:
            await _record(engine.db, sid, SKIPPED, work.reason)
        decided.append(work)
    return decided


async def _find(db: Database, stopped: float) -> dict[str, CutWork]:
    """By session ID, the work that ended with the last process and that no
    decision covers yet."""
    since = iso_z(stopped - WINDOW_SECONDS)
    found: dict[str, CutWork] = {}
    decisions: dict[str, dict | None] = {}

    async def _work(sid: str) -> CutWork | None:
        if sid not in decisions:
            rows = await db.latest_session_events(sid, event_type=RECOVERY_EVENT, limit=1)
            decisions[sid] = rows[0] if rows else None
        if sid not in found:
            session = await db.get_session(sid)
            if session is None:
                return None
            found[sid] = CutWork(session)
        return found[sid]

    for row in await db.agents_ended_by_restart(since):
        work = await _work(row["session_id"])
        decision = decisions[row["session_id"]]
        if work is None or (decision and row["ended_at"] <= decision["details"]["at"]):
            continue
        work.kinds[row["kind"]] += 1
        work.ended = max(work.ended, min(parse_iso(row["ended_at"]) or stopped, stopped))

    for row in await db.turns_cut_by_restart(
        since, turn_event=TURN_EVENT, turn_error=RESTARTED, cut_event=CUT_EVENT,
    ):
        sid = row["session_id"]
        work = await _work(sid)
        decision = decisions[sid]
        if work is None or (decision and row["id"] < decision["id"]):
            continue
        latest = await latest_turn(db, sid)
        # The session went on, or its turn ended well while Nerve stopped.
        if latest and (latest["turn"] > row["id"] or latest["status"] == "completed"):
            continue
        work.turn = True
        work.ended = max(work.ended, min(parse_iso(row["created_at"]) or stopped, stopped))

    return {sid: work for sid, work in found.items() if work.turn or work.kinds}


async def _continued_since(db: Database, sid: str, since: float) -> bool:
    rows = await db.latest_session_events(sid, event_type=RECOVERY_EVENT)
    return any(
        row["details"]["decision"] == CONTINUED
        and (parse_iso(row["details"]["at"]) or 0.0) >= since
        for row in rows
    )


async def _record(db: Database, sid: str, decision: str, reason: str | None = None) -> None:
    details = {"decision": decision, "at": iso_z(time.time())}
    if reason:
        details["reason"] = reason
    try:
        await db.log_session_event(sid, RECOVERY_EVENT, details)
    except Exception as e:  # noqa: BLE001 - an enrolled ID can name no session
        logger.info("No %s record for session %s: %s", RECOVERY_EVENT, sid, e)


async def _resume_enrolled(
    engine: AgentEngine, enrolled: list[str], limit: asyncio.Semaphore,
) -> None:
    async with limit:
        for sid in enrolled:
            if not engine.accepting_turns:
                return
            await _record(engine.db, sid, RESUMED)
            await engine.resume_sessions([sid])


async def _continue(
    engine: AgentEngine, sid: str, seen: int, limit: asyncio.Semaphore,
) -> None:
    async with limit:
        # A person can write to the session while it waits for its place.
        latest = await latest_turn(engine.db, sid)
        if engine.sessions.is_running(sid) or (latest and latest["turn"] > seen):
            return
        if not engine.accepting_turns:
            return
        await _record(engine.db, sid, CONTINUED)
        await engine.resume_sessions([sid])


async def _notify(
    engine: AgentEngine, notifications: NotificationService, work: list[CutWork],
) -> None:
    going = [w for w in work if not w.reason]
    stopped = [w for w in work if w.reason]
    parts = []
    if going:
        parts.append(
            "These sessions continue by themselves. Their replies are in the web UI.\n"
            + _listed(engine, going)
        )
    if stopped:
        parts.append(
            "These sessions do not continue. To continue one, write to it.\n"
            + _listed(engine, stopped)
        )
    if not parts:
        return
    try:
        await notifications.send_notification(
            session_id="system",
            title="Nerve restarted and stopped running work",
            body="\n\n".join(parts),
        )
    except Exception as e:  # noqa: BLE001 - the sessions continue without it
        logger.error("The notification about the restart failed: %s", e)


def _listed(engine: AgentEngine, work: list[CutWork]) -> str:
    lines = []
    for item in work[:MAX_LISTED]:
        sid = item.session["id"]
        title = " ".join((item.session.get("title") or sid).split())
        url = session_url(engine.config, sid)
        name = markdown_link(title, url) if url else f"{title} ({sid})"
        why = f" ({item.reason})" if item.reason else ""
        lines.append(f"- {name}: {item.words()}{why}")
    if len(work) > MAX_LISTED:
        lines.append(f"- and {len(work) - MAX_LISTED} more")
    return "\n".join(lines)

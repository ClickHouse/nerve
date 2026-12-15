"""Tests for nerve.agent.sessions — SessionManager lifecycle, forking, cleanup."""

import asyncio
import contextlib
from datetime import datetime, timedelta, timezone

import pytest
import pytest_asyncio

from nerve.agent.sessions import SessionManager, SessionStatus
from nerve.db import Database

from tests.actor_rows import ensure_actor_row
from tests.conftest import TEST_ACTOR


@pytest_asyncio.fixture
async def sm(db: Database):
    """Create a SessionManager backed by the test database."""
    return SessionManager(db)


@pytest.mark.asyncio
class TestSessionCreation:
    """Test session creation."""

    async def test_get_or_create_new(self, sm: SessionManager):
        session = await sm.get_or_create("new-1", title="New Session", actor=None)
        assert session["id"] == "new-1"
        assert session["title"] == "New Session"

    async def test_get_or_create_existing(self, sm: SessionManager, db: Database):
        await sm.get_or_create("exist-1", title="First", actor=None)
        session = await sm.get_or_create("exist-1", title="Second", actor=None)
        # Should return existing, not overwrite
        real = await db.get_session("exist-1")
        assert real["title"] == "First"

    async def test_create_logs_event(self, sm: SessionManager, db: Database):
        await sm.get_or_create("evlog-1", source="web", actor=None)
        events = await db.get_session_events("evlog-1")
        assert len(events) == 1
        assert events[0]["event_type"] == "created"


@pytest.mark.asyncio
class TestLifecycleTransitions:
    """Test session status transitions."""

    async def test_mark_active(self, sm: SessionManager, db: Database):
        await sm.get_or_create("trans-1", actor=None)
        await sm.mark_active("trans-1", sdk_session_id="sdk-1", connected_at="2024-01-01T00:00:00")
        session = await db.get_session("trans-1")
        assert session["status"] == "active"
        assert session["sdk_session_id"] == "sdk-1"
        assert session["connected_at"] == "2024-01-01T00:00:00"

    async def test_mark_active_advances_last_activity_despite_old_connected_at(
        self, sm: SessionManager, db: Database,
    ):
        """Resuming an SDK client passes the ORIGINAL connected_at; last_activity_at
        must still advance to now, since it drives channel stickiness. Regression:
        last_activity_at was pinned to connected_at, freezing it at session start."""
        from datetime import datetime, timezone
        await sm.get_or_create("trans-la", actor=None)
        old = "2020-01-01T00:00:00+00:00"
        await sm.mark_active("trans-la", sdk_session_id="sdk-la", connected_at=old)
        session = await db.get_session("trans-la")
        # connected_at is preserved (the stable original connect time)...
        assert session["connected_at"] == old
        # ...but last_activity_at reflects real current activity, not the old connect.
        assert session["last_activity_at"] != old
        last = datetime.fromisoformat(session["last_activity_at"])
        assert (datetime.now(timezone.utc) - last).total_seconds() < 60

    async def test_mark_idle_preserves_sdk_id(self, sm: SessionManager, db: Database):
        await sm.get_or_create("trans-2", actor=None)
        await sm.mark_active("trans-2", sdk_session_id="sdk-2")
        await sm.mark_idle("trans-2", preserve_sdk_id=True)
        session = await db.get_session("trans-2")
        assert session["status"] == "idle"
        assert session["sdk_session_id"] == "sdk-2"

    async def test_mark_idle_clears_sdk_id(self, sm: SessionManager, db: Database):
        await sm.get_or_create("trans-3", actor=None)
        await sm.mark_active("trans-3", sdk_session_id="sdk-3")
        await sm.mark_idle("trans-3", preserve_sdk_id=False)
        session = await db.get_session("trans-3")
        assert session["status"] == "idle"
        assert session["sdk_session_id"] is None
        assert session["connected_at"] is None

    async def test_mark_stopped(self, sm: SessionManager, db: Database):
        await sm.get_or_create("trans-4", actor=None)
        await sm.mark_stopped("trans-4")
        session = await db.get_session("trans-4")
        assert session["status"] == "stopped"

    async def test_mark_error(self, sm: SessionManager, db: Database):
        await sm.get_or_create("trans-5", actor=None)
        await sm.mark_error("trans-5", "something broke")
        session = await db.get_session("trans-5")
        assert session["status"] == "error"
        assert session["sdk_session_id"] is None

    async def test_transitions_log_events(self, sm: SessionManager, db: Database):
        await sm.get_or_create("trans-ev", actor=None)
        await sm.mark_active("trans-ev", sdk_session_id="x")
        await sm.mark_idle("trans-ev")
        events = await db.get_session_events("trans-ev")
        types = [e["event_type"] for e in events]
        assert "started" in types
        assert "idle" in types


@pytest.mark.asyncio
class TestChannelMapping:
    """Test DB-persisted channel-to-session mapping with auto-session creation."""

    async def test_auto_session_created_on_first_message(self, sm: SessionManager, db: Database):
        """When a channel has no mapping, a new session is created automatically."""
        sid = await sm.get_active_session("telegram:999", source="telegram", actor=None)
        assert len(sid) == 8  # Short UUID
        session = await db.get_session(sid)
        assert session is not None
        assert session["source"] == "telegram"

    async def test_auto_session_reused_within_sticky_period(self, sm: SessionManager, db: Database):
        """Same session returned if last activity is within sticky period."""
        sid1 = await sm.get_active_session("telegram:111", source="telegram", actor=None)
        # Simulate recent activity
        from datetime import datetime, timezone
        now = datetime.now(timezone.utc).isoformat()
        await db.update_session_fields(sid1, {"last_activity_at": now})
        sid2 = await sm.get_active_session("telegram:111", source="telegram", actor=None)
        assert sid1 == sid2

    async def test_auto_session_rotated_after_sticky_period(self, sm: SessionManager, db: Database):
        """New session created if last activity exceeds sticky period."""
        sid1 = await sm.get_active_session("telegram:222", source="telegram", actor=None)
        # Simulate old activity (3 hours ago, beyond 2h default)
        await db.update_session_fields(sid1, {
            "last_activity_at": "2020-01-01T00:00:00+00:00",
        })
        await db.db.execute(
            "UPDATE sessions SET updated_at = '2020-01-01T00:00:00' WHERE id = ?",
            (sid1,),
        )
        await db.db.commit()
        sid2 = await sm.get_active_session("telegram:222", source="telegram", actor=None)
        assert sid1 != sid2

    async def test_auto_session_reused_when_active_despite_old_timestamp(
        self, sm: SessionManager, db: Database,
    ):
        """An active session keeps the channel even if last_activity_at is stale.

        A hung turn never reaches mark_active() at engine.run's end, so
        last_activity_at freezes at turn-start. Without the active-status
        carve-out in _is_within_sticky_period, a hang lasting longer than
        sticky_period_minutes would orphan the session and route the
        user's follow-up message into a fresh, empty one.
        """
        sid1 = await sm.get_active_session("telegram:333", source="telegram", actor=None)
        # Mark active and back-date timestamps to look like a hung turn that
        # started long before the sticky-period cutoff.
        await sm.mark_active(sid1, sdk_session_id="sdk-stuck")
        await db.update_session_fields(sid1, {
            "last_activity_at": "2020-01-01T00:00:00+00:00",
        })
        await db.db.execute(
            "UPDATE sessions SET updated_at = '2020-01-01T00:00:00' WHERE id = ?",
            (sid1,),
        )
        await db.db.commit()
        sid2 = await sm.get_active_session("telegram:333", source="telegram", actor=None)
        assert sid1 == sid2

    async def test_auto_session_rotated_when_idle_after_sticky_period(
        self, sm: SessionManager, db: Database,
    ):
        """Idle sessions still roll over after the sticky period.

        Once a hung session has been recovered (status flipped to idle by
        the engine's exception path), the time-based cutoff applies again
        and a new follow-up message mints a fresh session.
        """
        sid1 = await sm.get_active_session("telegram:444", source="telegram", actor=None)
        await sm.mark_active(sid1, sdk_session_id="sdk-x")
        await sm.mark_idle(sid1)
        await db.update_session_fields(sid1, {
            "last_activity_at": "2020-01-01T00:00:00+00:00",
        })
        await db.db.execute(
            "UPDATE sessions SET updated_at = '2020-01-01T00:00:00' WHERE id = ?",
            (sid1,),
        )
        await db.db.commit()
        sid2 = await sm.get_active_session("telegram:444", source="telegram", actor=None)
        assert sid1 != sid2

    async def test_resumed_long_lived_session_stays_sticky_after_turn(
        self, sm: SessionManager, db: Database,
    ):
        """Regression: a long-lived session that just had a turn must not be rotated.

        On resume the engine calls mark_active() with the session's ORIGINAL
        connected_at. That used to pin last_activity_at to session start, so once
        the session was older than sticky_period_minutes, the next inbound message
        forked a fresh session even though a turn had just completed. last_activity_at
        must track the turn, so the same session is reused.
        """
        sid1 = await sm.get_active_session("telegram:555", source="telegram", actor=None)
        # A turn resumes hours after the session first connected (original
        # connected_at is far in the past), then the turn finishes and goes idle.
        old_connect = "2020-01-01T00:00:00+00:00"
        await sm.mark_active(sid1, sdk_session_id="sdk-r", connected_at=old_connect)
        await sm.mark_idle(sid1)
        sid2 = await sm.get_active_session("telegram:555", source="telegram", actor=None)
        assert sid1 == sid2

    async def test_set_and_get_active_session(self, sm: SessionManager, db: Database):
        await sm.get_or_create("ch-1", actor=None)
        await sm.set_active_session("telegram:123", "ch-1")
        # Simulate recent activity so sticky period passes
        from datetime import datetime, timezone
        now = datetime.now(timezone.utc).isoformat()
        await db.update_session_fields("ch-1", {"last_activity_at": now})
        sid = await sm.get_active_session("telegram:123", actor=None)
        assert sid == "ch-1"

    async def test_set_active_session_not_found(self, sm: SessionManager):
        with pytest.raises(ValueError, match="not found"):
            await sm.set_active_session("telegram:123", "nonexistent")

    async def test_explicit_switch_survives_sticky_period(
        self, sm: SessionManager, db: Database,
    ):
        """An explicit switch routes the next message to the chosen session even
        when it was idle far beyond the sticky period.

        Channels without a per-message session id (e.g. Telegram) resolve the
        target via get_active_session, whose sticky-period check would otherwise
        reject a long-idle session and mint a fresh one — silently discarding the
        user's switch. set_active_session marks the chosen session freshly active
        so the choice is honoured.
        """
        await sm.get_or_create("old-sess", source="telegram", actor=None)
        await db.update_session_fields(
            "old-sess", {"last_activity_at": "2020-01-01T00:00:00+00:00"},
        )
        await db.db.execute(
            "UPDATE sessions SET updated_at = '2020-01-01T00:00:00' WHERE id = ?",
            ("old-sess",),
        )
        await db.db.commit()
        await sm.set_active_session("telegram:777", "old-sess")   # explicit switch
        sid = await sm.get_active_session("telegram:777", source="telegram", actor=None)
        assert sid == "old-sess"    # honoured, not rotated to a fresh session


@pytest.mark.asyncio
class TestRunningState:
    """Test running session tracking."""

    async def test_mark_running(self, sm: SessionManager):
        assert not sm.is_running("run-1")
        sm.mark_running("run-1")
        assert sm.is_running("run-1")
        sm.mark_not_running("run-1")
        assert not sm.is_running("run-1")

    async def test_register_task_does_not_mark_running(self, sm: SessionManager):
        """register_task should NOT add to _running_sessions (that's mark_running's job)."""
        async def noop():
            pass
        task = asyncio.create_task(noop())
        sm.register_task("task-1", task)
        # register_task should NOT mark as running
        assert not sm.is_running("task-1")
        await task

    async def test_register_task_cleans_up_on_done(self, sm: SessionManager):
        async def noop():
            pass
        task = asyncio.create_task(noop())
        sm.register_task("task-cleanup", task)
        assert sm._running_tasks.get("task-cleanup") is task
        await task
        await asyncio.sleep(0.01)
        assert "task-cleanup" not in sm._running_tasks

    async def test_register_task_replacement_does_not_clobber_new_entry(
        self, sm: SessionManager,
    ):
        """An old task finishing must not pop the *new* task's registry entry.

        Regression: the old code used a closure-only ``pop(session_id, None)``
        which would clobber whatever was registered at the time, including a
        newer task scheduled by a concurrent register_task call.  The fix
        identity-checks the task in the done-callback.
        """
        async def quick():
            await asyncio.sleep(0.01)

        async def slow():
            await asyncio.sleep(1.0)

        old = asyncio.create_task(quick())
        sm.register_task("dup-1", old)
        # Replace before old finishes.
        new = asyncio.create_task(slow())
        sm.register_task("dup-1", new)
        # Wait for the old task to finish + its done-callback to fire.
        await old
        await asyncio.sleep(0.05)
        # New task must still be registered — its entry survived old's
        # done-callback.
        assert sm._running_tasks.get("dup-1") is new
        new.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await new

    async def test_stop_session_no_client(self, sm: SessionManager):
        """Stop when there's no client or task should return False."""
        result = await sm.stop_session("nonexistent")
        assert result is False

    async def test_stop_session_cancels_task(self, sm: SessionManager):
        async def long_running():
            await asyncio.sleep(100)

        task = asyncio.create_task(long_running())
        sm.register_task("stop-1", task)
        sm.mark_running("stop-1")  # Simulate what engine.run() does
        result = await sm.stop_session("stop-1")
        assert result is True
        # Let the cancellation propagate
        await asyncio.sleep(0.01)
        assert task.cancelled() or task.done()

    async def test_stop_targets_the_turn_task_not_a_queued_run(self, sm: SessionManager):
        """A framed autonomous drain is the session's turn; a run that is
        queued behind the run lock (registered by the WS handler) must not
        take the Stop away from it."""
        async def long_running():
            await asyncio.sleep(100)

        turn = asyncio.create_task(long_running())
        queued = asyncio.create_task(long_running())
        sm.set_turn_task("stop-2", turn)
        sm.register_task("stop-2", queued)
        sm.mark_running("stop-2")
        assert await sm.stop_session("stop-2") is True
        await asyncio.sleep(0.01)
        assert turn.cancelled()
        assert not queued.done()
        queued.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await queued

    async def test_turn_task_bookkeeping(self, sm: SessionManager):
        async def short():
            await asyncio.sleep(0)

        assert sm.turn_task("tt-1") is None
        first = asyncio.create_task(asyncio.sleep(100))
        second = asyncio.create_task(asyncio.sleep(100))
        sm.set_turn_task("tt-1", first)
        assert sm.turn_task("tt-1") is first
        assert sm.has_running_work("tt-1") is True
        # Identity-checked: an older task cannot clear a newer registration.
        sm.set_turn_task("tt-1", second)
        sm.clear_turn_task("tt-1", first)
        assert sm.turn_task("tt-1") is second
        sm.clear_turn_task("tt-1", second)
        assert sm.turn_task("tt-1") is None
        # A finished task is never reported as the turn.
        done = asyncio.create_task(short())
        await done
        sm.set_turn_task("tt-1", done)
        assert sm.turn_task("tt-1") is None
        sm.set_turn_task("tt-1", None)
        for t in (first, second):
            t.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await t


@pytest.mark.asyncio
class TestFork:
    """Test session forking."""

    @staticmethod
    async def _seed_turns(db: Database, session_id: str, turns: int = 2) -> list[dict]:
        """Write `turns` user/assistant pairs; assistant rows carry a
        native_turn_id (like a real completed turn). Returns row info."""
        rows = []
        for n in range(1, turns + 1):
            uid = await db.add_message(session_id, "user", f"prompt {n}", actor=None)
            aid = await db.add_message(
                session_id, "assistant", f"answer {n}",
                native_turn_id=f"turn-{n}", actor=None,
            )
            rows.append({"user_id": uid, "assistant_id": aid, "turn": f"turn-{n}"})
        return rows

    async def test_fork_session(self, sm: SessionManager, db: Database):
        await sm.get_or_create("source-1", title="Source", actor=None)
        await sm.mark_active("source-1", sdk_session_id="sdk-src-1")
        fork = await sm.fork_session("source-1", title="My Fork", actor=None)
        assert fork["id"].startswith("fork-")
        assert fork["parent_session_id"] == "source-1"
        assert fork["title"] == "My Fork"

    async def test_fork_copies_all_messages(self, sm: SessionManager, db: Database):
        await sm.get_or_create("source-2", actor=None)
        await sm.mark_active("source-2", sdk_session_id="sdk-src-2")
        await self._seed_turns(db, "source-2", turns=2)
        fork = await sm.fork_session("source-2", actor=None)
        assert fork["message_count"] == 4
        msgs = await db.get_messages(fork["id"])
        assert [m["content"] for m in msgs] == [
            "prompt 1", "answer 1", "prompt 2", "answer 2",
        ]
        # Provenance + native anchors survive the copy (re-forkable).
        assert all(m["external_id"].startswith("forkcopy:") for m in msgs)
        assert msgs[1]["native_turn_id"] == "turn-1"
        assert msgs[3]["native_turn_id"] == "turn-2"

    async def test_fork_at_message_truncates_copy(self, sm: SessionManager, db: Database):
        await sm.get_or_create("source-3", actor=None)
        await sm.mark_active("source-3", sdk_session_id="sdk-src-3")
        rows = await self._seed_turns(db, "source-3", turns=3)
        # Anchor at turn 2's assistant row: keep turns 1-2, drop turn 3.
        anchor = rows[1]["assistant_id"]
        fork = await sm.fork_session("source-3", at_message_id=str(anchor), actor=None)
        session = await db.get_session(fork["id"])
        assert session["forked_from_message"] == str(anchor)
        msgs = await db.get_messages(fork["id"])
        assert [m["content"] for m in msgs] == [
            "prompt 1", "answer 1", "prompt 2", "answer 2",
        ]

    async def test_fork_at_user_message_keeps_its_turn(self, sm: SessionManager, db: Database):
        """Anchoring at a user prompt keeps that prompt's full turn (the
        native fork points are turn boundaries)."""
        await sm.get_or_create("source-4", actor=None)
        await sm.mark_active("source-4", sdk_session_id="sdk-src-4")
        rows = await self._seed_turns(db, "source-4", turns=2)
        fork = await sm.fork_session(
            "source-4", at_message_id=str(rows[0]["user_id"]), actor=None,
        )
        msgs = await db.get_messages(fork["id"])
        assert [m["content"] for m in msgs] == ["prompt 1", "answer 1"]

    async def test_fork_at_unmapped_message_raises(self, sm: SessionManager, db: Database):
        """A source with no native turn mappings can't be message-forked."""
        await sm.get_or_create("source-5", actor=None)
        await sm.mark_active("source-5", sdk_session_id="sdk-src-5")
        mid = await db.add_message("source-5", "user", "hello", actor=None)
        await db.add_message("source-5", "assistant", "hi", actor=None)  # no native_turn_id
        with pytest.raises(ValueError, match="native turn mapping"):
            await sm.fork_session("source-5", at_message_id=str(mid), actor=None)

    async def test_fork_without_native_conversation_raises(self, sm: SessionManager):
        await sm.get_or_create("source-6", title="Fresh", actor=None)
        with pytest.raises(ValueError, match="[Nn]othing to fork"):
            await sm.fork_session("source-6", actor=None)

    async def test_fork_nonexistent_raises(self, sm: SessionManager):
        with pytest.raises(ValueError, match="not found"):
            await sm.fork_session("nonexistent", actor=None)

    async def test_fork_auto_title(self, sm: SessionManager):
        await sm.get_or_create("source-7", title="Original", actor=None)
        await sm.mark_active("source-7", sdk_session_id="sdk-src-7")
        fork = await sm.fork_session("source-7", actor=None)
        assert "Fork of Original" in fork["title"]


@pytest.mark.asyncio
class TestResumeInfo:
    """Test resume info retrieval."""

    async def test_get_resume_info(self, sm: SessionManager, db: Database):
        await sm.get_or_create("resume-1", actor=None)
        await sm.mark_active("resume-1", sdk_session_id="sdk-resume")
        info = await sm.get_resume_info("resume-1")
        assert info["sdk_session_id"] == "sdk-resume"
        assert info["status"] == "active"

    async def test_get_resume_info_not_found(self, sm: SessionManager):
        info = await sm.get_resume_info("nonexistent")
        assert info is None


@pytest.mark.asyncio
class TestCronHookSessions:
    """Test cron and hook session creation."""

    async def test_cron_session_with_run_id(self, sm: SessionManager):
        session = await sm.create_cron_session("daily-check", run_id="20240101-120000", actor=None)
        assert session["id"] == "cron:daily-check:20240101-120000"

    async def test_cron_session_without_run_id(self, sm: SessionManager):
        session = await sm.create_cron_session("daily-check", actor=None)
        assert session["id"] == "cron:daily-check"

    async def test_hook_session(self, sm: SessionManager):
        session = await sm.create_hook_session("github", "pr-123", actor=None)
        assert session["id"] == "hook:github:pr-123"


@pytest.mark.asyncio
class TestMessages:
    """Test message delegation."""

    async def test_add_and_get_messages(self, sm: SessionManager):
        await sm.get_or_create("msg-test", actor=None)
        await sm.add_message("msg-test", "user", "hello", actor=None)
        await sm.add_message("msg-test", "assistant", "hi there", actor=None)
        history = await sm.get_conversation_history("msg-test")
        assert len(history) == 2
        assert history[0]["role"] == "user"
        assert history[1]["role"] == "assistant"

    async def test_add_message_preserves_native_turn_id(
        self, sm: SessionManager,
    ):
        """Completed backend turns survive the SessionManager boundary."""
        await sm.get_or_create("msg-native-turn", actor=None)
        await sm.add_message(
            "msg-native-turn",
            "assistant",
            "persisted output",
            blocks=[{"type": "text", "content": "persisted output"}],
            native_turn_id="turn-1", actor=None,
        )

        history = await sm.get_conversation_history("msg-native-turn")
        assert len(history) == 1
        assert history[0]["content"] == "persisted output"
        assert history[0]["native_turn_id"] == "turn-1"
        assert history[0]["blocks"] == [
            {"type": "text", "content": "persisted output"},
        ]


@pytest.mark.asyncio
class TestArchiveAndCleanup:
    """Test session archival and cleanup."""

    async def test_archive_session(self, sm: SessionManager, db: Database):
        await sm.get_or_create("arch-1", actor=None)
        await sm.archive_session("arch-1")
        session = await db.get_session("arch-1")
        assert session["status"] == "archived"
        assert session["archived_at"] is not None

    async def test_unarchive_session(self, sm: SessionManager, db: Database):
        await sm.get_or_create("unarch-1", actor=None)
        await sm.archive_session("unarch-1")
        await sm.unarchive_session("unarch-1")
        session = await db.get_session("unarch-1")
        assert session["status"] == "idle"
        assert session["archived_at"] is None

    async def test_unarchive_logs_event(self, sm: SessionManager, db: Database):
        await sm.get_or_create("unarch-ev", actor=None)
        await sm.archive_session("unarch-ev")
        await sm.unarchive_session("unarch-ev")
        events = await db.get_session_events("unarch-ev")
        assert any(e["event_type"] == "unarchived" for e in events)

    async def test_unarchive_refreshes_updated_at(self, sm: SessionManager, db: Database):
        await sm.get_or_create("unarch-ts", actor=None)
        old = "2000-01-01T00:00:00+00:00"
        await db._write("UPDATE sessions SET updated_at = ? WHERE id = ?", (old, "unarch-ts"))
        await sm.archive_session("unarch-ts")
        await db._write("UPDATE sessions SET updated_at = ? WHERE id = ?", (old, "unarch-ts"))
        await sm.unarchive_session("unarch-ts")
        session = await db.get_session("unarch-ts")
        assert session["updated_at"] > old

    async def test_unarchive_missing_raises(self, sm: SessionManager):
        with pytest.raises(ValueError):
            await sm.unarchive_session("does-not-exist")

    async def test_list_archived_only_archived(self, sm: SessionManager, db: Database):
        await sm.get_or_create("keep-live", actor=None)
        await db.update_session_fields("keep-live", {"status": "idle"})
        await sm.get_or_create("arch-listed", actor=None)
        await sm.archive_session("arch-listed")
        archived_ids = {s["id"] for s in await sm.list_archived_sessions()}
        assert "arch-listed" in archived_ids
        assert "keep-live" not in archived_ids
        # The default sidebar feed (list_sessions) must still exclude archived.
        live_ids = {s["id"] for s in await sm.list_sessions()}
        assert "arch-listed" not in live_ids

    async def test_count_archived_sessions(self, sm: SessionManager):
        assert await sm.count_archived_sessions() == 0
        await sm.get_or_create("cnt-1", actor=None)
        await sm.archive_session("cnt-1")
        await sm.get_or_create("cnt-2", actor=None)
        await sm.archive_session("cnt-2")
        assert await sm.count_archived_sessions() == 2

    async def test_archived_excludes_system_sources(self, sm: SessionManager):
        """Archived group holds conversations only; archived cron/hook excluded."""
        await sm.get_or_create("arch-web", source="web", actor=None)
        await sm.archive_session("arch-web")
        await sm.get_or_create("arch-cron", source="cron", actor=None)
        await sm.archive_session("arch-cron")
        ids = {s["id"] for s in await sm.list_archived_sessions()}
        assert "arch-web" in ids
        assert "arch-cron" not in ids
        assert await sm.count_archived_sessions() == 1

    async def test_star_archived_field_write_restores(self, sm: SessionManager, db: Database):
        """The update_session route composites star+unarchive; verify the write restores the row to a live, starred state."""
        await sm.get_or_create("star-arch", actor=None)
        await sm.archive_session("star-arch")
        await db.update_session_fields(
            "star-arch", {"starred": 1, "status": "idle", "archived_at": None},
        )
        session = await db.get_session("star-arch")
        assert session["starred"] == 1
        assert session["status"] == "idle"
        assert session["archived_at"] is None

    async def test_feed_excludes_system_and_archived(self, sm: SessionManager):
        await sm.get_or_create("feed-web", source="web", actor=None)
        await sm.get_or_create("feed-cron", source="cron", actor=None)
        await sm.get_or_create("feed-arch", source="web", actor=None)
        await sm.archive_session("feed-arch")
        ids = {s["id"] for s in await sm.list_conversation_sessions()}
        assert "feed-web" in ids
        assert "feed-cron" not in ids   # system source excluded from the feed
        assert "feed-arch" not in ids   # archived excluded

    async def test_feed_keeps_unknown_sources(self, sm: SessionManager):
        """Sources split by exclusion: anything not cron/hook is a conversation, so a new source can never render nowhere."""
        await sm.get_or_create("feed-workflow", source="workflow", actor=None)
        await sm.get_or_create("feed-external", source="external", actor=None)
        ids = {s["id"] for s in await sm.list_conversation_sessions()}
        assert {"feed-workflow", "feed-external"} <= ids

    async def test_feed_is_unbounded_by_default(self, sm: SessionManager):
        # Regression: the old sidebar feed capped non-starred sessions at 50.
        for i in range(55):
            await sm.get_or_create(f"many-{i}", source="web", actor=None)
        feed = await sm.list_conversation_sessions()
        assert len([s for s in feed if s["id"].startswith("many-")]) == 55

    async def test_feed_page_window_ignores_system(self, sm: SessionManager):
        """The window applies AFTER system rows are excluded, so cron churn can never displace conversations."""
        for i in range(6):
            await sm.get_or_create(f"chat-{i}", source="web", actor=None)
        for i in range(30):                      # cron churn arrives afterwards
            await sm.get_or_create(f"cronrun-{i}", source="cron", actor=None)
        await sm.get_or_create("late-chat", source="web", actor=None)
        page = await sm.list_conversation_sessions(limit=5)
        assert len(page) == 5                    # 5 conversations, not 5 rows of cron
        assert all(s["source"] == "web" for s in page)
        assert "late-chat" in {s["id"] for s in page}

    async def test_feed_pages_do_not_overlap(self, sm: SessionManager):
        for i in range(12):
            await sm.get_or_create(f"page-{i:02d}", source="web", actor=None)
        first = await sm.list_conversation_sessions(limit=5, offset=0)
        second = await sm.list_conversation_sessions(limit=5, offset=5)
        rest = await sm.list_conversation_sessions(limit=5, offset=10)
        assert len(first) == len(second) == 5
        assert len(rest) == 2
        ids = [s["id"] for s in first + second + rest]
        assert len(set(ids)) == 12                      # no overlap, no gaps
        assert await sm.count_conversation_sessions() == 12

    async def test_starred_never_truncated(self, sm: SessionManager, db: Database):
        """Starred rows are off-budget: excluded from the page window and returned in full however small the page size is."""
        for i in range(8):
            await sm.get_or_create(f"star-{i}", source="web", actor=None)
            await db.update_session_fields(f"star-{i}", {"starred": 1})
        for i in range(4):
            await sm.get_or_create(f"plain-{i}", source="web", actor=None)
        assert len(await sm.list_starred_sessions()) == 8
        page = await sm.list_conversation_sessions(limit=2)
        assert len(page) == 2
        assert all(s["starred"] == 0 for s in page)     # starred don't eat the window
        assert await sm.count_conversation_sessions() == 4

    async def test_starred_system_session_is_pinned_not_hidden(
        self, sm: SessionManager, db: Database,
    ):
        """Starring a cron session pins it in the feed and drops it from the System page, so every session shows in exactly one place."""
        await sm.get_or_create("star-cron", source="cron", actor=None)
        await db.update_session_fields("star-cron", {"starred": 1})
        assert "star-cron" in {s["id"] for s in await sm.list_starred_sessions()}
        assert "star-cron" not in {s["id"] for s in await sm.list_system_sessions()}
        assert await sm.count_system_sessions() == 0

    async def test_system_and_archived_paginate(self, sm: SessionManager):
        for i in range(7):
            await sm.get_or_create(f"psys-{i}", source="cron", actor=None)
        for i in range(6):
            await sm.get_or_create(f"parch-{i}", source="web", actor=None)
            await sm.archive_session(f"parch-{i}")
        assert len(await sm.list_system_sessions(limit=3)) == 3
        assert len(await sm.list_system_sessions(limit=3, offset=6)) == 1
        assert await sm.count_system_sessions() == 7
        assert len(await sm.list_archived_sessions(limit=4)) == 4
        assert len(await sm.list_archived_sessions(limit=4, offset=4)) == 2
        assert await sm.count_archived_sessions() == 6

    async def test_list_system_only_system(self, sm: SessionManager):
        await sm.get_or_create("sys-cron", source="cron", actor=None)
        await sm.get_or_create("sys-hook", source="hook", actor=None)
        await sm.get_or_create("sys-web", source="web", actor=None)
        ids = {s["id"] for s in await sm.list_system_sessions()}
        assert {"sys-cron", "sys-hook"} <= ids
        assert "sys-web" not in ids

    async def test_count_system_sessions(self, sm: SessionManager):
        assert await sm.count_system_sessions() == 0
        await sm.get_or_create("c-cron", source="cron", actor=None)
        await sm.get_or_create("c-hook", source="hook", actor=None)
        await sm.get_or_create("c-web", source="web", actor=None)
        await sm.get_or_create("c-arch", source="cron", actor=None)
        await sm.archive_session("c-arch")
        assert await sm.count_system_sessions() == 2   # archived cron excluded

    async def test_archive_disconnects_client(self, sm: SessionManager):
        await sm.get_or_create("arch-2", actor=None)
        # Simulate a client
        sm.set_client("arch-2", MockClient())
        await sm.archive_session("arch-2")
        assert sm.get_client("arch-2") is None

    async def test_cleanup_archives_stale(self, sm: SessionManager, db: Database):
        await sm.get_or_create("cleanup-1", actor=None)
        await db.update_session_fields("cleanup-1", {"status": "idle"})
        # Force old timestamp
        await db.db.execute(
            "UPDATE sessions SET updated_at = '2020-01-01T00:00:00' WHERE id = 'cleanup-1'"
        )
        await db.db.commit()

        stats = await sm.run_cleanup(archive_after_days=30, max_sessions=1000)
        assert stats["archived_stale"] >= 1

        session = await db.get_session("cleanup-1")
        assert session["status"] == "archived"

    async def test_cleanup_archives_all_stale_sessions(self, sm: SessionManager, db: Database):
        """No session gets special treatment — all stale sessions are archived."""
        await sm.get_or_create("cleanup-any", actor=None)
        await db.update_session_fields("cleanup-any", {"status": "idle"})
        await db.db.execute(
            "UPDATE sessions SET updated_at = '2020-01-01T00:00:00' WHERE id = 'cleanup-any'"
        )
        await db.db.commit()

        await sm.run_cleanup(archive_after_days=30)
        session = await db.get_session("cleanup-any")
        assert session["status"] == "archived"

    async def _set_idle_hours_ago(self, db: Database, sid: str, hours: int):
        ts = (datetime.now(timezone.utc) - timedelta(hours=hours)).isoformat()
        await db.update_session_fields(sid, {"status": "idle"})
        await db.db.execute(
            "UPDATE sessions SET updated_at = ? WHERE id = ?", (ts, sid),
        )
        await db.db.commit()

    async def test_cleanup_hours_disabled_leaves_interactive_untouched(
        self, sm: SessionManager, db: Database,
    ):
        """Default (interactive_archive_after_hours=0) must NOT close idle interactive sessions."""
        await sm.get_or_create("idle-web", source="web", actor=None)
        await self._set_idle_hours_ago(db, "idle-web", hours=5)

        stats = await sm.run_cleanup(archive_after_days=30, interactive_archive_after_hours=0)

        assert stats["archived_interactive"] == 0
        assert (await db.get_session("idle-web"))["status"] == "idle"

    async def test_cleanup_hours_enabled_archives_idle_interactive(
        self, sm: SessionManager, db: Database,
    ):
        await sm.get_or_create("idle-web2", source="web", actor=None)
        await self._set_idle_hours_ago(db, "idle-web2", hours=5)

        stats = await sm.run_cleanup(archive_after_days=30, interactive_archive_after_hours=1)

        assert stats["archived_interactive"] >= 1
        assert (await db.get_session("idle-web2"))["status"] == "archived"

    async def test_cleanup_hours_excludes_cron_sessions(
        self, sm: SessionManager, db: Database,
    ):
        """Cron sessions are never subject to the short interactive cutoff."""
        await sm.get_or_create("idle-cron", source="cron", actor=None)
        await self._set_idle_hours_ago(db, "idle-cron", hours=5)

        await sm.run_cleanup(archive_after_days=30, interactive_archive_after_hours=1)

        assert (await db.get_session("idle-cron"))["status"] == "idle"

    async def test_starred_exempt_from_interactive_cutoff(
        self, sm: SessionManager, db: Database,
    ):
        """A starred interactive session survives the short idle cutoff."""
        await sm.get_or_create("idle-star", source="web", actor=None)
        await self._set_idle_hours_ago(db, "idle-star", hours=5)
        await sm.set_starred("idle-star", True)

        stats = await sm.run_cleanup(
            archive_after_days=30, interactive_archive_after_hours=1,
        )

        assert stats["archived_interactive"] == 0
        assert (await db.get_session("idle-star"))["status"] == "idle"

    async def test_starred_exempt_from_stale_backstop(
        self, sm: SessionManager, db: Database,
    ):
        """A starred session survives the long age backstop."""
        await sm.get_or_create("stale-star", actor=None)
        await db.update_session_fields(
            "stale-star", {"status": "idle", "starred": 1},
        )
        await db.db.execute(
            "UPDATE sessions SET updated_at = '2020-01-01T00:00:00' WHERE id = 'stale-star'"
        )
        await db.db.commit()

        await sm.run_cleanup(archive_after_days=30, max_sessions=1000)

        assert (await db.get_session("stale-star"))["status"] == "idle"

    async def test_starred_off_budget_no_eviction_when_only_starred(
        self, sm: SessionManager, db: Database,
    ):
        """Starred sessions are off-budget: a population of only starred
        sessions over the cap triggers no overflow eviction at all."""
        for i in range(3):
            sid = f"star-{i}"
            await sm.get_or_create(sid, actor=None)
            await db.update_session_fields(sid, {"status": "idle", "starred": 1})

        stats = await sm.run_cleanup(archive_after_days=30, max_sessions=1)

        assert stats["archived_overflow"] == 0
        for i in range(3):
            assert (await db.get_session(f"star-{i}"))["status"] == "idle"

    async def test_overflow_bounds_unstarred_and_ignores_starred(
        self, sm: SessionManager, db: Database,
    ):
        """The cap governs only non-starred sessions: starred are off-budget
        and untouched, while unstarred are evicted down to the limit."""
        for i in range(2):
            sid = f"kept-star-{i}"
            await sm.get_or_create(sid, actor=None)
            await db.update_session_fields(sid, {"status": "idle", "starred": 1})
        for i in range(3):
            sid = f"disposable-{i}"
            await sm.get_or_create(sid, actor=None)
            await db.update_session_fields(sid, {"status": "idle"})

        await sm.run_cleanup(archive_after_days=30, max_sessions=1)

        # Both starred survive (off-budget, non-evictable).
        for i in range(2):
            assert (await db.get_session(f"kept-star-{i}"))["status"] == "idle"
        # Unstarred are bounded to the cap regardless of the starred count.
        live_unstarred = [
            s for s in await db.list_sessions(include_archived=False)
            if not s.get("starred")
        ]
        assert len(live_unstarred) == 1

    async def test_overflow_counts_job_runs_and_conversations_separately(
        self, sm: SessionManager, db: Database,
    ):
        """The cap counts the runs of jobs and the conversations each by
        themselves. The conversations here are older than every run, and
        they stay: only the runs are over the cap, and they lose their own
        oldest."""
        ages = iter(f"2026-01-{day:02d}T00:00:00+00:00" for day in range(1, 10))
        for sid, source in [
            ("talk-0", "slack"), ("talk-1", "web"),
            ("run-0", "cron"), ("run-1", "hook"), ("run-2", "cron"), ("run-3", "cron"),
        ]:
            await sm.get_or_create(sid, source=source, actor=None)
            await db.update_session_fields(sid, {"status": "idle", "updated_at": next(ages)})

        stats = await sm.run_cleanup(archive_after_days=100000, max_sessions=2)

        assert stats["archived_overflow"] == 2
        statuses = {sid: (await db.get_session(sid))["status"] for sid in (
            "talk-0", "talk-1", "run-0", "run-1", "run-2", "run-3",
        )}
        assert statuses == {
            "talk-0": "idle", "talk-1": "idle",
            "run-0": "archived", "run-1": "archived", "run-2": "idle", "run-3": "idle",
        }

    async def test_overflow_cuts_conversations_by_their_own_count(
        self, sm: SessionManager, db: Database,
    ):
        """Conversations over the cap lose their oldest, whatever the number
        of job runs is."""
        ages = iter(f"2026-01-{day:02d}T00:00:00+00:00" for day in range(1, 10))
        for sid, source in [("run-0", "cron"), ("talk-0", "web"), ("talk-1", "slack"), ("talk-2", "web")]:
            await sm.get_or_create(sid, source=source, actor=None)
            await db.update_session_fields(sid, {"status": "idle", "updated_at": next(ages)})

        stats = await sm.run_cleanup(archive_after_days=100000, max_sessions=2)

        assert stats["archived_overflow"] == 1
        assert (await db.get_session("talk-0"))["status"] == "archived"
        assert [(await db.get_session(sid))["status"] for sid in ("run-0", "talk-1", "talk-2")] == ["idle"] * 3

    async def test_set_and_toggle_starred(self, sm: SessionManager, db: Database):
        await sm.get_or_create("star-me", actor=None)
        assert await sm.set_starred("star-me", True) is True
        assert (await db.get_session("star-me"))["starred"] == 1
        assert await sm.toggle_starred("star-me") is False
        assert (await db.get_session("star-me"))["starred"] == 0

    async def test_set_starred_not_found(self, sm: SessionManager):
        with pytest.raises(ValueError):
            await sm.set_starred("nonexistent", True)


@pytest.mark.asyncio
class TestOrphanRecovery:
    """Test orphan session recovery on startup."""

    async def test_recover_active_with_sdk_id(self, sm: SessionManager, db: Database):
        await db.create_session("orphan-1", status="active", actor=None)
        await db.update_session_fields("orphan-1", {
            "status": "active", "sdk_session_id": "sdk-orphan",
        })
        count = await sm.recover_orphaned_sessions()
        assert count >= 1
        session = await db.get_session("orphan-1")
        assert session["status"] == "idle"

    async def test_recover_active_without_sdk_id(self, sm: SessionManager, db: Database):
        await db.create_session("orphan-2", status="active", actor=None)
        await db.update_session_fields("orphan-2", {"status": "active"})
        count = await sm.recover_orphaned_sessions()
        assert count >= 1
        session = await db.get_session("orphan-2")
        assert session["status"] == "stopped"

    async def test_recover_skips_live_clients(self, sm: SessionManager, db: Database):
        await db.create_session("orphan-3", status="active", actor=None)
        await db.update_session_fields("orphan-3", {"status": "active"})
        # Simulate a live client
        sm.set_client("orphan-3", MockClient())
        count = await sm.recover_orphaned_sessions()
        session = await db.get_session("orphan-3")
        # Should still be active since client is "live"
        assert session["status"] == "active"
        # Clean up
        sm.remove_client("orphan-3")


@pytest.mark.asyncio
class TestListing:
    """Test session listing."""

    async def test_list_sessions(self, sm: SessionManager, db: Database):
        await sm.get_or_create("list-1", title="Alpha", actor=None)
        await sm.get_or_create("list-2", title="Beta", actor=None)
        sessions = await sm.list_sessions()
        ids = [s["id"] for s in sessions]
        assert "list-1" in ids
        assert "list-2" in ids

    async def test_list_excludes_archived(self, sm: SessionManager, db: Database):
        await sm.get_or_create("list-arch", actor=None)
        await sm.archive_session("list-arch")
        sessions = await sm.list_sessions(include_archived=False)
        ids = [s["id"] for s in sessions]
        assert "list-arch" not in ids

    async def test_list_includes_archived(self, sm: SessionManager, db: Database):
        await sm.get_or_create("list-arch2", actor=None)
        await sm.archive_session("list-arch2")
        sessions = await sm.list_sessions(include_archived=True)
        ids = [s["id"] for s in sessions]
        assert "list-arch2" in ids


@pytest.mark.asyncio
class TestMemorizeCallback:
    """Test that memorize callback is invoked during archive and orphan recovery."""

    async def test_archive_calls_memorize(self, sm: SessionManager, db: Database):
        memorized = []

        async def mock_memorize(sid: str):
            memorized.append(sid)

        sm._on_memorize = mock_memorize
        await sm.get_or_create("memo-arch", actor=None)
        await sm.archive_session("memo-arch")
        assert "memo-arch" in memorized

    async def test_orphan_recovery_memorizes_non_resumable(self, sm: SessionManager, db: Database):
        memorized = []

        async def mock_memorize(sid: str):
            memorized.append(sid)

        sm._on_memorize = mock_memorize
        # Create an active session without sdk_session_id (non-resumable)
        await db.create_session("memo-orphan", status="active", actor=None)
        await db.update_session_fields("memo-orphan", {"status": "active"})
        await sm.recover_orphaned_sessions()
        assert "memo-orphan" in memorized

    async def test_orphan_recovery_skips_memorize_for_resumable(self, sm: SessionManager, db: Database):
        memorized = []

        async def mock_memorize(sid: str):
            memorized.append(sid)

        sm._on_memorize = mock_memorize
        # Create an active session WITH sdk_session_id (resumable)
        await db.create_session("memo-resumable", status="active", actor=None)
        await db.update_session_fields("memo-resumable", {
            "status": "active", "sdk_session_id": "sdk-123",
        })
        await sm.recover_orphaned_sessions()
        # Resumable sessions should NOT be memorized (they can be resumed)
        assert "memo-resumable" not in memorized

    async def test_no_callback_doesnt_crash(self, sm: SessionManager, db: Database):
        """Archive should work even without a memorize callback."""
        sm._on_memorize = None
        await sm.get_or_create("memo-none", actor=None)
        await sm.archive_session("memo-none")
        session = await db.get_session("memo-none")
        assert session["status"] == "archived"


@pytest.mark.asyncio
class TestRegisterTaskRaceCondition:
    """Regression test: register_task must not cause is_running race."""

    async def test_no_race_between_register_and_run(self, sm: SessionManager):
        """Simulates the server.py pattern:
        1. task = create_task(engine.run(...))
        2. engine.register_task(session_id, task)
        3. engine.run() executes and checks is_running()

        register_task must NOT mark the session as running, otherwise
        run() will see it as "already running" and raise RuntimeError.
        """
        call_log = []

        async def fake_run():
            # This simulates what engine.run() does first
            if sm.is_running("race-test"):
                call_log.append("RACE_BUG")
                raise RuntimeError("Session is already running")
            sm.mark_running("race-test")
            call_log.append("run_started")
            await asyncio.sleep(0.01)
            sm.mark_not_running("race-test")
            call_log.append("run_finished")

        task = asyncio.create_task(fake_run())
        sm.register_task("race-test", task)
        await task
        assert "RACE_BUG" not in call_log
        assert "run_started" in call_log
        assert "run_finished" in call_log


@pytest.mark.asyncio
class TestUnarchiveRoute:
    """HTTP contract for POST /api/sessions/{id}/unarchive."""

    @pytest_asyncio.fixture
    async def setup(self, db: Database, bypass_auth):
        from types import SimpleNamespace

        from fastapi import FastAPI
        from fastapi.testclient import TestClient

        import nerve.config as cfg_mod
        from nerve.config import NerveConfig
        from nerve.gateway.routes._deps import init_deps
        from nerve.gateway.routes.sessions import router as sessions_router

        cfg = NerveConfig()
        cfg_mod._config = cfg
        # The routes record the signed-in actor on session events.
        await ensure_actor_row(db, TEST_ACTOR)

        sm = SessionManager(db)
        engine = SimpleNamespace(
            config=cfg, sessions=sm,
            # _decorate asks the engine for live background work per row.
            has_live_background_tasks=lambda sid: False,
        )
        init_deps(engine=engine, db=db)  # type: ignore[arg-type]

        app = FastAPI()
        app.include_router(sessions_router)
        bypass_auth(app)  # these routes are not about auth
        yield SimpleNamespace(client=TestClient(app), db=db, sm=sm, cfg=cfg)

        cfg_mod._config = None

    async def test_unarchive_nonexistent_returns_404(self, setup):
        resp = setup.client.post("/api/sessions/does-not-exist/unarchive")
        assert resp.status_code == 404

    async def test_star_archived_restores_via_shared_path(self, setup):
        await setup.sm.get_or_create("star-arch", actor=None)
        await setup.sm.archive_session("star-arch")
        resp = setup.client.patch("/api/sessions/star-arch", json={"starred": True})
        assert resp.status_code == 200
        session = await setup.db.get_session("star-arch")
        assert session["status"] == "idle"
        assert session["starred"] == 1
        assert session["archived_at"] is None
        events = await setup.db.get_session_events("star-arch")
        assert any(e["event_type"] == "unarchived" for e in events)


@pytest.mark.asyncio
class TestArchiveCascade:
    """Archiving a session cascades to its whole descendant subtree."""

    async def _tree(self, db: Database):
        """Build root -> {a -> a1, b} (a1 is a grandchild)."""
        await db.create_session("root", source="web", actor=None)
        await db.create_session("a", source="web", parent_session_id="root", actor=None)
        await db.create_session("b", source="web", parent_session_id="root", actor=None)
        await db.create_session("a1", source="web", parent_session_id="a", actor=None)

    async def _status(self, db: Database, sid: str) -> str:
        return (await db.get_session(sid))["status"]

    async def test_multilevel_tree_archived_wholesale(
        self, sm: SessionManager, db: Database,
    ):
        await self._tree(db)
        result = await sm.archive_session_cascade("root")

        # Every node in the subtree is archived.
        for sid in ("root", "a", "b", "a1"):
            assert await self._status(db, sid) == SessionStatus.ARCHIVED.value
        assert set(result["archived"]) == {"root", "a", "b", "a1"}
        assert result["skipped"] == []

    async def test_bottom_up_order_children_before_parents(
        self, sm: SessionManager, db: Database,
    ):
        await self._tree(db)
        result = await sm.archive_session_cascade("root")
        order = result["archived"]
        # Deepest descendants archived before their ancestors; target last.
        assert order.index("a1") < order.index("a")
        assert order.index("a") < order.index("root")
        assert order.index("b") < order.index("root")
        assert order[-1] == "root"

    async def test_partial_failure_no_orphaned_archived_parent(
        self, sm: SessionManager, db: Database,
    ):
        """A running grandchild blocks itself AND its un-archived ancestors,
        while the fully-archivable sibling subtree still completes."""
        await self._tree(db)
        sm.mark_running("a1")  # deepest node cannot be archived

        result = await sm.archive_session_cascade("root")

        # a1 running -> skipped; its ancestors a and root left active (no orphan).
        assert await self._status(db, "a1") != SessionStatus.ARCHIVED.value
        assert await self._status(db, "a") != SessionStatus.ARCHIVED.value
        assert await self._status(db, "root") != SessionStatus.ARCHIVED.value
        # Sibling subtree b has no blocked descendant -> still archived.
        assert await self._status(db, "b") == SessionStatus.ARCHIVED.value

        assert "b" in result["archived"]
        assert {"root", "a", "a1"}.isdisjoint(result["archived"])
        skipped_ids = {s["id"] for s in result["skipped"]}
        assert {"root", "a", "a1"} == skipped_ids
        # No archived session retains an active (non-archived) descendant.
        for sid in result["archived"]:
            for child in await db.list_child_sessions(sid):
                assert child["status"] == SessionStatus.ARCHIVED.value

    async def test_cycle_guard_terminates(self, sm: SessionManager, db: Database):
        """A malformed parent cycle must not hang the descendant walk.

        The seen-set guarantees termination; every node is accounted for in
        the structured result (archived or skipped), and the call returns.
        """
        await db.create_session("c1", source="web", actor=None)
        await db.create_session("c2", source="web", parent_session_id="c1", actor=None)
        # Force a cycle: c1's parent points back at its own child c2.
        await db.update_session_fields("c1", {"parent_session_id": "c2"})

        result = await asyncio.wait_for(sm.archive_session_cascade("c1"), timeout=5)
        accounted = set(result["archived"]) | {s["id"] for s in result["skipped"]}
        assert {"c1", "c2"} == accounted


class MockClient:
    """Mock SDK client for testing."""

    def __init__(self):
        self.disconnected = False

    async def disconnect(self):
        self.disconnected = True

    async def interrupt(self):
        pass

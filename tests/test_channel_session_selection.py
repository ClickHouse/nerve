"""The persisted channel choice and its routing revision move together."""

import asyncio
import sqlite3
from types import SimpleNamespace

import pytest

from nerve.agent.sessions import SessionManager
from nerve.channels.router import ChannelRouter, SessionSelection

_CHANNEL = "telegram:123"
_OLD = "original"
_NEW = "selected"
_IDLE_AT = "2020-01-01T00:00:00+00:00"


async def _router(db):
    sessions = SessionManager(db)
    await sessions.get_or_create(_OLD, source="telegram", actor=None)
    await sessions.get_or_create(_NEW, source="telegram", actor=None)
    await db.update_session_fields(_NEW, {"last_activity_at": _IDLE_AT})
    router = ChannelRouter(SimpleNamespace(sessions=sessions))
    await router.switch_session(_CHANNEL, _OLD)
    assert await router.capture_session_selection(_CHANNEL) == SessionSelection(_OLD, 1)
    return router


@pytest.mark.asyncio
async def test_failed_session_update_rolls_back_channel_selection(db):
    router = await _router(db)
    await db.db.execute("""
        CREATE TRIGGER fail_activity BEFORE UPDATE OF last_activity_at ON sessions
        WHEN NEW.id = 'selected'
        BEGIN SELECT RAISE(ABORT, 'activity write failed'); END
    """)
    await db.db.commit()

    with pytest.raises(sqlite3.IntegrityError, match="activity write failed"):
        await router.switch_session(_CHANNEL, _NEW)

    assert await router.get_last_session(_CHANNEL) == _OLD
    assert await router.capture_session_selection(_CHANNEL) == SessionSelection(_OLD, 1)
    assert (await db.get_session(_NEW))["last_activity_at"] == _IDLE_AT


@pytest.mark.asyncio
@pytest.mark.parametrize("commit_fails", [False, True])
async def test_cancelled_switch_waits_for_the_commit_and_selection_revision(db, monkeypatch, commit_fails):
    router = await _router(db)
    before = await db.get_session(_NEW)
    committing = asyncio.Event()
    release = asyncio.Event()
    capturing = asyncio.Event()
    commit = db.db.commit

    async def pause_commit():
        committing.set()
        await release.wait()
        if commit_fails:
            raise sqlite3.OperationalError("commit failed")
        await commit()

    async def capture():
        capturing.set()
        return await router.capture_session_selection(_CHANNEL)

    monkeypatch.setattr(db.db, "commit", pause_commit)
    switching = asyncio.create_task(router.switch_session(_CHANNEL, _NEW))
    snapshot = None
    try:
        await asyncio.wait_for(committing.wait(), 5)
        switching.cancel()
        await asyncio.sleep(0)
        switching.cancel()
        snapshot = asyncio.create_task(capture())
        await asyncio.wait_for(capturing.wait(), 5)
        assert not switching.done()
        assert not snapshot.done()
    finally:
        release.set()
        await asyncio.gather(switching, return_exceptions=True)
        if snapshot is not None:
            await asyncio.gather(snapshot, return_exceptions=True)

    assert switching.cancelled()
    expected = SessionSelection(_OLD, 1) if commit_fails else SessionSelection(_NEW, 2)
    assert snapshot.result() == expected
    assert await router.get_last_session(_CHANNEL) == expected.session_id
    after = await db.get_session(_NEW)
    assert after["updated_at"] == before["updated_at"]
    if commit_fails:
        assert after["last_activity_at"] == _IDLE_AT
    else:
        assert after["last_activity_at"] > _IDLE_AT

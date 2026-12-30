"""A deleted session reaches the channels before its rows go.

A delete has no ``SessionManager`` hook like an archive's ``_on_archived``:
the delete route calls ``AgentEngine.session_ending(…, SESSION_DELETED)``
itself, before ``delete_session`` removes the session and its channel
bindings. Telegram auto topics close a deleted session's topic from that call
(their side is in test_telegram_auto_topics.py).
"""

from __future__ import annotations

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from nerve.agent.engine import AgentEngine
from nerve.channels.base import BaseChannel, ChannelCapability
from nerve.channels.session_events import SESSION_DELETED
from nerve.config import NerveConfig

SID = "web00001"
KEY = "telegram:4242:501"


class _Recorder(BaseChannel):
    """Records each session_ending call with what the DB still held then."""

    def __init__(self, db) -> None:
        self._db = db
        self.endings: list[tuple[str, str, bool, list[str]]] = []

    @property
    def name(self) -> str:
        return "recorder"

    @property
    def capabilities(self) -> ChannelCapability:
        return ChannelCapability.SEND_TEXT

    async def start(self) -> None:
        pass

    async def stop(self) -> None:
        pass

    async def send(self, message) -> None:
        return None

    async def on_session_ending(self, session_id: str, reason: str) -> None:
        row = await self._db.get_session(session_id)
        keys = await self._db.get_channel_keys_for_session(session_id)
        self.endings.append((session_id, reason, row is not None, keys))


def _app(engine: AgentEngine, db, bypass_auth) -> TestClient:
    from nerve.gateway.auth import require_auth
    from nerve.gateway.routes._deps import init_deps
    from nerve.gateway.routes.sessions import router as sessions_router

    init_deps(engine=engine, db=db)
    app = FastAPI()
    app.include_router(sessions_router)
    bypass_auth(app)
    app.dependency_overrides[require_auth] = lambda: db.system_actor
    return TestClient(app)


@pytest.mark.asyncio
async def test_a_delete_tells_the_channels_while_the_rows_are_there(db, tmp_path, bypass_auth):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    cfg = NerveConfig.from_dict({"workspace": str(workspace), "agent": {"backend": "claude"}})
    engine = AgentEngine(cfg, db)
    await engine.sessions.get_or_create(SID, source="web", actor=None)
    await db.set_channel_session(KEY, SID)
    recorder = _Recorder(db)
    engine.router.register(recorder)

    client = _app(engine, db, bypass_auth)
    assert client.delete(f"/api/sessions/{SID}").json() == {"deleted": True}

    # Once, as a delete, with the session and its topic binding still there.
    assert recorder.endings == [(SID, SESSION_DELETED, True, [KEY])]
    assert await db.get_session(SID) is None
    assert await db.get_channel_keys_for_session(SID) == []

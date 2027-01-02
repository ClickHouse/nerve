"""The refusals of a chat route that come from the application and not from the
route: a closed session, the sign-in, and a body that is not valid. The check
in conftest.py compares each answer with its model."""

from __future__ import annotations

from types import SimpleNamespace

import httpx
import pytest
import pytest_asyncio

from nerve.agent.engine import AgentEngine, SessionClosedError
from nerve.config import NerveConfig
from nerve.gateway.auth import NO_SECRET_DETAIL, require_auth
from nerve.gateway.routes import _deps as deps_module
from nerve.gateway.server import create_app

SID = "s-refused"


@pytest_asyncio.fixture
async def api(db, tmp_path, monkeypatch):
    engine = AgentEngine(NerveConfig.from_dict({"workspace": str(tmp_path)}), db)
    monkeypatch.setattr(deps_module, "_deps", deps_module.RouteDeps(engine=engine, db=db))
    await engine.sessions.get_or_create(SID, source="web", backend="claude", actor=None)
    await db.update_session_fields(SID, {"sdk_session_id": "native-1"})
    app = create_app()
    app.dependency_overrides[require_auth] = lambda: db.system_actor
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://nerve-test",
    ) as client:
        yield SimpleNamespace(app=app, client=client, engine=engine)


@pytest.mark.asyncio
@pytest.mark.parametrize("reason", ["archived", "deleted"])
async def test_compact_in_a_session_that_closes(api, reason):
    with api.engine.sessions.closing(SID, reason):
        response = await api.client.post(f"/api/sessions/{SID}/compact")
    assert response.status_code == 409
    assert response.json() == {"detail": str(SessionClosedError(reason)), "reason": reason}


@pytest.mark.asyncio
@pytest.mark.parametrize("path, body", [
    ("compact", None), ("side-question", {"question": "Its name?"}),
])
async def test_no_signing_secret(api, path, body):
    api.app.dependency_overrides.clear()
    response = await api.client.post(f"/api/sessions/{SID}/{path}", json=body)
    assert response.status_code == 503
    assert response.json() == {"detail": NO_SECRET_DETAIL}


@pytest.mark.asyncio
@pytest.mark.parametrize("body", ["{", '["turn"]'])
async def test_stop_with_a_body_that_is_not_an_object(api, body):
    response = await api.client.post(
        f"/api/sessions/{SID}/stop", content=body, headers={"Content-Type": "application/json"},
    )
    assert response.status_code == 422
    assert [fault["loc"][0] for fault in response.json()["detail"]] == ["body"]

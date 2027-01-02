"""The list of the artifacts that the agent published (``published_artifacts``).

The tests publish through the handler of the tool and through the route, with
the fake of the platform.
"""

from __future__ import annotations

import asyncio

import httpx
import pytest
import pytest_asyncio

import nerve.artifacts.publish as publish_mod
from nerve.agent.tools.handlers.artifacts import PUBLISH_ARTIFACT_SPEC
from nerve.agent.tools.registry import ToolContext
from nerve.db.migrations import v089_published_artifacts
from nerve.gateway.routes import _deps as deps_module
from tests.test_artifact_publish import TestTheRoute as PublishRoute
from tests.test_artifact_publish import rig  # noqa: F401 - fixture

UNKNOWN = "7d1c2b3a-4e5f-4a6b-8c7d-9e0f1a2b3c4d"


class Agent:
    def __init__(self, rig, db, http) -> None:  # noqa: F811
        self.rig, self.db, self.http = rig, db, http

    async def tool(self, path: str, title: str = "Q3 review", **args) -> dict:
        """A publish of the agent in the session ``s1``."""
        engine = deps_module.get_deps().engine
        result = await PUBLISH_ARTIFACT_SPEC.handler(
            ToolContext(session_id="s1", workspace=self.rig.workspace, db=self.db, engine=engine, config=engine.config),
            {"path": path, "title": title, **args},
        )
        return result.structured

    async def button(self, path: str, title: str = "Q3 review", **body) -> httpx.Response:
        return await self.http.post("/api/artifacts/publish", json={"path": path, "title": title, **body})

    async def list(self, **params) -> list[dict]:
        response = await self.http.get("/api/artifacts", params=params)
        assert response.status_code == 200, response.text
        return response.json()["artifacts"]

    async def versions(self, **params) -> list[tuple[str, int]]:
        return [(a["path"], a["version"]) for a in await self.list(**params)]


@pytest_asyncio.fixture
async def agent(rig, db, monkeypatch):  # noqa: F811
    rig.deck()
    rig.write("report.md", "# Report")
    app = PublishRoute.app(rig, monkeypatch, db=db)
    # Each publish closes its client.
    monkeypatch.setattr(publish_mod, "upload_client", lambda: httpx.AsyncClient(
        transport=httpx.MockTransport(rig.store), follow_redirects=False,
    ))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://nerve-test") as http:
        yield Agent(rig, db, http)


@pytest.mark.asyncio
async def test_the_tool_and_the_button_write_the_list(agent):
    deck = await agent.tool("./deck/", "Deck")
    report = (await agent.button(str(agent.rig.workspace / "report.md"), "Report")).json()

    newest, first = await agent.list()
    assert first.pop("published_at") < newest.pop("published_at")
    same = ("artifact_id", "title", "version", "viewer_url", "expires_at")
    assert first == {"path": "deck", "session_id": "s1", **{key: deck[key] for key in same}}
    assert newest == {"path": "report.md", "session_id": None, **{key: report[key] for key in same}}


@pytest.mark.asyncio
async def test_a_new_version_is_the_same_artifact_at_its_new_path(agent):
    first = await agent.tool("deck")
    await agent.tool("report.md", "Report")
    response = await agent.button("report.md", "Moved", artifact_id=first["artifact_id"].upper())
    assert response.status_code == 200, response.text

    moved, _ = await agent.list()
    assert (moved["artifact_id"], moved["path"], moved["title"], moved["version"], moved["session_id"]) == (
        first["artifact_id"], "report.md", "Moved", 2, None,
    )
    assert await agent.versions(path="deck") == []
    # The artifact of the last publish is the first one.
    assert await agent.versions(path="report.md") == [("report.md", 2), ("report.md", 1)]


@pytest.mark.asyncio
async def test_the_list_of_one_path(agent):
    await agent.tool("deck/index.html")
    await agent.tool("report.md", "Report")
    workspace = agent.rig.workspace
    for path in ("deck", "deck/", "./deck", "deck/index.html", f"{workspace}/deck", f"{workspace}/deck/index.html"):
        assert await agent.versions(path=path) == [("deck/index.html", 1)], path
    for path in ("", "index.html", "deck/app.js", "../deck", "/etc/hosts", ".hidden"):
        assert await agent.versions(path=path) == [], path
    # The file can be gone.
    (workspace / "report.md").unlink()
    assert await agent.versions(path="report.md") == [("report.md", 1)]


@pytest.mark.asyncio
async def test_an_artifact_that_the_platform_does_not_know_leaves_the_list(agent):
    deck = await agent.tool("deck")
    await agent.tool("report.md", "Report")

    # The path of the bundle does not exist: the artifact stays.
    response = await agent.button("missing.md", artifact_id=deck["artifact_id"])
    assert (response.status_code, response.json()["detail"]["code"]) == (422, "not_found")
    agent.rig.platform.hooks["begin_artifact_version"] = lambda args: {"reason": "limit_version_count", "message": "m"}
    assert (await agent.button("deck", artifact_id=deck["artifact_id"])).status_code == 422
    assert len(await agent.list()) == 2

    agent.rig.platform.hooks["begin_artifact_version"] = lambda args: {"reason": "not_found", "message": "m"}
    response = await agent.button("deck", artifact_id=deck["artifact_id"].upper())
    assert (response.status_code, response.json()["detail"]["code"]) == (404, "not_found")
    assert await agent.versions() == [("report.md", 1)]


@pytest.mark.asyncio
@pytest.mark.parametrize("tool", ["get_artifact_upload_links", "complete_artifact_version"])
async def test_a_pending_version_that_is_gone_leaves_the_artifact_in_the_list(agent, tool):
    deck = await agent.tool("deck")
    agent.rig.platform.hooks[tool] = lambda args: {"reason": "not_found", "message": "m"}
    response = await agent.button("deck", artifact_id=deck["artifact_id"])
    assert (response.status_code, response.json()["detail"]["code"]) == (422, "version_not_pending")
    assert await agent.versions() == [("deck", 1)]


@pytest.mark.asyncio
async def test_the_higher_version_stays_when_an_older_publish_ends_later(agent):
    artifact_id = (await agent.tool("deck"))["artifact_id"]
    begun, newer_is_done = asyncio.Event(), asyncio.Event()

    async def hold_the_report(request):
        if b"# Report" in await request.aread():
            begun.set()
            await newer_is_done.wait()

    agent.rig.store.hook = hold_the_report
    older = asyncio.create_task(agent.tool("report.md", "Older", artifact_id=artifact_id))
    await asyncio.wait_for(begun.wait(), 10)
    newer = await agent.tool("deck", "Newer", artifact_id=artifact_id)
    newer_is_done.set()

    assert ((await older)["version"], newer["version"]) == (2, 3)
    (row,) = await agent.list()
    assert (row["version"], row["title"], row["path"]) == (3, "Newer", "deck")


@pytest.mark.asyncio
async def test_an_artifact_past_its_end_date_is_left_out(agent):
    for name, end in (("past", "2026-01-01T00:00:00Z"), ("future", "2126-01-01T00:00:00.5+01:00")):
        await agent.db.save_published_artifact(
            name, path="deck", title=name, version=1, viewer_url="https://artifacts.example.test/a",
            expires_at=end, session_id=None,
        )
    assert [a["artifact_id"] for a in await agent.list()] == ["future"]


@pytest.mark.asyncio
async def test_a_list_that_cannot_be_written_does_not_change_the_answer(agent, monkeypatch, caplog):
    async def broken(*_args, **_values):
        raise RuntimeError("the disk is full")

    deck = await agent.tool("deck")
    monkeypatch.setattr(agent.db, "save_published_artifact", broken)
    monkeypatch.setattr(agent.db, "delete_published_artifact", broken)

    response = await agent.button("deck", artifact_id=deck["artifact_id"])
    assert (response.status_code, response.json()["version"]) == (200, 2)
    assert "The list of artifacts does not have version 2" in caplog.text

    agent.rig.platform.hooks["begin_artifact_version"] = lambda args: {"reason": "not_found", "message": "m"}
    response = await agent.button("deck", artifact_id=UNKNOWN)
    assert (response.status_code, response.json()["detail"]["code"]) == (404, "not_found")
    assert f"The list of artifacts still has {UNKNOWN}" in caplog.text
    assert await agent.versions() == [("deck", 1)]


@pytest.mark.asyncio
async def test_a_row_outlives_its_session_and_the_migration_runs_again(agent):
    await agent.db.create_session("s1", source="web", actor=None)
    await agent.tool("deck")
    await agent.db.delete_session("s1")
    await v089_published_artifacts.up(agent.db.db)
    assert [a["session_id"] for a in await agent.list()] == ["s1"]

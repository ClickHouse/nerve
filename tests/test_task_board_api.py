"""HTTP tests for ``/api/tasks*`` (gateway/routes/tasks.py).

These are the first route-level tests for the task API — until the board
went in, everything under ``/api/tasks`` was covered only through the
handler layer, so the routes' own behaviour (status codes, clamping,
declaration order, the response envelopes the frontend reads) was
unverified.

Pattern follows ``TestWorkflowRunRoutes`` in test_workflow_routes.py: a
minimal FastAPI app with the real router, auth disabled via an empty
jwt_secret, and a real tool registry behind a stub engine so the routes
exercise the genuine handler path rather than a mock of it.
"""

from __future__ import annotations

import asyncio
import json
import os
import threading
from types import SimpleNamespace

import pytest
import pytest_asyncio

from nerve.db import Database
from tests.actor_rows import ensure_actor_row
from tests.conftest import TEST_ACTOR


@pytest.mark.asyncio
class TestTaskBoardRoutes:
    @pytest_asyncio.fixture
    async def setup(self, db: Database, tmp_path, bypass_auth):
        from fastapi import FastAPI
        from fastapi.testclient import TestClient

        import nerve.config as cfg_mod
        from nerve.agent.tools import build_default_registry
        from nerve.config import NerveConfig
        from nerve.gateway.routes._deps import init_deps
        from nerve.gateway.routes.tasks import router as tasks_router

        workspace = tmp_path / "ws"
        (workspace / "memory" / "tasks" / "active").mkdir(parents=True)
        (workspace / "memory" / "tasks" / "done").mkdir(parents=True)

        cfg = NerveConfig()
        cfg.workspace = workspace
        cfg_mod._config = cfg

        # build_route_tool_context() pulls collaborators off the engine; the
        # task handlers only need workspace/db/config, so the rest are None.
        engine = SimpleNamespace(
            config=cfg,
            registry=build_default_registry(),
            _memory_bridge=None,
            _xmemory_bridge=None,
            _skill_manager=None,
        )
        init_deps(engine=engine, db=db)  # type: ignore[arg-type]
        # The routes store the request's actor on task events, and the
        # foreign key needs its row.
        await ensure_actor_row(db, TEST_ACTOR)

        app = FastAPI()
        app.include_router(tasks_router)
        bypass_auth(app)  # these routes are not about auth

        yield SimpleNamespace(
            client=TestClient(app), db=db, workspace=workspace, cfg=cfg,
        )

        cfg_mod._config = None

    async def _create(self, setup, title: str, **body) -> str:
        body.setdefault("content", "body")
        body.setdefault("confirm_duplicate", True)
        resp = setup.client.post("/api/tasks", json={"title": title, **body})
        assert resp.status_code == 200, resp.text
        return resp.json()["task"]["id"]

    # ── Board envelope ───────────────────────────────────────────────────

    async def test_board_returns_a_lane_per_configured_status(self, setup):
        resp = setup.client.get("/api/tasks/board")

        assert resp.status_code == 200
        body = resp.json()
        lane_names = [lane["status"] for lane in body["lanes"]]
        assert lane_names == [s["name"] for s in body["statuses"]]
        # Lanes follow the configured display order, so the board can render
        # them without sorting.
        assert "pending" in lane_names and "done" in lane_names

    async def test_board_lane_carries_tasks_and_a_true_total(self, setup):
        for i in range(3):
            await self._create(setup, f"Board task {i}")

        body = setup.client.get("/api/tasks/board?limit=2").json()
        pending = next(l for l in body["lanes"] if l["status"] == "pending")

        assert len(pending["tasks"]) == 2, "lane should honour the page limit"
        assert pending["total"] == 3, "total must count beyond the page"

    async def test_board_orders_lanes_by_position(self, setup):
        first = await self._create(setup, "Board alpha")
        second = await self._create(setup, "Board beta")

        setup.client.post(f"/api/tasks/{second}/move", json={"before_id": first})

        body = setup.client.get("/api/tasks/board").json()
        pending = next(l for l in body["lanes"] if l["status"] == "pending")
        assert [t["id"] for t in pending["tasks"]] == [first, second]

    async def test_board_limit_is_clamped(self, setup):
        await self._create(setup, "Clamp me")
        # Out-of-range values must not reach the DB as-is.
        assert setup.client.get("/api/tasks/board?limit=99999").status_code == 200
        assert setup.client.get("/api/tasks/board?limit=0").status_code == 200

    async def test_board_tag_filter_narrows_lanes_and_totals(self, setup):
        await self._create(setup, "Tagged one", tags="backend")
        await self._create(setup, "Untagged one")

        body = setup.client.get("/api/tasks/board?tag=backend").json()
        pending = next(l for l in body["lanes"] if l["status"] == "pending")

        assert [t["title"] for t in pending["tasks"]] == ["Tagged one"]
        # The total has to respect the filter too, or the lane offers to load
        # "+N more" tasks that the filter would exclude.
        assert pending["total"] == 1

    async def test_board_route_is_not_shadowed_by_the_id_route(self, setup):
        """/board and /tags must stay declared above /{task_id}."""
        body = setup.client.get("/api/tasks/board").json()
        assert "lanes" in body, "GET /api/tasks/board resolved to the detail route"

        tags = setup.client.get("/api/tasks/tags").json()
        assert "tags" in tags, "GET /api/tasks/tags resolved to the detail route"

    # ── Board search ─────────────────────────────────────────────────────

    async def test_board_search_filters_every_lane(self, setup):
        await self._create(setup, "Fix the widget encoder")
        await self._create(setup, "Unrelated chore")

        body = setup.client.get("/api/tasks/board?q=encoder").json()
        titles = [t["title"] for lane in body["lanes"] for t in lane["tasks"]]

        assert titles == ["Fix the widget encoder"]

    async def test_board_search_reports_matching_totals(self, setup):
        await self._create(setup, "Fix the widget encoder")
        await self._create(setup, "Unrelated chore")

        body = setup.client.get("/api/tasks/board?q=encoder").json()
        pending = next(l for l in body["lanes"] if l["status"] == "pending")

        # A stale total would offer "+N more" for tasks the search excluded.
        assert pending["total"] == 1

    async def test_board_search_spans_lanes(self, setup):
        keep = await self._create(setup, "Encoder work in progress")
        setup.client.patch(f"/api/tasks/{keep}", json={"status": "in_progress"})
        await self._create(setup, "Encoder work pending")

        body = setup.client.get("/api/tasks/board?q=encoder").json()
        by_lane = {l["status"]: len(l["tasks"]) for l in body["lanes"]}

        # Search narrows lanes; it does not collapse them into one list.
        assert by_lane["pending"] == 1
        assert by_lane["in_progress"] == 1

    async def test_board_search_keeps_lane_order_not_relevance_order(self, setup):
        first = await self._create(setup, "Encoder alpha")
        second = await self._create(setup, "Encoder beta")
        # Put them in an order relevance ranking would not produce.
        setup.client.post(f"/api/tasks/{second}/move", json={"before_id": first})

        body = setup.client.get("/api/tasks/board?q=encoder").json()
        pending = next(l for l in body["lanes"] if l["status"] == "pending")

        assert [t["id"] for t in pending["tasks"]] == [first, second]

    async def test_board_search_finds_a_task_beyond_the_lane_page(self, setup):
        """Why this is server-side rather than a client-side filter.

        The board holds one page per lane, so filtering what the client
        already has would silently miss anything deeper and report no
        results for a task that exists.
        """
        for i in range(4):
            await self._create(setup, f"Filler task {i}")
        await self._create(setup, "Buried encoder task")

        body = setup.client.get("/api/tasks/board?limit=2&q=encoder").json()
        titles = [t["title"] for lane in body["lanes"] for t in lane["tasks"]]

        assert titles == ["Buried encoder task"]

    async def test_board_search_with_no_matches_returns_empty_lanes(self, setup):
        await self._create(setup, "Something else entirely")

        body = setup.client.get("/api/tasks/board?q=nonexistentterm").json()

        # Lanes still present, just empty — the client needs the columns to
        # render its "no matches" state in the right shape.
        assert body["lanes"]
        assert all(len(l["tasks"]) == 0 for l in body["lanes"])

    async def test_board_search_combines_with_a_tag_filter(self, setup):
        await self._create(setup, "Encoder backend work", tags="backend")
        await self._create(setup, "Encoder frontend work", tags="frontend")

        body = setup.client.get("/api/tasks/board?q=encoder&tag=backend").json()
        titles = [t["title"] for lane in body["lanes"] for t in lane["tasks"]]

        assert titles == ["Encoder backend work"]

    # ── Tag facets ───────────────────────────────────────────────────────

    async def test_tags_endpoint_counts_and_ranks(self, setup):
        await self._create(setup, "Tag task one", tags="backend,ui")
        await self._create(setup, "Tag task two", tags="backend")

        tags = setup.client.get("/api/tasks/tags").json()["tags"]

        assert tags[0] == {"name": "backend", "count": 2}
        assert {"name": "ui", "count": 1} in tags

    async def test_tags_endpoint_excludes_done_by_default(self, setup):
        task_id = await self._create(setup, "Finish me", tags="ephemeral")
        setup.client.patch(f"/api/tasks/{task_id}", json={"status": "done"})

        assert setup.client.get("/api/tasks/tags").json()["tags"] == []
        included = setup.client.get("/api/tasks/tags?include_done=true").json()["tags"]
        assert included == [{"name": "ephemeral", "count": 1}]

    # ── Move ─────────────────────────────────────────────────────────────

    async def test_move_returns_the_full_updated_row(self, setup):
        task_id = await self._create(setup, "Move me")

        resp = setup.client.post(
            f"/api/tasks/{task_id}/move", json={"status": "in_progress"},
        )

        assert resp.status_code == 200
        task = resp.json()["task"]
        # The client reconciles its optimistic update against this, so it
        # needs the whole row — not {"moved": true}.
        assert task["id"] == task_id
        assert task["status"] == "in_progress"
        assert "position" in task

    async def test_move_reorders_within_a_lane(self, setup):
        top = await self._create(setup, "Order top")
        bottom = await self._create(setup, "Order bottom")

        setup.client.post(f"/api/tasks/{top}/move", json={"before_id": bottom})

        listing = setup.client.get("/api/tasks?sort=position").json()["tasks"]
        assert [t["id"] for t in listing] == [bottom, top]

    async def test_move_out_of_done_moves_the_file_back(self, setup):
        """The drag-out-of-Done path, end to end through HTTP."""
        task_id = await self._create(setup, "Round trip")
        setup.client.patch(f"/api/tasks/{task_id}", json={"status": "done"})
        done_dir = setup.workspace / "memory" / "tasks" / "done"
        assert (done_dir / f"{task_id}.md").exists()

        resp = setup.client.post(
            f"/api/tasks/{task_id}/move", json={"status": "pending"},
        )

        assert resp.status_code == 200
        active_dir = setup.workspace / "memory" / "tasks" / "active"
        assert (active_dir / f"{task_id}.md").exists()
        assert not (done_dir / f"{task_id}.md").exists()

    async def test_move_rejects_an_unknown_status(self, setup):
        task_id = await self._create(setup, "Bad lane")

        resp = setup.client.post(
            f"/api/tasks/{task_id}/move", json={"status": "not_a_status"},
        )

        assert resp.status_code == 422
        assert (await setup.db.get_task(task_id))["status"] == "pending"

    async def test_move_on_a_missing_task_is_404(self, setup):
        resp = setup.client.post("/api/tasks/nope/move", json={"status": "pending"})
        assert resp.status_code == 404

    # ── History ──────────────────────────────────────────────────────────

    async def test_events_endpoint_returns_the_transition_history(self, setup):
        task_id = await self._create(setup, "Tracked task")
        setup.client.patch(f"/api/tasks/{task_id}", json={"status": "in_progress"})

        resp = setup.client.get(f"/api/tasks/{task_id}/events")

        assert resp.status_code == 200
        events = resp.json()["events"]
        assert [(e["from_status"], e["to_status"]) for e in events] == [
            (None, "pending"), ("pending", "in_progress"),
        ]

    async def test_events_route_is_not_shadowed_by_the_id_route(self, setup):
        task_id = await self._create(setup, "Shadow check")
        body = setup.client.get(f"/api/tasks/{task_id}/events").json()
        assert "events" in body, "resolved to the task-detail route instead"

    async def test_move_via_http_is_recorded_with_the_web_actor(self, setup):
        task_id = await self._create(setup, "Dragged task")

        setup.client.post(f"/api/tasks/{task_id}/move", json={"status": "in_progress"})

        events = setup.client.get(f"/api/tasks/{task_id}/events").json()["events"]
        assert events[-1]["to_status"] == "in_progress"
        # Distinguishes a human dragging a card from the agent moving it.
        assert events[-1]["actor"] == "web"

    async def test_reorder_within_a_lane_records_no_event(self, setup):
        first = await self._create(setup, "Reorder one")
        second = await self._create(setup, "Reorder two")

        setup.client.post(f"/api/tasks/{second}/move", json={"before_id": first})

        events = setup.client.get(f"/api/tasks/{second}/events").json()["events"]
        assert len(events) == 1, "a pure reorder is not a status change"

    async def test_board_reports_when_cards_entered_their_status(self, setup):
        task_id = await self._create(setup, "Aging card")

        body = setup.client.get("/api/tasks/board").json()

        # Drives the card aging indicator; absent means "unknown", not zero.
        assert task_id in body["status_since"]

    # ── Create ───────────────────────────────────────────────────────────

    async def test_create_returns_the_structured_task(self, setup):
        resp = setup.client.post("/api/tasks", json={
            "title": "Structured create",
            "content": "details",
            "tags": "alpha,beta",
            "confirm_duplicate": True,
        })

        assert resp.status_code == 200
        task = resp.json()["task"]
        assert task["title"] == "Structured create"
        assert task["tags"] == "alpha,beta"

    async def test_create_honours_an_initial_status(self, setup):
        resp = setup.client.post("/api/tasks", json={
            "title": "Starts in progress",
            "content": "details",
            "status": "in_progress",
            "confirm_duplicate": True,
        })

        assert resp.json()["task"]["status"] == "in_progress"

    # The duplicate guard has two strategies; these tests drive the
    # ``source_url`` one because it is an exact match. The fuzzy fallback is
    # BM25-ranked against a threshold, and BM25 is corpus-relative — on a
    # two-document test index the IDF term collapses and even an identical
    # title scores above the cutoff. Exercising the ranking itself belongs
    # with the handler tests; what matters here is the route's status code.
    async def test_duplicate_refusal_is_a_409_with_the_matches(self, setup):
        url = "https://example.invalid/issues/1"
        await self._create(setup, "Original task", source_url=url)

        resp = setup.client.post("/api/tasks", json={
            "title": "A different title, same source",
            "content": "details",
            "source_url": url,
        })

        # Previously a 200 carrying an apology in a text blob, which no
        # client could distinguish from success.
        assert resp.status_code == 409
        detail = resp.json()["detail"]
        assert detail["reason"] == "duplicate"
        assert detail["duplicates"], "the 409 must name what it collided with"
        assert detail["duplicates"][0]["title"] == "Original task"

    async def test_confirm_duplicate_overrides_the_refusal(self, setup):
        url = "https://example.invalid/issues/2"
        await self._create(setup, "Original task", source_url=url)

        resp = setup.client.post("/api/tasks", json={
            "title": "Deliberate second copy",
            "content": "details",
            "source_url": url,
            "confirm_duplicate": True,
        })

        assert resp.status_code == 200

    async def test_create_rejects_an_unknown_status_as_422(self, setup):
        """A bad field is not a collision, and must not answer like one.

        Both refusals arrive as ``created: false``, so a client that only
        reads the status code would be told to offer "create anyway" for a
        status that does not exist — a retry that cannot succeed. ``/move``
        already answers 422 for the same mistake; this keeps the two routes
        saying the same thing.
        """
        resp = setup.client.post("/api/tasks", json={
            "title": "Task in a status that does not exist",
            "content": "details",
            "status": "nope",
        })

        assert resp.status_code == 422
        detail = resp.json()["detail"]
        assert detail["reason"] == "invalid_status"
        assert "nope" in detail["message"]

    # ── Patch ────────────────────────────────────────────────────────────

    async def test_patch_returns_the_full_row(self, setup):
        task_id = await self._create(setup, "Patch me")

        resp = setup.client.patch(
            f"/api/tasks/{task_id}", json={"title": "Patched title"},
        )

        assert resp.status_code == 200
        body = resp.json()
        assert body["task"]["title"] == "Patched title"
        # Legacy keys stay for existing callers.
        assert body["task_id"] == task_id and body["updated"] is True

    async def test_patch_writes_content_before_flipping_status(self, setup):
        """Ordering guard for routes/tasks.py.

        ``done`` moves the file out of ``active/`` and unlinks the source,
        so a status flip applied before the content write would write into
        a path that is about to disappear — losing the edit.
        """
        task_id = await self._create(setup, "Content then status")

        resp = setup.client.patch(f"/api/tasks/{task_id}", json={
            "content": f"# Content then status\n\nfinal body\n",
            "status": "done",
        })

        assert resp.status_code == 200
        done_file = setup.workspace / "memory" / "tasks" / "done" / f"{task_id}.md"
        assert done_file.exists()
        assert "final body" in done_file.read_text()

    async def test_patch_can_clear_a_deadline(self, setup):
        task_id = await self._create(setup, "Dated", deadline="2026-12-01")
        assert (await setup.db.get_task(task_id))["deadline"] == "2026-12-01"

        resp = setup.client.patch(f"/api/tasks/{task_id}", json={"deadline": ""})

        assert resp.status_code == 200
        assert not (await setup.db.get_task(task_id))["deadline"]

    async def test_patch_can_clear_all_tags(self, setup):
        task_id = await self._create(setup, "Tagged", tags="alpha")

        setup.client.patch(f"/api/tasks/{task_id}", json={"tags": ""})

        assert (await setup.db.get_task(task_id))["tags"] == ""

    async def test_patch_leaves_omitted_fields_alone(self, setup):
        task_id = await self._create(
            setup, "Untouched", tags="keepme", deadline="2026-12-01",
        )

        setup.client.patch(f"/api/tasks/{task_id}", json={"note": "just a note"})

        row = await setup.db.get_task(task_id)
        assert row["tags"] == "keepme"
        assert row["deadline"] == "2026-12-01"

    async def test_patch_surfaces_an_invalid_status(self, setup):
        task_id = await self._create(setup, "Bad status")

        resp = setup.client.patch(
            f"/api/tasks/{task_id}", json={"status": "not_a_status"},
        )

        # Previously returned 200 {"updated": true} while changing nothing.
        assert resp.status_code == 400
        assert (await setup.db.get_task(task_id))["status"] == "pending"

    async def test_patch_on_a_missing_task_is_404(self, setup):
        resp = setup.client.patch("/api/tasks/nope", json={"status": "pending"})
        assert resp.status_code == 404

    async def test_patch_with_unencodable_content_keeps_the_file(self, setup):
        """The route rewrites a task file like the tool handlers do.

        A failed rewrite used to truncate the live file first and encode
        afterwards, so it left 0 bytes; see tests/test_task_file_writes.py.

        The lone surrogate goes on the wire by hand: httpx serialises ``json=``
        with ``ensure_ascii=False`` and would fail to encode it client-side, so
        the route would never see it. ``json.dumps`` escapes it to ASCII, which
        is what a real client puts in the body, and the server's ``json.loads``
        hands the route back a str it cannot encode.
        """
        task_id = await self._create(setup, "Patch unencodable")
        path = setup.workspace / "memory" / "tasks" / "active" / f"{task_id}.md"
        before = path.read_bytes()
        assert before, "harness: the seeded task file is empty"

        body = json.dumps({"content": "# Patch unencodable\n\nnew body\ud800"})

        with pytest.raises(UnicodeEncodeError):
            setup.client.patch(
                f"/api/tasks/{task_id}",
                content=body,
                headers={"content-type": "application/json"},
            )

        assert path.read_bytes() == before

    async def test_patch_keeps_the_file_when_the_write_fails_late(
        self, setup, monkeypatch,
    ):
        """The same guarantee for the route when the content is fine.

        The unencodable case above fails in the encoder, so on its own it is
        also satisfied by a writer that encodes the content and only then
        truncates the live file. This one sends ordinary content and fails the
        write at its ``os.fsync``, after the bytes have been handed to the
        filesystem, which is where a write error and a mid-write death land.
        """
        task_id = await self._create(setup, "Patch late failure")
        path = setup.workspace / "memory" / "tasks" / "active" / f"{task_id}.md"
        before = path.read_bytes()
        assert before, "harness: the seeded task file is empty"
        reached = []

        def enospc(fd):
            reached.append(fd)
            raise OSError("No space left on device")

        monkeypatch.setattr(os, "fsync", enospc)

        with pytest.raises(OSError):
            setup.client.patch(
                f"/api/tasks/{task_id}",
                json={"content": "# Patch late failure\n\nnew body\n"},
            )

        # The rewrite is the only thing on this path that syncs, so a run that
        # never got there would satisfy the assertion below for the wrong
        # reason.
        assert reached, "the write never reached os.fsync"
        assert path.read_bytes() == before

    @pytest.mark.parametrize("frontmatter", [False, True])
    async def test_patch_takes_a_backslash_as_text(self, setup, frontmatter):
        r"""``\U`` and ``\1`` in a title, a deadline or a tag are the words of a
        person, also when the file has the line already."""
        old = {"deadline": "2030-01-01", "tags": "old"} if frontmatter else {
            "source_url": "https://example.com/1",
        }
        task_id = await self._create(setup, "Clean a folder", **old)
        edit = {"title": r"Clean C:\Users\1", "deadline": r"\1 May", "tags": r"c:\users\1"}

        resp = setup.client.patch(f"/api/tasks/{task_id}", json=edit)

        assert resp.status_code == 200, resp.text
        task = setup.client.get(f"/api/tasks/{task_id}").json()
        assert {key: task[key] for key in edit} == edit
        lines = task["content"].splitlines()
        assert lines[0] == rf"# {edit['title']}"
        assert rf"**Deadline:** {edit['deadline']}" in lines
        assert rf"**Tags:** {edit['tags']}" in lines

    # ── Patch with expect_revision ───────────────────────────────────────

    @pytest.fixture
    def events(self, monkeypatch) -> list[tuple[str, str]]:
        """The ``task_updated`` broadcasts, as ``(event, task id)``."""
        from nerve.agent.streaming import broadcaster

        seen: list[tuple[str, str]] = []

        async def record(task, event, move=None):
            seen.append((event, task["id"]))

        monkeypatch.setattr(broadcaster, "broadcast_task_event", record)
        return seen

    @pytest.mark.parametrize("edit", [
        {"content": "# Renamed\n\nnew text\n"},
        {"status": "in_progress", "note": "late", "tags": "x"},
        {"status": "done"},
        {"content": "# Renamed\n\nnew text\n", "status": "done", "deadline": "2030-01-01"},
    ], ids=["content", "fields", "close", "both"])
    async def test_patch_from_an_old_revision_writes_nothing(self, setup, events, edit):
        task_id = await self._create(setup, "Edited twice")
        path = setup.workspace / "memory" / "tasks" / "active" / f"{task_id}.md"
        loaded = setup.client.get(f"/api/tasks/{task_id}").json()["revision"]
        setup.client.patch(f"/api/tasks/{task_id}", json={"note": "by somebody else"})
        row, text = await setup.db.get_task(task_id), path.read_bytes()
        history = await setup.db.list_task_events(task_id)
        events.clear()

        resp = setup.client.patch(
            f"/api/tasks/{task_id}", json={**edit, "expect_revision": loaded},
        )

        assert resp.status_code == 409
        detail = resp.json()["detail"]
        assert detail["reason"] == "revision_conflict"
        assert detail["task"] == row
        assert str(loaded) in detail["message"]
        assert await setup.db.get_task(task_id) == row
        assert path.read_bytes() == text
        assert await setup.db.list_task_events(task_id) == history
        assert events == []

    async def test_patch_from_the_current_revision_writes_everything(self, setup, events):
        task_id = await self._create(setup, "Edited once")
        loaded = setup.client.get(f"/api/tasks/{task_id}").json()["revision"]
        events.clear()

        first = setup.client.patch(f"/api/tasks/{task_id}", json={
            "content": "# Renamed\n\nnew text\n", "tags": "x", "expect_revision": loaded,
        })
        assert first.status_code == 200, first.text
        row = first.json()["task"]
        assert row == await setup.db.get_task(task_id)
        assert (row["title"], row["tags"]) == ("Renamed", "x")
        assert row["revision"] > loaded
        assert ("updated", task_id) in events

        # The answer has the revision for the next edit. A close that also
        # changes a field is two writes of one request.
        second = setup.client.patch(f"/api/tasks/{task_id}", json={
            "status": "done", "tags": "", "expect_revision": row["revision"],
        })
        assert second.status_code == 200, second.text
        row = second.json()["task"]
        assert (row["status"], row["tags"]) == ("done", "")
        done = setup.workspace / "memory" / "tasks" / "done" / f"{task_id}.md"
        assert "new text" in done.read_text()

    @pytest.mark.parametrize("fenced", [False, True])
    async def test_patch_with_an_unknown_status_writes_nothing(self, setup, fenced):
        task_id = await self._create(setup, "Typo in the status")
        loaded = setup.client.get(f"/api/tasks/{task_id}").json()

        resp = setup.client.patch(f"/api/tasks/{task_id}", json={
            "content": "# New\n", "status": "nope",
            **({"expect_revision": loaded["revision"]} if fenced else {}),
        })

        assert (resp.status_code, resp.json()) == (400, {"detail": "Unknown status: 'nope'"})
        assert setup.client.get(f"/api/tasks/{task_id}").json() == loaded

    @pytest.mark.parametrize("edit", [
        {"status": "pending"},
        {"content": "# New\n", "tags": "x"},
        {"content": "# New\n", "status": "pending"},
    ], ids=["reopen", "content", "both"])
    async def test_patch_of_a_missing_file_writes_nothing(self, setup, edit):
        task_id = await self._create(setup, "Lost its file")
        setup.client.patch(f"/api/tasks/{task_id}", json={"status": "done"})
        (setup.workspace / "memory" / "tasks" / "done" / f"{task_id}.md").unlink()
        row = await setup.db.get_task(task_id)

        resp = setup.client.patch(
            f"/api/tasks/{task_id}", json={**edit, "expect_revision": row["revision"]},
        )

        assert resp.status_code == 400
        assert ("no task file to write" in resp.json()["detail"]) == ("content" in edit)
        assert await setup.db.get_task(task_id) == row

    @pytest.mark.parametrize("value", [True, "1", 1.5])
    async def test_a_revision_is_an_integer(self, setup, value):
        task_id = await self._create(setup, "Odd revision")
        resp = setup.client.patch(
            f"/api/tasks/{task_id}", json={"note": "x", "expect_revision": value},
        )
        assert resp.status_code == 422

    @pytest.mark.parametrize("edit", [
        {"note": "new line"}, {"status": "pending", "note": "new line"},
    ], ids=["update", "reopen"])
    async def test_the_detail_has_no_new_revision_with_an_old_text(
        self, setup, monkeypatch, edit,
    ):
        """An agent's update with ``expect_revision``, and each reopen, write
        the row before the file. With a revision that is newer than the text,
        the next save would replace a change that the person did not see."""
        from nerve.agent.tools.handlers import tasks as handlers
        from nerve.gateway.routes._deps import build_route_tool_context
        from nerve.gateway.routes.tasks import get_task

        task_id = await self._create(setup, "Read during a change")
        if "status" in edit:
            setup.client.patch(f"/api/tasks/{task_id}", json={"status": "done"})
        before = await get_task(task_id)
        row_written, write_file = threading.Event(), threading.Event()

        def paused(write):
            def wait_and_write(*args):
                row_written.set()
                assert write_file.wait(5)
                write(*args)
            return wait_and_write

        for name in ("write_task_file", "move_task_file"):
            monkeypatch.setattr(handlers, name, paused(getattr(handlers, name)))
        changing = asyncio.create_task(handlers.task_update_handler(
            build_route_tool_context("web", actor=TEST_ACTOR),
            {"task_id": task_id, "expect_revision": before["revision"], **edit},
        ))
        assert await asyncio.to_thread(row_written.wait, 5)
        assert (await setup.db.get_task(task_id))["revision"] > before["revision"]

        reading = asyncio.create_task(get_task(task_id))
        await asyncio.wait({reading}, timeout=0.2)
        write_file.set()
        during = await reading
        assert not (await changing).is_error

        assert during["revision"] == before["revision"] or "new line" in during["content"]

    # ── Column order ─────────────────────────────────────────────────────

    async def test_reorder_sets_board_column_order(self, setup):
        before = [l["status"] for l in setup.client.get("/api/tasks/board").json()["lanes"]]
        target = list(reversed(before))

        resp = setup.client.post("/api/task-statuses/reorder", json={"names": target})

        assert resp.status_code == 200
        assert [s["name"] for s in resp.json()["statuses"]] == target
        # The board is what actually has to change.
        after = [l["status"] for l in setup.client.get("/api/tasks/board").json()["lanes"]]
        assert after == target

    async def test_reorder_route_is_not_captured_as_a_status_name(self, setup):
        """/reorder must stay declared above /task-statuses/{name}."""
        resp = setup.client.post("/api/task-statuses/reorder", json={"names": []})
        assert resp.status_code == 200
        assert "statuses" in resp.json()

    async def test_reorder_keeps_omitted_statuses(self, setup):
        before = [l["status"] for l in setup.client.get("/api/tasks/board").json()["lanes"]]

        resp = setup.client.post(
            "/api/task-statuses/reorder", json={"names": [before[-1]]},
        )

        names = [s["name"] for s in resp.json()["statuses"]]
        assert names[0] == before[-1]
        assert set(names) == set(before), "a status left out of the request vanished"

    # ── List ─────────────────────────────────────────────────────────────

    async def test_list_accepts_a_tag_filter(self, setup):
        await self._create(setup, "Listed tagged", tags="infra")
        await self._create(setup, "Listed plain")

        body = setup.client.get("/api/tasks?tag=infra").json()

        assert [t["title"] for t in body["tasks"]] == ["Listed tagged"]
        assert body["total"] == 1

    async def test_list_accepts_position_sort(self, setup):
        first = await self._create(setup, "Sort one")
        second = await self._create(setup, "Sort two")

        body = setup.client.get("/api/tasks?sort=position").json()

        # Newest first by default rank; an unknown sort would silently fall
        # back to deadline order, which here is the same — so assert the
        # explicit reorder instead.
        setup.client.post(f"/api/tasks/{second}/move", json={"before_id": first})
        body = setup.client.get("/api/tasks?sort=position").json()
        assert [t["id"] for t in body["tasks"]] == [first, second]

    # ── A plan in review goes with its task ──────────────────────────────

    @pytest.mark.parametrize("route", ["move", "patch"])
    async def test_closing_a_task_closes_its_plan_in_review_and_reopening_puts_it_back(
        self, setup, route,
    ):
        """The board's drag and the task page both write through
        ``task_update``, for the person who is signed in. So a card that is
        dragged into the Done lane and back is as it was: its plan waits for
        review again."""
        task_id = await self._create(setup, "Planned task")
        await setup.db.create_plan(
            plan_id="plan-routes", task_id=task_id, content="Step one.", session_id="chat-1",
        )

        def write(status: str):
            if route == "move":
                return setup.client.post(f"/api/tasks/{task_id}/move", json={"status": status})
            return setup.client.patch(f"/api/tasks/{task_id}", json={"status": status})

        closed = write("done")
        assert closed.status_code == 200, closed.text
        assert (await setup.db.get_task(task_id))["status"] == "done"
        assert (await setup.db.get_plan("plan-routes"))["status"] == "closed"

        reopened = write("pending")
        assert reopened.status_code == 200, reopened.text
        assert (await setup.db.get_task(task_id))["status"] == "pending"
        assert (await setup.db.get_plan("plan-routes"))["status"] == "pending"

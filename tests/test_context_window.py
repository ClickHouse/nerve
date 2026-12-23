"""The context window of a Claude session: how full its context gets before
the CLI compacts the conversation.

These places name a size, the first that does wins: the session's cron job
(``context_window`` in jobs.yaml, stamped into ``metadata["context_window_job"]``
at each run), the session's own pick (``metadata["context_window"]``, set at
creation or with PATCH), and ``agent.context_window``. With none the CLI decides. The engine
gives the size to the backend at each client build and rebuilds the client
when it changed between turns (deferred while agents run); the Claude backend
passes it as ``CLAUDE_CODE_AUTO_COMPACT_WINDOW``.
"""

from __future__ import annotations

import dataclasses
import json
import logging
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest
import pytest_asyncio

from nerve.agent.backends import events as ev
from nerve.agent.backends.base import BackendCapabilities
from nerve.agent.backends.claude import ClaudeBackend
from nerve.agent.context_window import (
    context_window_from_metadata,
    format_context_window,
    parse_context_window,
    requested_context_window,
    session_context_window,
)
from nerve.agent.engine import AgentEngine
from nerve.agent.sessions import SessionManager
from nerve.config import NerveConfig
from nerve.config_validate import validate_config_bundle
from nerve.cron.jobs import CronJob, load_jobs, save_jobs
from nerve.db import Database

from tests.actor_rows import ensure_actor_row
from tests.conftest import TEST_ACTOR
from tests.test_config_validate import _cfg, _jobs
from tests.test_cron import _make_cron_service, _make_job, _pers_job
from tests.test_session_effort import SID, _claude_backend, _live_agent, _spec, _StubBackend

CLI_VARIABLE = "CLAUDE_CODE_AUTO_COMPACT_WINDOW"


# --------------------------------------------------------------------------- #
#  How a size is written                                                       #
# --------------------------------------------------------------------------- #


class TestParse:
    @pytest.mark.parametrize("value, tokens", [
        ("1M", 1_000_000), ("1m", 1_000_000), ("1.5M", 1_500_000),
        ("400k", 400_000), ("400K", 400_000), (" 600000 ", 600_000),
        (600_000, 600_000), (100_000, 100_000),
    ])
    def test_sizes(self, value, tokens):
        assert parse_context_window(value) == tokens

    @pytest.mark.parametrize("value", [None, "", "  ", "auto", "Default"])
    def test_nothing_named(self, value):
        assert parse_context_window(value) is None

    @pytest.mark.parametrize("bad", [
        True, 0, 400, "400", 99_999, "1MM", "1.5", "-1M", "huge", 1.5, ["1M"],
    ])
    def test_anything_else_is_refused(self, bad):
        with pytest.raises(ValueError):
            parse_context_window(bad)

    def test_a_number_of_thousands_gets_a_hint(self):
        with pytest.raises(ValueError, match="400k"):
            parse_context_window(400)

    def test_format(self):
        assert [format_context_window(n) for n in (
            None, 1_000_000, 1_500_000, 400_000, 123_456,
        )] == ["default", "1M", "1.5M", "400k", "123456"]

    def test_reading_metadata(self):
        assert context_window_from_metadata({"context_window": 600_000}) == 600_000
        assert context_window_from_metadata('{"context_window": 600000}') == 600_000
        assert context_window_from_metadata({"context_window": "huge"}) is None
        assert context_window_from_metadata("not json") is None
        assert session_context_window({"metadata": '{"context_window": 800000}'}) == 800_000
        assert session_context_window(None) is None
        # The job's size comes before the session's pick.
        assert requested_context_window(
            {"context_window": 600_000, "context_window_job": 1_000_000},
        ) == 1_000_000
        assert requested_context_window({"context_window": 600_000}) == 600_000
        assert requested_context_window({}) is None


# --------------------------------------------------------------------------- #
#  Config and jobs.yaml                                                        #
# --------------------------------------------------------------------------- #


class TestConfig:
    def test_the_default_is_agent_context_window(self, caplog):
        def load(value):
            return NerveConfig.from_dict({"agent": {"context_window": value}}).agent

        assert NerveConfig.from_dict({}).agent.context_window_tokens() is None
        assert [load(v).context_window_tokens() for v in ("1M", 600_000, "auto", None)] == [
            1_000_000, 600_000, None, None,
        ]
        assert (load(" 1M ").context_window, load(600_000).context_window) == ("1M", "600000")
        # A value that is no size: a warning, and the CLI decides.
        with caplog.at_level(logging.WARNING):
            agent = load(400)
        assert (agent.context_window, agent.context_window_tokens()) == ("", None)
        assert "agent.context_window" in caplog.text

    def test_a_job_keeps_its_size_as_written(self, tmp_path):
        job = CronJob.from_dict(
            {"id": "x", "schedule": "1h", "prompt": "p", "context_window": 600000},
        )
        assert job.context_window == "600000"
        assert CronJob.from_dict(
            {"id": "x", "schedule": "1h", "prompt": "p"},
        ).context_window == ""
        out = tmp_path / "out.yaml"
        save_jobs([job], out)
        assert load_jobs(out)[0].context_window == "600000"

    def test_validate_reports_a_value_that_is_no_size(self, tmp_path):
        _jobs(tmp_path / "ws", [
            {"id": "big", "schedule": "1h", "prompt": "p", "context_window": "1M"},
            {"id": "typo", "schedule": "1h", "prompt": "p", "context_window": "1MM"},
        ])
        result = validate_config_bundle(_cfg(tmp_path, "agent:\n  context_window: 400\n"))
        assert not result.ok
        assert any(e.startswith("agent.context_window:") and "400k" in e for e in result.errors)
        assert any("typo" in e and "context_window" in e for e in result.errors)
        assert not any("big" in e for e in result.errors)

    def test_validate_accepts_sizes_and_no_size(self, tmp_path):
        for value in ("1M", "600000", "auto", "''"):
            result = validate_config_bundle(
                _cfg(tmp_path, f"agent:\n  context_window: {value}\n"),
            )
            assert result.ok, (value, result.errors)


# --------------------------------------------------------------------------- #
#  Claude backend: the size reaches the CLI                                    #
# --------------------------------------------------------------------------- #


class TestClaudeBackend:
    def test_the_size_is_an_environment_variable_of_the_cli(self, tmp_path):
        backend = _claude_backend(tmp_path)
        with patch.object(backend, "_build_mcp_servers", return_value={}), \
             patch.object(backend, "_build_hooks", return_value={}):
            sized = backend._build_options(
                _spec(tmp_path, "claude-opus-5-5", "medium", context_window=600_000),
            )
            plain = backend._build_options(_spec(tmp_path, "claude-opus-5-5", "medium"))
        assert sized.env[CLI_VARIABLE] == "600000"
        assert CLI_VARIABLE not in plain.env
        assert ClaudeBackend.capabilities.supports_context_window is True
        assert BackendCapabilities().supports_context_window is False


# --------------------------------------------------------------------------- #
#  Engine: which size a client is built with, and rebuilds                     #
# --------------------------------------------------------------------------- #


class _SizedBackend(_StubBackend):
    capabilities = dataclasses.replace(
        _StubBackend.capabilities, supports_context_window=True,
    )


def _engine(db: Database, tmp_path: Path, *, default=None, backend=_SizedBackend):
    workspace = tmp_path / "ws"
    workspace.mkdir(parents=True, exist_ok=True)
    cfg = NerveConfig.from_dict({
        "workspace": str(workspace),
        "agent": {"backend": "claude", "context_window": default},
    })
    engine = AgentEngine(cfg, db)
    stub = engine._backends["claude"] = backend()
    return engine, stub


async def _build(engine: AgentEngine, sid: str = SID, source: str = "web", metadata=None):
    await engine.sessions.get_or_create(
        sid, source=source, backend="claude", metadata=metadata, actor=None,
    )
    return await engine._get_or_create_client(sid, source, None)


async def _meta(db: Database, sid: str) -> dict:
    return json.loads((await db.get_session(sid))["metadata"] or "{}")


@pytest.mark.asyncio
class TestEngine:
    async def test_nothing_set_leaves_it_to_the_runtime(self, db, tmp_path):
        engine, _ = _engine(db, tmp_path)
        assert (await _build(engine)).spec.context_window is None

    async def test_the_job_then_the_pick_then_the_default(self, db, tmp_path):
        engine, _ = _engine(db, tmp_path, default="800k")
        plain = await _build(engine, "s-plain")
        other = await _build(engine, "s-other", "cron")
        picked = await _build(engine, "s-picked", metadata={"context_window": 600_000})
        cron = await _build(engine, "s-cron", "cron", {
            "context_window": 600_000, "context_window_job": 1_000_000,
        })
        assert [c.spec.context_window for c in (plain, other, picked, cron)] == [
            800_000, 800_000, 600_000, 1_000_000,
        ]

    async def test_a_changed_size_rebuilds_the_client(self, db, tmp_path):
        engine, backend = _engine(db, tmp_path)
        first = await _build(engine)
        assert await engine._get_or_create_client(SID, "web", None) is first

        await db.set_session_context_window(SID, 600_000)
        second = await engine._get_or_create_client(SID, "web", None)
        assert second is not first and second.spec.context_window == 600_000
        assert await engine._get_or_create_client(SID, "web", None) is second

        # A new default changes nothing for a chat with its own size...
        engine.config.agent.context_window = "800k"
        assert await engine._get_or_create_client(SID, "web", None) is second
        # ...and is the size of a chat without one, from its next turn.
        await db.set_session_context_window(SID, None)
        third = await engine._get_or_create_client(SID, "web", None)
        assert third is not second and third.spec.context_window == 800_000
        engine.config.agent.context_window = ""
        fourth = await engine._get_or_create_client(SID, "web", None)
        assert fourth is not third and fourth.spec.context_window is None
        assert len(backend.built) == 4

    async def test_a_switch_waits_while_agents_run(self, db, tmp_path):
        engine, backend = _engine(db, tmp_path)
        first = await _build(engine)
        rec = await _live_agent(engine)

        await db.set_session_context_window(SID, 1_000_000)
        assert await engine._get_or_create_client(SID, "web", None) is first
        assert len(backend.built) == 1 and rec.status == "running"

        await engine.agents.on_system_event(SID, ev.SystemEvent(
            "task_notification", {"task_id": rec.task_id, "status": "completed"},
        ))
        switched = await engine._get_or_create_client(SID, "web", None)
        assert switched is not first and switched.spec.context_window == 1_000_000

    async def test_the_switch_is_a_runtime_end_for_agent_records(self, db, tmp_path):
        engine, _ = _engine(db, tmp_path)
        await _build(engine)
        rec = await _live_agent(engine)
        engine.sessions.remove_client(SID, reason="context_window_switch")
        assert (rec.status, rec.end_reason) == ("interrupted", "process_ended")

    async def test_a_backend_that_takes_no_size_gets_none(self, db, tmp_path):
        engine, backend = _engine(db, tmp_path, default="1M", backend=_StubBackend)
        first = await _build(engine, metadata={"context_window": 600_000})
        assert first.spec.context_window is None
        await db.set_session_context_window(SID, 800_000)
        assert await engine._get_or_create_client(SID, "web", None) is first

    async def test_a_cron_run_stamps_the_jobs_size_on_its_session(
        self, db, tmp_path, monkeypatch,
    ):
        engine, _ = _engine(db, tmp_path)
        await ensure_actor_row(db, db.system_actor)

        async def _noop(*_args, **_kwargs):
            return None

        monkeypatch.setattr(engine, "_run_turn", _noop)
        monkeypatch.setattr(engine, "_teardown_oneshot_client", _noop)

        await engine.run_cron(
            job_id="nightly", prompt="p", run_id="r1", context_window=1_000_000,
        )
        assert (await _meta(db, "cron:nightly:r1"))["context_window_job"] == 1_000_000

        watch = "cron:watch:g1"
        await engine.run_persistent_cron(
            job_id="watch", prompt="p", session_id=watch, context_window=600_000,
        )
        assert requested_context_window(await _meta(db, watch)) == 600_000
        # The job names no size any more: its session follows.
        await engine.run_persistent_cron(job_id="watch", prompt="p", session_id=watch)
        meta = await _meta(db, watch)
        assert "context_window_job" not in meta
        assert meta["cron_session_mode"] == "persistent"


@pytest.mark.asyncio
class TestCronService:
    async def test_a_run_gets_the_jobs_size(self):
        svc = _make_cron_service()
        await svc._run_job_inner(_make_job(context_window="1M"))
        assert svc.engine.run_cron.call_args.kwargs["context_window"] == 1_000_000
        await svc._run_job_inner(_pers_job(context_window="600000"))
        assert svc.engine.run_persistent_cron.call_args.kwargs["context_window"] == 600_000

    async def test_no_size_or_no_valid_one_runs_on_the_default(self, caplog):
        svc = _make_cron_service()
        await svc._run_job_inner(_make_job())
        assert svc.engine.run_cron.call_args.kwargs["context_window"] is None
        with caplog.at_level(logging.WARNING):
            await svc._run_job_inner(_make_job(id="typo", context_window="1MM"))
        assert svc.engine.run_cron.call_args.kwargs["context_window"] is None
        assert "'typo'" in caplog.text and "context_window" in caplog.text


# --------------------------------------------------------------------------- #
#  Storage                                                                     #
# --------------------------------------------------------------------------- #


async def _events(db: Database, sid: str) -> list[dict]:
    return [
        e for e in await db.get_session_events(sid)
        if e["event_type"] == "context_window_changed"
    ]


@pytest.mark.asyncio
class TestStorage:
    async def test_set_change_and_clear_record_events(self, db: Database):
        await db.create_session(SID, metadata={"keep": 1}, actor=None)

        assert await db.set_session_context_window(SID, 600_000) is True
        assert await db.set_session_context_window(SID, 600_000) is False
        assert await db.set_session_context_window(SID, 1_000_000) is True
        assert await db.set_session_context_window(SID, None) is True
        assert await db.set_session_context_window("no-such-session", 600_000) is False
        assert await _meta(db, SID) == {"keep": 1}
        # Newest first.
        assert [e["details"] for e in await _events(db, SID)] == [
            {"context_window": None, "previous": 1_000_000},
            {"context_window": 1_000_000, "previous": 600_000},
            {"context_window": 600_000, "previous": None},
        ]

    async def test_a_stale_metadata_write_keeps_the_pick(self, db: Database):
        await db.create_session(SID, metadata={"cache_ttl": "5m"}, actor=None)
        stale = await _meta(db, SID)          # read before the change...
        await db.set_session_context_window(SID, 600_000)
        stale["preamble_sent"] = True
        await db.update_session_metadata(SID, stale)   # ...written after it
        assert await _meta(db, SID) == {
            "cache_ttl": "5m", "preamble_sent": True, "context_window": 600_000,
        }
        # Nor can a metadata write set or clear it.
        await db.update_session_metadata(SID, {"context_window": 1_000_000})
        assert context_window_from_metadata(await _meta(db, SID)) == 600_000
        await db.set_session_context_window(SID, None)
        await db.update_session_metadata(SID, {"context_window": 1_000_000, "x": 1})
        assert await _meta(db, SID) == {"x": 1}

    async def test_a_fork_runs_with_its_sources_size(self, db: Database):
        sm = SessionManager(db)
        await sm.get_or_create("src", source="web", actor=None)
        await db.update_session_fields("src", {"sdk_session_id": "native-src"})
        await db.set_session_context_window("src", 600_000)
        await db.set_session_effort("src", "medium")
        fork = await sm.fork_session("src", actor=None)
        assert await _meta(db, fork["id"]) == {"context_window": 600_000, "effort": "medium"}

        await sm.get_or_create("plain", source="web", actor=None)
        await db.update_session_fields("plain", {"sdk_session_id": "native-plain"})
        fork2 = await sm.fork_session("plain", actor=None)
        assert session_context_window(await db.get_session(fork2["id"])) is None


# --------------------------------------------------------------------------- #
#  Routes                                                                      #
# --------------------------------------------------------------------------- #


def _route_backend(takes_a_size: bool) -> SimpleNamespace:
    return SimpleNamespace(
        capabilities=BackendCapabilities(supports_context_window=takes_a_size),
        default_model=lambda source: "claude-opus-5-5",
    )


@pytest.mark.asyncio
class TestRoutes:
    @pytest_asyncio.fixture
    async def setup(self, db: Database, bypass_auth, tmp_path):
        from fastapi import FastAPI
        from fastapi.testclient import TestClient

        import nerve.config as cfg_mod
        from nerve.gateway.routes._deps import init_deps
        from nerve.gateway.routes.sessions import router as sessions_router

        cfg = NerveConfig.from_dict({
            "workspace": str(tmp_path), "agent": {"model_discovery": False},
        })
        cfg_mod._config = cfg
        await ensure_actor_row(db, TEST_ACTOR)
        sm = SessionManager(db)
        live = {"n": 0}
        engine = SimpleNamespace(
            config=cfg, sessions=sm,
            _backends={"claude": _route_backend(True), "codex": _route_backend(False)},
            has_live_background_tasks=lambda sid: False,
            agents=SimpleNamespace(
                has_live=lambda sid: live["n"] > 0, live_count=lambda sid: live["n"],
            ),
        )
        init_deps(engine=engine, db=db)  # type: ignore[arg-type]
        app = FastAPI()
        app.include_router(sessions_router)
        bypass_auth(app)
        yield SimpleNamespace(client=TestClient(app), db=db, sm=sm, live=live)
        cfg_mod._config = None

    async def test_patch_sets_changes_and_clears(self, setup):
        sid = setup.client.post("/api/sessions", json={}).json()["id"]
        assert setup.client.get(f"/api/sessions/{sid}").json()["context_window"] is None

        r = setup.client.patch(f"/api/sessions/{sid}", json={"context_window": "1M"})
        assert r.status_code == 200, r.text
        assert r.json()["context_window"] == 1_000_000
        # Unchanged: 200, no event.
        r = setup.client.patch(f"/api/sessions/{sid}", json={"context_window": 1_000_000})
        assert r.status_code == 200 and r.json()["context_window"] == 1_000_000
        r = setup.client.patch(
            f"/api/sessions/{sid}", json={"context_window": 600_000, "title": "t"},
        )
        assert (r.json()["context_window"], r.json()["title"]) == (600_000, "t")
        # GET one and the feed carry it too.
        assert setup.client.get(f"/api/sessions/{sid}").json()["context_window"] == 600_000
        feed = setup.client.get("/api/sessions").json()["sessions"]
        assert next(s for s in feed if s["id"] == sid)["context_window"] == 600_000
        r = setup.client.patch(f"/api/sessions/{sid}", json={"context_window": None})
        assert r.status_code == 200 and r.json()["context_window"] is None

        events = await _events(setup.db, sid)
        assert [e["details"] for e in events] == [
            {"context_window": None, "previous": 600_000},
            {"context_window": 600_000, "previous": 1_000_000},
            {"context_window": 1_000_000, "previous": None},
        ]
        assert all(e["actor_id"] == TEST_ACTOR.actor_id for e in events)

    async def test_a_new_session_is_created_with_its_size(self, setup):
        r = setup.client.post("/api/sessions", json={"context_window": "600k"})
        assert r.status_code == 200, r.text
        assert r.json()["context_window"] == 600_000
        # In the metadata from the start, so the first turn runs with it.
        row = await setup.db.get_session(r.json()["id"])
        assert session_context_window(row) == 600_000
        assert requested_context_window(row["metadata"]) == 600_000
        # A pick at creation is no change: no event.
        assert await _events(setup.db, r.json()["id"]) == []
        # Naming no size leaves the default.
        for unset in (None, "", "default"):
            r = setup.client.post("/api/sessions", json={"context_window": unset})
            assert r.status_code == 200, r.text
            assert r.json()["context_window"] is None

    @pytest.mark.parametrize("bad", [400, "huge", True, 99_999])
    async def test_create_refuses_what_is_no_size(self, setup, bad, tmp_path):
        folder = tmp_path / "not-made"
        r = setup.client.post(
            "/api/sessions", json={"context_window": bad, "cwd": str(folder)},
        )
        assert r.status_code == 400
        assert "100,000" in r.json()["detail"]
        # Refused before anything was made.
        assert not folder.exists()
        assert setup.client.get("/api/sessions").json()["sessions"] == []

    async def test_create_refuses_a_size_where_the_backend_takes_none(
        self, setup, tmp_path,
    ):
        folder = tmp_path / "not-made"
        r = setup.client.post("/api/sessions", json={
            "backend": "codex", "context_window": "1M", "cwd": str(folder),
        })
        assert r.status_code == 400
        assert "no context window setting" in r.json()["detail"]
        # Refused before anything was made: no session, no working folder.
        assert setup.client.get("/api/sessions").json()["sessions"] == []
        assert not folder.exists()
        # Without a size the same backend gets its session, and its folder.
        r = setup.client.post(
            "/api/sessions", json={"backend": "codex", "cwd": str(folder)},
        )
        assert r.status_code == 200, r.text
        assert folder.is_dir()

    async def test_create_leaves_an_unknown_backend_to_the_options(self, setup, tmp_path):
        folder = tmp_path / "not-made"
        r = setup.client.post("/api/sessions", json={
            "backend": "nope", "context_window": "1M", "cwd": str(folder),
        })
        assert r.status_code == 400
        assert "Unknown backend" in r.json()["detail"]
        assert not folder.exists()

    @pytest.mark.parametrize("bad", [400, "huge", True, 99_999])
    async def test_patch_refuses_what_is_no_size(self, setup, bad):
        sid = setup.client.post("/api/sessions", json={}).json()["id"]
        setup.client.patch(f"/api/sessions/{sid}", json={"context_window": 600_000})
        r = setup.client.patch(f"/api/sessions/{sid}", json={"context_window": bad})
        assert r.status_code == 400
        assert "100,000" in r.json()["detail"]
        assert session_context_window(await setup.db.get_session(sid)) == 600_000

    async def test_patch_refuses_a_size_where_the_backend_takes_none(self, setup):
        await setup.sm.get_or_create(
            "s-other", source="web", backend="codex", actor=TEST_ACTOR,
        )
        r = setup.client.patch("/api/sessions/s-other", json={"context_window": "1M"})
        assert r.status_code == 400
        assert "no context window setting" in r.json()["detail"]
        assert session_context_window(await setup.db.get_session("s-other")) is None
        # Naming no size is not a change.
        r = setup.client.patch("/api/sessions/s-other", json={"context_window": None})
        assert r.status_code == 200

    async def test_patch_refuses_a_switch_while_agents_run(self, setup):
        sid = setup.client.post("/api/sessions", json={}).json()["id"]
        setup.client.patch(f"/api/sessions/{sid}", json={"context_window": 600_000})
        setup.live["n"] = 2
        r = setup.client.patch(f"/api/sessions/{sid}", json={"context_window": "1M"})
        assert r.status_code == 409
        detail = r.json()["detail"]
        assert (detail["code"], detail["live"]) == ("live_background_agents", 2)
        assert "context window" in detail["message"]
        # Re-sending the current value is not a switch.
        assert setup.client.patch(
            f"/api/sessions/{sid}", json={"context_window": "600k"},
        ).status_code == 200
        assert session_context_window(await setup.db.get_session(sid)) == 600_000

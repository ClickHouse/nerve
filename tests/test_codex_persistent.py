"""Codex Persistent mode.

A session picks it as its effort (``persistent``). It is a mode of the
runtime, not a level: one turn stays open for hours, and the model waits and
writes to the person inside it. So only a chat in the web UI takes it, on a
model whose catalog entry lists it. The Codex client then sends it as the
turn's effort, shows the messages that the model sends while the turn stays
open, and does not take the silence of a sleep for a hung app-server.
"""

from __future__ import annotations

import asyncio
import json
import time
from types import SimpleNamespace

import pytest
import pytest_asyncio

from nerve.agent.backends import events as ev
from nerve.agent.backends.base import SessionSpec, TurnInput
from nerve.agent.backends.codex.backend import (
    _BACKEND_NOTES,
    _MAX_SLEEP_SECONDS,
    CodexBackend,
    CodexClient,
    _backend_notes,
)
from nerve.agent.effort import (
    EFFORT_LEVELS,
    PERSISTENT,
    effort_from_metadata,
    normalize_effort,
    session_effort,
)
from nerve.agent.session_options import SessionOptionsError, check_persistent
from nerve.agent.sessions import SessionManager
from nerve.config import NerveConfig
from nerve.db import Database

from tests.actor_rows import ensure_actor_row
from tests.conftest import TEST_ACTOR
from tests.test_codex_appserver import _collect_turn, _config, _deps, _spec
from tests.test_session_effort import _engine

# A model whose catalog entry lists the mode, and one that does not.
LONG = "m-long"
PLAIN = "m-plain"


def _entry(model: str, *efforts: str) -> dict:
    return {
        "id": model,
        "supportedReasoningEfforts": [{"reasoningEffort": e} for e in efforts],
    }


CATALOG = [
    _entry(LONG, "low", "medium", "high", PERSISTENT),
    _entry(PLAIN, "low", "medium", "high"),
]


def _client(
    tmp_path, *, persistent: bool = False, model: str = LONG, effort: str = "high",
    idle_timeout: float = 900.0,
) -> CodexClient:
    cfg = NerveConfig.from_dict({
        "workspace": str(tmp_path), "codex": {"home_dir": str(tmp_path / "home")},
    })
    deps = SimpleNamespace(
        config=lambda: cfg, external_mcp_servers=lambda: [], library=lambda: None,
        gateway_port=lambda: None, mint_session_token=None,
        tool_ctx_factory=lambda sid: None, registry=None, db=None,
    )
    backend = CodexBackend(deps)
    spec = SessionSpec(
        session_id="s1", source="web", model=model, effort=effort,
        system_prompt="PROMPT", cwd=str(tmp_path), idle_timeout=idle_timeout,
        extra={"persistent": True} if persistent else {},
    )
    client = CodexClient(backend, spec)
    catalog = backend.catalog(CATALOG)
    client._model_efforts = catalog["efforts"]
    return client


def _text(events: list) -> str:
    return "".join(e.text for e in events if isinstance(e, ev.TextDelta))


# --------------------------------------------------------------------------- #
#  The pick                                                                    #
# --------------------------------------------------------------------------- #


class TestThePick:
    def test_it_is_a_pick_and_not_a_level(self):
        assert PERSISTENT not in EFFORT_LEVELS
        assert normalize_effort(" Persistent ") == PERSISTENT
        assert effort_from_metadata({"effort": PERSISTENT}) == PERSISTENT
        assert session_effort({"metadata": '{"effort": "persistent"}'}) == PERSISTENT

    @pytest.mark.asyncio
    async def test_a_stale_metadata_write_keeps_it(self, db: Database):
        await db.create_session("s-p1", metadata={"keep": 1}, actor=None)
        assert await db.set_session_effort("s-p1", PERSISTENT) is True
        await db.update_session_metadata("s-p1", {"keep": 2})
        meta = json.loads((await db.get_session("s-p1"))["metadata"])
        assert meta == {"keep": 2, "effort": PERSISTENT}


class _Lister:
    """A backend that knows which models offer the mode."""

    def __init__(self, models: list[str] | None) -> None:
        self.models = models

    async def persistent_models(self) -> list[str] | None:
        return self.models


def _stub_engine(models: list[str] | None = None):
    return SimpleNamespace(_backends={"codex": _Lister(models), "claude": object()})


@pytest.mark.asyncio
class TestWhoMayPickIt:
    async def test_a_chat_on_a_model_that_lists_it(self):
        await check_persistent(
            _stub_engine([LONG]), backend="codex", model=LONG, source="web",
        )

    @pytest.mark.parametrize(
        "source", ["cron", "hook", "agent", "telegram", "slack", "api"],
    )
    async def test_not_a_session_outside_the_web_chat(self, source):
        """No person writes in a cron, hook or spawned session, and a message
        of a channel or of the API does not reach a running turn: it would
        wait for hours."""
        with pytest.raises(SessionOptionsError) as refusal:
            await check_persistent(
                _stub_engine([LONG]), backend="codex", model=LONG, source=source,
            )
        assert refusal.value.status == 400
        assert "chat in the web UI" in str(refusal.value)

    async def test_not_a_backend_without_the_mode(self):
        with pytest.raises(SessionOptionsError) as refusal:
            await check_persistent(
                _stub_engine([LONG]), backend="claude", model=LONG, source="web",
            )
        assert refusal.value.status == 400
        assert "not available for Claude sessions" in str(refusal.value)

    async def test_not_a_model_that_does_not_list_it(self):
        with pytest.raises(SessionOptionsError) as refusal:
            await check_persistent(
                _stub_engine([LONG]), backend="codex", model=PLAIN, source="web",
            )
        assert refusal.value.status == 400
        assert PLAIN in str(refusal.value)

    async def test_503_while_nothing_can_tell(self):
        with pytest.raises(SessionOptionsError) as refusal:
            await check_persistent(
                _stub_engine(None), backend="codex", model=LONG, source="web",
            )
        assert refusal.value.status == 503


# --------------------------------------------------------------------------- #
#  Engine: the pick goes to the backend beside the effort                      #
# --------------------------------------------------------------------------- #


@pytest.mark.asyncio
class TestEngine:
    async def test_the_effort_stays_the_default_and_the_mode_goes_beside_it(
        self, db, tmp_path,
    ):
        engine, _backend = _engine(db, tmp_path)
        await engine.sessions.get_or_create(
            "s-p2", source="web", backend="claude",
            metadata={"effort": PERSISTENT}, actor=None,
        )
        client = await engine._get_or_create_client("s-p2", "web", None)
        assert client.spec.effort == "max"
        assert client.spec.extra.get("persistent") is True

    async def test_a_per_run_override_wins(self, db, tmp_path):
        engine, _backend = _engine(db, tmp_path)
        await engine.sessions.get_or_create(
            "s-p3", source="web", backend="claude",
            metadata={"effort": PERSISTENT}, actor=None,
        )
        client = await engine._get_or_create_client(
            "s-p3", "web", None, effort_override="low",
        )
        assert client.spec.effort == "low"
        assert "persistent" not in client.spec.extra

    async def test_leaving_the_mode_rebuilds_the_client(self, db, tmp_path):
        engine, backend = _engine(db, tmp_path)
        await engine.sessions.get_or_create(
            "s-p4", source="web", backend="claude",
            metadata={"effort": PERSISTENT}, actor=None,
        )
        first = await engine._get_or_create_client("s-p4", "web", None)
        assert await engine._get_or_create_client("s-p4", "web", None) is first
        await db.set_session_effort("s-p4", None)
        second = await engine._get_or_create_client("s-p4", "web", None)
        assert second is not first and "persistent" not in second.spec.extra
        assert len(backend.built) == 2


# --------------------------------------------------------------------------- #
#  Codex: the catalog, the turn's effort, the notes                            #
# --------------------------------------------------------------------------- #


class TestTheTurnsEffort:
    def test_the_catalog_names_the_models_with_the_mode(self, tmp_path):
        catalog = _client(tmp_path)._backend.catalog(CATALOG)
        assert catalog["persistent"] == [LONG]

    def test_the_mode_on_a_model_that_lists_it(self, tmp_path):
        client = _client(tmp_path, persistent=True)
        assert client.runs_persistent()
        assert client.turn_effort() == PERSISTENT

    def test_the_default_effort_on_a_model_that_does_not(self, tmp_path):
        client = _client(tmp_path, persistent=True, model=PLAIN)
        assert not client.runs_persistent()
        assert client.turn_effort() == "high"

    def test_nothing_changes_for_a_chat_that_did_not_pick_it(self, tmp_path):
        client = _client(tmp_path)
        assert not client.runs_persistent()
        assert client.turn_effort() == "high"

    @pytest.mark.asyncio
    async def test_a_reroute_of_one_answer_does_not_end_the_mode(self, tmp_path):
        """A reroute changes the model that served one answer. The next turn
        still asks for the thread's model, so for the mode."""
        client = _client(tmp_path, persistent=True)
        await client._map_notification("model/rerouted", {"toModel": PLAIN})
        assert client.model == PLAIN
        assert client.runs_persistent()
        assert client.turn_effort() == PERSISTENT

    @pytest.mark.asyncio
    async def test_a_level_follows_the_model_of_the_thread_after_a_reroute(self, tmp_path):
        client = _client(tmp_path)
        client._model_efforts["m-small"] = ["low"]
        await client._map_notification("model/rerouted", {"toModel": "m-small"})
        assert client.model == "m-small"
        assert client.turn_effort() == "high"

    def test_the_notes_say_how_to_wait_only_in_the_mode(self, tmp_path):
        client = _client(tmp_path, persistent=True)
        backend = client._backend
        plain = backend.thread_params(client._spec)["developerInstructions"]
        assert plain == "PROMPT" + _BACKEND_NOTES
        assert "Persistent mode" not in plain

        told = backend.thread_params(client._spec, persistent=True)["developerInstructions"]
        added = told.replace(plain[: -len("</backend-notes>\n")], "")
        assert added.startswith("- This chat runs in Persistent mode")
        assert "`schedule_wakeup` nerve tool" in added
        assert told.endswith("</backend-notes>\n")

        # Under Loom the tool line is still replaced.
        loom = _backend_notes("loom", persistent=True)
        assert "`loom` MCP server" in loom and "Persistent mode" in loom


# --------------------------------------------------------------------------- #
#  Codex: what an open turn shows                                              #
# --------------------------------------------------------------------------- #


def _delta(item: str, text: str) -> tuple[str, dict]:
    return "item/agentMessage/delta", {"itemId": item, "delta": text}


def _message(item: str, text: str, **fields) -> dict:
    return {"item": {"id": item, "type": "agentMessage", "text": text, **fields}}


@pytest.mark.asyncio
class TestMessagesOfAnOpenTurn:
    async def test_a_message_sent_while_the_turn_stays_open_is_shown(self, tmp_path):
        """It comes whole, with no deltas, between the answers that stream."""
        client = _client(tmp_path, persistent=True)
        events = [
            *await client._map_notification(*_delta("m1", "Working.")),
            *await client._map_notification("item/completed", _message("m1", "Working.")),
            *await client._map_notification(
                "item/started", _message("c1", "Half done.", delivery="async"),
            ),
            *await client._map_notification(
                "item/completed", _message("c1", "Half done.", delivery="async"),
            ),
            *await client._map_notification(*_delta("m2", "All ")),
            *await client._map_notification(*_delta("m2", "done.")),
            *await client._map_notification("item/completed", _message("m2", "All done.")),
        ]
        assert _text(events) == "Working.\n\nHalf done.\n\nAll done."

    async def test_a_tool_call_between_two_answers_needs_no_blank_line(self, tmp_path):
        client = _client(tmp_path)
        events = [
            *await client._map_notification(*_delta("m1", "Looking.")),
            *await client._map_notification("item/started", {"item": {
                "id": "c9", "type": "commandExecution", "command": ["ls"],
            }}),
            *await client._map_notification(*_delta("m2", "Found it.")),
        ]
        assert [e.text for e in events if isinstance(e, ev.TextDelta)] == [
            "Looking.", "Found it.",
        ]

    async def test_an_answer_without_deltas_that_is_not_such_a_message_stays_as_it_was(
        self, tmp_path,
    ):
        client = _client(tmp_path)
        assert await client._map_notification(
            "item/completed", _message("m1", "whole"),
        ) == []

    async def test_a_taken_back_answer_takes_its_blank_line_with_it(self, tmp_path):
        client = _client(tmp_path)
        await client._map_notification(*_delta("m1", "One."))
        await client._map_notification("item/completed", _message("m1", "One."))
        await client._map_notification(*_delta("m2", "Two"))
        assert client._open_messages == {"m2": "\n\nTwo"}


def _sleep(item: str, ms: int, **fields) -> dict:
    return {"item": {"id": item, "type": "sleep", "durationMs": ms, **fields}}


@pytest.mark.asyncio
class TestSleep:
    async def test_a_sleep_is_a_rest_that_ends_at_a_given_time(self, tmp_path):
        client = _client(tmp_path, persistent=True)
        (use,) = await client._map_notification(
            "item/started", _sleep("z1", 20_000, startedAtMs=1_700_000_000_000),
        )
        assert isinstance(use, ev.ToolUse) and use.name == "Sleep"
        assert use.tool_use_id == "z1"
        assert use.input == {
            "duration_ms": 20_000, "until": "2023-11-14T22:13:40+00:00",
        }
        assert 19.0 < client._sleep_allowance() <= 20.0

        (result,) = await client._map_notification("item/completed", _sleep(
            "z1", 20_000, startedAtMs=1_700_000_000_000, completedAtMs=1_700_000_020_004,
        ))
        assert isinstance(result, ev.ToolResult) and not result.is_error
        assert (result.tool_use_id, result.content) == ("z1", "Rested 20s")
        assert client._sleep_allowance() == 0.0

    async def test_new_input_ends_it_early(self, tmp_path):
        client = _client(tmp_path, persistent=True)
        await client._map_notification("item/started", _sleep("z1", 3_600_000))
        (result,) = await client._map_notification("item/completed", _sleep(
            "z1", 3_600_000, startedAtMs=1_000, completedAtMs=601_000,
        ))
        assert result.content == "Woke after 10m of 1h"

    async def test_the_times_of_the_notifications_count(self, tmp_path):
        """Codex names the start and the end of an item on its notifications.
        codex-cli 0.177.4 repeats both on the sleep item; a version that does
        not must give the same card."""
        client = _client(tmp_path, persistent=True)
        (use,) = await client._map_notification("item/started", {
            **_sleep("z1", 3_600_000), "startedAtMs": 1_700_000_000_000,
        })
        assert use.input["until"] == "2023-11-14T23:13:20+00:00"
        (result,) = await client._map_notification("item/completed", {
            **_sleep("z1", 3_600_000), "completedAtMs": 1_700_000_600_000,
        })
        assert result.content == "Woke after 10m of 1h"
        assert client._sleep_starts == {}

    async def test_no_sleep_holds_the_hang_verdict_past_codexs_own_bound(self, tmp_path):
        client = _client(tmp_path, persistent=True)
        (use,) = await client._map_notification(
            "item/started", _sleep("z1", 30 * 24 * 3600 * 1000),
        )
        assert use.input["duration_ms"] == _MAX_SLEEP_SECONDS * 1000
        assert client._sleep_allowance() <= _MAX_SLEEP_SECONDS

    async def test_a_new_turn_starts_with_no_sleep_open(self, tmp_path):
        client = _client(tmp_path, persistent=True)
        await client._map_notification("item/started", _sleep("z1", 60_000))
        client._thread_id = "th-1"
        client._transport = _QueueTransport(answer={"turn": {"id": "t2"}})
        await client.start_turn(SimpleNamespace(text="go", images=[], documents=[]))
        assert client._sleep_allowance() == 0.0
        assert client._transport.sent[-1][1]["effort"] == PERSISTENT


class _QueueTransport:
    """The app-server transport as a turn uses it."""

    def __init__(self, answer: dict | None = None) -> None:
        self.notifications: asyncio.Queue = asyncio.Queue()
        self.sent: list[tuple[str, dict]] = []
        self._answer = answer or {}

    def is_alive(self) -> bool:
        return True

    async def request(self, method: str, params: dict, **_kw) -> dict:
        self.sent.append((method, params))
        return self._answer


async def _collect(client: CodexClient) -> list:
    return [event async for event in client.receive_turn()]


@pytest.mark.asyncio
class TestTheSilenceOfASleep:
    async def test_it_is_no_hang(self, tmp_path):
        """The app-server sends nothing while the model sleeps: the turn
        waits past the idle timeout, and goes on when the sleep ends."""
        client = _client(tmp_path, persistent=True, idle_timeout=0.05)
        client._transport = _QueueTransport()
        notes = client._transport.notifications
        notes.put_nowait({"method": "item/started", "params": _sleep("z1", 400)})
        turn = asyncio.create_task(_collect(client))
        try:
            await asyncio.sleep(0.3)             # six idle timeouts of silence
            assert not turn.done()
            notes.put_nowait({"method": "item/completed", "params": _sleep("z1", 400)})
            notes.put_nowait({
                "method": "turn/completed", "params": {"turn": {"status": "completed"}},
            })
            events = await asyncio.wait_for(turn, timeout=2)
        finally:
            turn.cancel()
        assert [type(e) for e in events[1:]] == [ev.ToolUse, ev.ToolResult, ev.TurnCompleted]

    async def test_a_sleep_that_does_not_end_on_time_is_a_hang(self, tmp_path):
        client = _client(tmp_path, persistent=True, idle_timeout=0.05)
        client._transport = _QueueTransport()
        client._transport.notifications.put_nowait(
            {"method": "item/started", "params": _sleep("z1", 200)},
        )
        started = time.monotonic()
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(_collect(client), timeout=2)
        assert 0.24 <= time.monotonic() - started < 1.5

    async def test_silence_with_no_sleep_open_is_a_hang_as_before(self, tmp_path):
        client = _client(tmp_path, persistent=True, idle_timeout=0.05)
        client._transport = _QueueTransport()
        started = time.monotonic()
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(_collect(client), timeout=2)
        assert time.monotonic() - started < 0.5


# --------------------------------------------------------------------------- #
#  A whole turn: the client against a scripted app-server                      #
# --------------------------------------------------------------------------- #


def _sent(tmp_path, method: str) -> list[dict]:
    log = tmp_path / "codex-home" / "requests.jsonl"
    rows = [json.loads(line) for line in log.read_text().splitlines()]
    return [row["params"] for row in rows if row["method"] == method]


@pytest.mark.asyncio
class TestAWholeTurn:
    async def test_a_turn_of_the_mode(self, tmp_path, monkeypatch):
        """The turn asks for the mode, shows what the model sends while it
        stays open, and outlasts the idle timeout during the sleep."""
        monkeypatch.setenv("FAKE_CODEX_MODE", "persistent")
        cfg = _config(tmp_path)
        client = await CodexBackend(_deps(cfg)).create_client(_spec(
            cfg, model="fake-long", idle_timeout=0.1, extra={"persistent": True},
        ))
        try:
            assert client.runs_persistent()
            await client.start_turn(TurnInput(text="go"))
            events = await asyncio.wait_for(_collect_turn(client), timeout=10)
        finally:
            await client.disconnect()

        assert _sent(tmp_path, "turn/start")[0]["effort"] == PERSISTENT
        (started,) = _sent(tmp_path, "thread/start")
        assert "This chat runs in Persistent mode" in started["developerInstructions"]
        shown = [
            e.text if isinstance(e, ev.TextDelta) else type(e).__name__
            for e in events
            if isinstance(e, (ev.TextDelta, ev.ToolUse, ev.ToolResult))
        ]
        # The rest is a card between the texts, so the answer after it needs
        # no blank line.
        assert shown == [
            "On it.", "\n\nHalf done.", "ToolUse", "ToolResult", "All done.",
        ]
        (use,) = [e for e in events if isinstance(e, ev.ToolUse)]
        (result,) = [e for e in events if isinstance(e, ev.ToolResult)]
        assert (use.name, use.input["duration_ms"]) == ("Sleep", 400)
        assert (result.tool_use_id, result.content) == (use.tool_use_id, "Rested 0s")
        assert events[-1].status == "completed"

    async def test_the_same_pick_on_a_model_without_the_mode(self, tmp_path, monkeypatch):
        monkeypatch.setenv("FAKE_CODEX_MODE", "persistent")
        cfg = _config(tmp_path)
        client = await CodexBackend(_deps(cfg)).create_client(_spec(
            cfg, model="gpt-5.6-sol", effort="high", extra={"persistent": True},
        ))
        try:
            assert not client.runs_persistent()
            await client.start_turn(TurnInput(text="go"))
            await asyncio.wait_for(_collect_turn(client), timeout=10)
        finally:
            await client.disconnect()
        assert _sent(tmp_path, "turn/start")[0]["effort"] == "high"
        (started,) = _sent(tmp_path, "thread/start")
        assert "Persistent mode" not in started["developerInstructions"]

    async def test_the_chat_leaves_the_mode(self, tmp_path, monkeypatch):
        """The pick went back to a level: the engine builds a new client,
        which resumes the thread outside the mode."""
        monkeypatch.setenv("FAKE_CODEX_MODE", "persistent")
        cfg = _config(tmp_path)
        backend = CodexBackend(_deps(cfg))
        first = await backend.create_client(_spec(
            cfg, model="fake-long", extra={"persistent": True},
        ))
        try:
            await first.start_turn(TurnInput(text="go"))
            await asyncio.wait_for(_collect_turn(first), timeout=10)
            thread = first.native_session_id
        finally:
            await first.disconnect()

        second = await backend.create_client(_spec(
            cfg, model="fake-long", effort="high", resume_native_id=thread,
        ))
        try:
            assert not second.runs_persistent()
            await second.start_turn(TurnInput(text="again"))
            await asyncio.wait_for(_collect_turn(second), timeout=10)
        finally:
            await second.disconnect()
        assert [p.get("effort") for p in _sent(tmp_path, "turn/start")] == [
            PERSISTENT, "high",
        ]
        # The resume names the model: Codex then does not restore the effort
        # of the thread's last turn. The notes of the mode are gone too.
        (resumed,) = _sent(tmp_path, "thread/resume")
        assert resumed["model"] == "fake-long"
        assert "Persistent mode" not in resumed["developerInstructions"]


# --------------------------------------------------------------------------- #
#  Routes                                                                      #
# --------------------------------------------------------------------------- #


class _Claude:
    def default_model(self, source):
        return "model-a"


class _Codex:
    """The Codex backend as the routes use it."""

    def __init__(self) -> None:
        self.available = True

    def default_model(self, source):
        return PLAIN

    async def preflight(self) -> dict:
        if not self.available:
            return {"available": False, "reason": "not signed in"}
        return {
            "available": True, "models": [PLAIN, LONG],
            "persistent_models": [LONG],
        }

    async def persistent_models(self) -> list[str] | None:
        return [LONG] if self.available else None


@pytest.mark.asyncio
class TestRoutes:
    @pytest_asyncio.fixture
    async def setup(self, db: Database, bypass_auth, tmp_path):
        from fastapi import FastAPI
        from fastapi.testclient import TestClient

        import nerve.config as cfg_mod
        from nerve.gateway.routes._deps import init_deps
        from nerve.gateway.routes.models import router as models_router
        from nerve.gateway.routes.sessions import router as sessions_router

        cfg = NerveConfig.from_dict({
            "workspace": str(tmp_path),
            "agent": {"effort": "max", "model_discovery": False},
        })
        cfg_mod._config = cfg
        await ensure_actor_row(db, TEST_ACTOR)
        codex = _Codex()
        engine = SimpleNamespace(
            config=cfg, sessions=SessionManager(db),
            _backends={"claude": _Claude(), "codex": codex},
            has_live_background_tasks=lambda sid: False,
            agents=SimpleNamespace(has_live=lambda sid: False, live_count=lambda sid: 0),
        )
        init_deps(engine=engine, db=db)  # type: ignore[arg-type]
        app = FastAPI()
        app.include_router(sessions_router)
        app.include_router(models_router)
        bypass_auth(app)
        yield SimpleNamespace(client=TestClient(app), db=db, codex=codex)
        cfg_mod._config = None

    def _new(self, setup, **body) -> str:
        r = setup.client.post("/api/sessions", json=body)
        assert r.status_code == 200, r.text
        return r.json()["id"]

    async def test_a_new_codex_chat_takes_it(self, setup):
        r = setup.client.post("/api/sessions", json={
            "backend": "codex", "model": LONG, "effort": "persistent",
        })
        assert r.status_code == 200, r.text
        assert r.json()["effort"] == PERSISTENT
        assert session_effort(await setup.db.get_session(r.json()["id"])) == PERSISTENT

    @pytest.mark.parametrize("body", [
        {"effort": "persistent"},                                      # Claude
        {"backend": "codex", "effort": "persistent"},                  # the default model
        {"backend": "codex", "model": LONG, "effort": "persistent", "source": "cron"},
    ])
    async def test_a_new_session_that_cannot_run_it_is_refused(self, setup, body):
        r = setup.client.post("/api/sessions", json=body)
        assert r.status_code == 400, r.text
        assert "Persistent mode" in r.json()["detail"]
        assert setup.client.get("/api/sessions").json()["sessions"] == []

    async def test_patch_checks_the_model_that_the_session_ends_with(self, setup):
        sid = self._new(setup, backend="codex", model=PLAIN)
        r = setup.client.patch(f"/api/sessions/{sid}", json={"effort": "persistent"})
        assert r.status_code == 400 and PLAIN in r.json()["detail"]
        assert session_effort(await setup.db.get_session(sid)) is None

        r = setup.client.patch(
            f"/api/sessions/{sid}", json={"model": LONG, "effort": "persistent"},
        )
        assert r.status_code == 200, r.text
        assert (r.json()["model"], r.json()["effort"]) == (LONG, PERSISTENT)

    async def test_a_later_model_change_keeps_the_pick(self, setup):
        sid = self._new(setup, backend="codex", model=LONG, effort="persistent")
        r = setup.client.patch(f"/api/sessions/{sid}", json={"model": PLAIN})
        assert r.status_code == 200, r.text
        assert r.json()["effort"] == PERSISTENT
        # Sending the pick that the session has is not a change: no check.
        r = setup.client.patch(f"/api/sessions/{sid}", json={"effort": "persistent"})
        assert r.status_code == 200 and r.json()["effort"] == PERSISTENT

    async def test_patch_refuses_a_claude_chat(self, setup):
        sid = self._new(setup)
        r = setup.client.patch(f"/api/sessions/{sid}", json={"effort": "persistent"})
        assert r.status_code == 400
        assert "not available for Claude sessions" in r.json()["detail"]

    async def test_patch_is_503_while_codex_cannot_tell(self, setup):
        sid = self._new(setup, backend="codex", model=LONG)
        setup.codex.available = False
        r = setup.client.patch(f"/api/sessions/{sid}", json={"effort": "persistent"})
        assert r.status_code == 503
        assert session_effort(await setup.db.get_session(sid)) is None

    async def test_the_models_list_names_the_models_with_the_mode(self, setup):
        options = setup.client.get("/api/models").json()["backends"]["options"]
        codex = next(o for o in options if o["id"] == "codex")
        assert codex["persistent_models"] == [LONG]
        assert all("persistent_models" not in o for o in options if o["id"] != "codex")

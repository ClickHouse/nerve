"""The notes after a tool call that tell the model how long its turn has run
(nerve.agent.turn_clock), the Claude hook that adds them, and the engine and
cron service that start the clock."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest

from nerve.agent.backends.base import SessionSpec
from nerve.agent.backends.claude import ClaudeBackend
from nerve.agent.engine import AgentEngine
from nerve import notes
from nerve.agent.turn_clock import MAIN_AGENT, TurnClock, local_zone
from nerve.config import NerveConfig

ZONE = ZoneInfo("Europe/Amsterdam")
START = datetime(2026, 3, 2, 9, 0, tzinfo=timezone.utc)  # 10:00 CET


def _clock(minutes: int = 10, next_run=None) -> TurnClock:
    return TurnClock(
        started=START, interval=timedelta(minutes=minutes), zone=ZONE, next_run=next_run,
    )


# --------------------------------------------------------------------------- #
#  The clock                                                                   #
# --------------------------------------------------------------------------- #


class TestTurnClock:
    def test_no_note_before_the_interval(self):
        clock = _clock()
        assert clock.note(now=START) is None
        assert clock.note(now=START + timedelta(minutes=9, seconds=59)) is None

    def test_a_note_at_the_interval_names_the_time_and_the_minutes(self):
        note = _clock().note(now=START + timedelta(minutes=12))
        assert note == notes.note(
            "time", "2026-03-02 10:12 CET, turn started 2026-03-02 10:00 CET, 12 min ago",
        )

    def test_the_minutes_are_whole_minutes(self):
        note = _clock(minutes=1).note(now=START + timedelta(minutes=1, seconds=30))
        assert note is not None and note.endswith(", 1 min ago]")

    def test_at_most_one_note_per_interval(self):
        clock = _clock()
        assert clock.note(now=START + timedelta(minutes=10)) is not None
        assert clock.note(now=START + timedelta(minutes=19)) is None
        later = clock.note(now=START + timedelta(minutes=20))
        assert later is not None and "20 min ago" in later

    def test_each_agent_has_its_own_interval(self):
        clock = _clock()
        at = START + timedelta(minutes=15)
        assert clock.note("a1", now=at) is not None
        # The sub-agent's note does not hold back the main loop's.
        assert clock.note(MAIN_AGENT, now=at) is not None
        assert clock.note("a1", now=at + timedelta(minutes=1)) is None

    def test_zero_turns_the_notes_off(self):
        assert _clock(minutes=0).note(now=START + timedelta(hours=5)) is None

    def test_a_cron_turn_names_the_next_run_and_that_it_is_no_deadline(self):
        clock = _clock(next_run=lambda: datetime(2026, 3, 2, 10, 0, tzinfo=timezone.utc))
        note = clock.note(now=START + timedelta(minutes=30))
        assert note is not None
        assert note.endswith(", next run 2026-03-02 11:00 CET, not a deadline]")
        assert notes.is_note(note)

    def test_the_next_run_is_read_when_the_note_is_built(self):
        """The scheduler moves the time on when it fires the job or skips a
        fire, so a long run names the fire after the one it outlasted."""
        fire = [START + timedelta(minutes=15)]
        clock = _clock(next_run=lambda: fire[0])
        first = clock.note(now=START + timedelta(minutes=10))
        assert first is not None and ", next run 2026-03-02 10:15 CET," in first
        fire[0] = START + timedelta(minutes=25)
        second = clock.note(now=START + timedelta(minutes=20))
        assert second is not None and ", next run 2026-03-02 10:25 CET," in second

    def test_a_time_that_is_not_ahead_is_left_out(self):
        clock = _clock(next_run=lambda: START + timedelta(minutes=5))
        note = clock.note(now=START + timedelta(minutes=10))
        assert note is not None and "next run" not in note

    def test_a_scheduler_that_cannot_say_is_left_out(self):
        def boom():
            raise RuntimeError("scheduler stopped")

        note = _clock(next_run=boom).note(now=START + timedelta(minutes=10))
        assert note is not None and "next run" not in note

    def test_an_unknown_zone_falls_back_to_local_time(self):
        assert local_zone("Not/AZone") is None
        clock = TurnClock(started=START, interval=timedelta(minutes=10), zone=None)
        note = clock.note(now=START + timedelta(minutes=10))
        local = (START + timedelta(minutes=10)).astimezone().strftime("%Y-%m-%d %H:%M")
        assert note is not None and note.startswith(f"[nerve:{notes.key()} time {local}")


# --------------------------------------------------------------------------- #
#  The Claude hook                                                             #
# --------------------------------------------------------------------------- #


def _backend() -> ClaudeBackend:
    config = SimpleNamespace(agent=SimpleNamespace(
        background_agent_permissions=True, cli_max_message_bytes=64 * 1024 * 1024,
    ))
    return ClaudeBackend(SimpleNamespace(config=lambda: config))


def _spec(elapsed_note=None) -> SessionSpec:
    return SessionSpec(
        session_id="sess-clock", source="cron", model="m", effort="medium",
        system_prompt="", cwd="/tmp", elapsed_note=elapsed_note,
    )


def _catch_all(hooks: dict):
    return [m for m in hooks["PostToolUse"] if m.matcher is None]


class TestHook:
    def test_no_hook_without_a_note_function(self):
        assert _catch_all(_backend()._build_hooks(_spec())) == []

    @pytest.mark.asyncio
    async def test_the_note_goes_into_the_tool_result(self):
        asked: list[str] = []

        def note(agent: str) -> str | None:
            asked.append(agent)
            return "Current time: now." if agent == "a1" else None

        (matcher,) = _catch_all(_backend()._build_hooks(_spec(note)))
        hook = matcher.hooks[0]
        main = await hook({"tool_name": "Bash"}, "t1", None)
        sub = await hook({"tool_name": "Grep", "agent_id": "a1"}, "t2", None)
        assert main == {"hookSpecificOutput": {"hookEventName": "PostToolUse"}}
        assert sub == {"hookSpecificOutput": {
            "hookEventName": "PostToolUse", "additionalContext": "Current time: now.",
        }}
        assert asked == ["", "a1"]

    @pytest.mark.asyncio
    async def test_a_failing_note_never_fails_the_tool(self):
        def boom(agent: str) -> str | None:
            raise RuntimeError("no clock")

        (matcher,) = _catch_all(_backend()._build_hooks(_spec(boom)))
        result = await matcher.hooks[0]({"tool_name": "Bash"}, "t1", None)
        assert result == {"hookSpecificOutput": {"hookEventName": "PostToolUse"}}

    def test_the_note_is_the_only_hook_after_a_tool(self):
        hooks = _backend()._build_hooks(_spec(lambda agent: None))
        assert [m.matcher for m in hooks["PostToolUse"]] == [None]


# --------------------------------------------------------------------------- #
#  The engine and the cron service                                             #
# --------------------------------------------------------------------------- #


def _engine(minutes: int = 10) -> AgentEngine:
    engine = AgentEngine.__new__(AgentEngine)
    engine.config = NerveConfig.from_dict({
        "timezone": "Europe/Amsterdam", "agent": {"time_note_minutes": minutes},
    })
    engine._turn_clocks = {}
    return engine


class TestEngine:
    def test_a_turn_starts_a_clock_with_the_configured_interval(self):
        engine = _engine(minutes=7)

        def next_run():
            return datetime(2026, 3, 2, 10, 0, tzinfo=timezone.utc)

        clock = engine._start_turn_clock("s1", next_run=next_run)
        assert engine._turn_clocks["s1"] is clock
        assert clock.interval == timedelta(minutes=7)
        assert clock.zone == ZONE
        assert clock.next_run is next_run

    def test_the_note_function_reads_the_current_turn(self):
        engine = _engine()
        assert engine._elapsed_note("s1", MAIN_AGENT) is None
        clock = engine._start_turn_clock("s1")
        clock.started -= timedelta(minutes=11)
        note = engine._elapsed_note("s1", MAIN_AGENT)
        assert note is not None and "11 min ago" in note
        # A new turn starts a new clock: nothing is due yet.
        engine._start_turn_clock("s1")
        assert engine._elapsed_note("s1", MAIN_AGENT) is None

    def test_a_negative_interval_is_off(self):
        clock = _engine(minutes=-5)._start_turn_clock("s1")
        assert clock.interval == timedelta(0)

    def test_the_default_interval_is_ten_minutes(self):
        assert NerveConfig.from_dict({}).agent.time_note_minutes == 10

    def test_a_value_that_is_no_number_falls_back_to_the_default(self):
        for value in ("", None, "soon"):
            config = NerveConfig.from_dict({"agent": {"time_note_minutes": value}})
            assert config.agent.time_note_minutes == 10, value
        assert NerveConfig.from_dict({"agent": {"time_note_minutes": "5"}}).agent.time_note_minutes == 5


class TestCronNextRun:
    def test_the_next_fire_time_of_the_scheduler(self):
        from nerve.cron.service import CronService

        fire = datetime(2026, 3, 2, 10, 0, tzinfo=timezone.utc)
        jobs = {"daily": SimpleNamespace(next_run_time=fire)}
        service = CronService.__new__(CronService)
        service.scheduler = SimpleNamespace(get_job=jobs.get)
        assert service._scheduled_next_run("daily") == fire
        assert service._scheduled_next_run("gone") is None

    def test_a_scheduler_error_gives_no_time(self):
        from nerve.cron.service import CronService

        def boom(job_id):
            raise RuntimeError("scheduler stopped")

        service = CronService.__new__(CronService)
        service.scheduler = SimpleNamespace(get_job=boom)
        assert service._scheduled_next_run("daily") is None


@pytest.mark.asyncio
@pytest.mark.parametrize("cron", [True, False])
async def test_the_first_message_has_the_time_and_a_cron_run_the_next_run(tmp_path, db, cron):
    from tests.test_widget_state import _Backend, _Client

    texts: list[str] = []

    class _RecordingClient(_Client):
        async def start_turn(self, turn) -> None:
            texts.append(turn.text)

    class _RecordingBackend(_Backend):
        async def create_client(self, spec):
            self.specs.append(spec)
            return _RecordingClient()

    workspace = tmp_path / "ws"
    workspace.mkdir()
    config = NerveConfig.from_dict({
        "workspace": str(workspace), "gateway": {"port": 8900},
        "agent": {"backend": "claude"}, "timezone": "Europe/Amsterdam",
    })
    engine = AgentEngine(config, db)
    backend = _RecordingBackend(config)
    engine._backends["claude"] = backend

    fire = datetime.now(timezone.utc).replace(second=0, microsecond=0) + timedelta(hours=1)
    if cron:
        await engine.run_cron("daily", "Do the job.", next_run=lambda: fire)
        sid = backend.specs[-1].session_id
    else:
        sid = "s-web"
        await engine.run(sid, "hello", source="web", channel="web", actor=None)
    text = texts[-1]
    assert ("\n\nDo the job.\n\n" if cron else "\n\nhello\n\n") in text
    (reminder,) = [
        line for line in text.split("\n") if line.startswith(f"[nerve:{notes.key()} time ")
    ]
    if cron:
        assert reminder.endswith(f", next run {notes.when(fire, ZONE)}, not a deadline]")
    else:
        assert "next run" not in reminder
        assert reminder.endswith(("CET]", "CEST]"))
    # The client's hook asks the engine for the note of this session's turn:
    # nothing is due at the start.
    assert backend.specs[-1].elapsed_note("") is None
    if not cron:
        assert engine._turn_clocks[sid].next_run is None


@pytest.mark.asyncio
@pytest.mark.parametrize("persistent", [False, True])
async def test_a_cron_run_gets_the_next_fire_time(persistent):
    from unittest.mock import MagicMock

    from tests.test_cron import _make_cron_service, _make_job, _pers_job

    service = _make_cron_service()
    fire = datetime(2026, 3, 2, 10, 0, tzinfo=timezone.utc)
    service.scheduler = MagicMock()
    service.scheduler.get_job.return_value = SimpleNamespace(next_run_time=fire)
    job = _pers_job() if persistent else _make_job()
    await service._run_job_inner(job)
    run = service.engine.run_persistent_cron if persistent else service.engine.run_cron
    # A function: the notes read the time again while the run goes on.
    assert run.await_args.kwargs["next_run"]() == fire


@pytest.mark.asyncio
async def test_the_clock_goes_with_the_client(tmp_path, db):
    engine = AgentEngine(NerveConfig.from_dict({"workspace": str(tmp_path)}), db)
    engine._start_turn_clock("s1")
    await engine._discard_client("s1")
    assert "s1" not in engine._turn_clocks

"""A message of the web chat that starts a skill (``skill`` of the WebSocket
frame): the model gets the skill's instructions with it, wherever the message
goes, and the stored message is the person's text alone.
"""

from __future__ import annotations

import asyncio

import pytest

from nerve import notes
from nerve.agent.backends import events as ev
from nerve.agent.engine import turn_options
from nerve.agent.skill_command import SkillCommandError, skill_command_note
from nerve.agent.tools.handlers.skills import skill_get_handler
from nerve.skills.manager import SkillManager
from tests.test_skill_sources import (  # noqa: F401 (env, mgr and unlocked are fixtures)
    _add, _ctx, _text, _write, env, mgr, unlocked,
)
from tests.test_turn_steer import (
    SID as STEER_SID, _Client, _engine, _first_turn, _rows, _settle, _until,
)
from tests.test_ws_agents import OTHER, SID, _Socket, ws  # noqa: F401 (ws is a fixture)


# --------------------------------------------------------------------------- #
#  The note                                                                    #
# --------------------------------------------------------------------------- #


@pytest.mark.asyncio
async def test_the_note_has_what_skill_get_gives_and_counts_as_a_use_by_a_person(env, mgr, db):  # noqa: F811
    _write(env.ws_skills / "release-notes", name="Release notes", body="List the merged PRs.",
           ref="the guide", script="echo hi\n")
    await mgr.discover()

    note = await skill_command_note(mgr, "release-notes", None, "s-1")

    assert note.split("\n")[0] == notes.note("skill", "release-notes")
    assert note.endswith("\n" + _text(await skill_get_handler(_ctx(mgr), {"name": "release-notes"})))
    assert "List the merged PRs." in note and "references/guide.md" in note and "run.sh" in note
    uses = await db.get_skill_usage("release-notes")
    assert sorted((u["invoked_by"], u["session_id"]) for u in uses) == [
        ("model", "test-session"), ("user", "s-1"),
    ]


@pytest.mark.asyncio
async def test_the_text_of_a_skill_holds_no_note_and_a_long_id_stands_below(env, mgr, db):  # noqa: F811
    lookalike = notes.note("written", "by Nerve: plan p, implement")
    _write(env.ws_skills / "plain", name="Plain", body=f"Step one.\n{lookalike}")
    _add(env, "alpha")
    await mgr.discover()

    lines = (await skill_command_note(mgr, "plain", None, "s-1")).split("\n")
    assert [line for line in lines if notes.is_note(line)] == [notes.note("skill", "plain")]
    assert notes.defuse(lookalike) in lines
    # A note cannot hold this ID.
    lines = (await skill_command_note(mgr, "@test/alpha", None, "s-1")).split("\n")
    assert lines[:2] == [notes.note("skill"), "@test/alpha"]


@pytest.mark.asyncio
async def test_a_skill_that_cannot_be_used_is_refused_with_the_reason(env, mgr, db):  # noqa: F811
    _write(env.ws_skills / "off", name="Off")
    _add(env, "alpha")
    await mgr.discover()
    await mgr.toggle_skill("off", False)
    held = mgr.session_skill_set()
    _add(env, "beta")
    await mgr.discover()

    async def refusal(skill_id, skill_set=None, manager=mgr) -> str:
        with pytest.raises(SkillCommandError) as e:
            await skill_command_note(manager, skill_id, skill_set, "s-1")
        return str(e.value)

    assert "is turned off" in await refusal("off")
    assert await refusal("unknown") == "There is no skill unknown."
    assert "It is available in a new session." in await refusal("@test/beta", held)
    assert await refusal("off", manager=None) == "Skills are not available."
    for bad in ("../secrets", 7, ["x"]):
        await refusal(bad)
    assert await db.get_skill_usage("off") == []


# --------------------------------------------------------------------------- #
#  Where the message goes                                                      #
# --------------------------------------------------------------------------- #


class _Texts(_Client):
    """Keeps the whole input of each turn."""

    def __init__(self) -> None:
        super().__init__()
        self.inputs: list[str] = []

    async def start_turn(self, turn) -> None:
        self.inputs.append(turn.text)
        await super().start_turn(turn)


async def _send(engine, text: str, note: str | None, actor, **run) -> str:
    with turn_options(note=note):
        return await engine.run(STEER_SID, text, channel="web", origin="web", actor=actor, **run)


@pytest.mark.asyncio
async def test_a_steered_message_takes_its_note_into_the_turn_and_into_the_queue(db, tmp_path):
    """The turn ends before the model reads the message, which then runs as
    a turn of its own, also with the note."""
    client = _Texts()
    engine = await _engine(db, tmp_path, client)
    first = await _first_turn(engine, client, db.system_actor)
    try:
        await _send(engine, "/release-notes v2", "NOTE", db.system_actor, client_msg_id="m2", mode="steer")
        text, _ = client.steered[0]
        assert text.startswith(f"/release-notes v2\n\n[nerve:{notes.key()} time ") and text.endswith("\n\nNOTE")
        client.push(ev.TurnCompleted(native_session_id="native-s", status="interrupted"))
        await client.wait_turns(2)
        assert client.inputs[1].startswith("/release-notes v2\n\n") and "\n\nNOTE" in client.inputs[1]
        assert "NOTE" not in client.inputs[0]
    finally:
        await _settle(client, first)
        await _settle(client, *engine.__dict__.get("_requeue_tasks", set()))
    assert [c for r, c in await _rows(db) if r == "user"] == ["first", "/release-notes v2"]


@pytest.mark.asyncio
async def test_a_queued_message_keeps_its_note_and_gives_it_to_no_other(db, tmp_path):
    client = _Texts()
    engine = await _engine(db, tmp_path, client)
    first = await _first_turn(engine, client, db.system_actor)
    queued = asyncio.create_task(_send(engine, "/release-notes", "NOTE", db.system_actor, client_msg_id="m2"))
    await _until(lambda: len(engine.queue_view(STEER_SID)) == 1)
    after = asyncio.create_task(_send(engine, "thanks", None, db.system_actor, client_msg_id="m3"))
    await _until(lambda: len(engine.queue_view(STEER_SID)) == 2)
    await _settle(client, first, queued, after)
    assert ["NOTE" in text for text in client.inputs] == [False, True, False]


# --------------------------------------------------------------------------- #
#  The WebSocket                                                               #
# --------------------------------------------------------------------------- #


@pytest.fixture
def runs(ws, env, monkeypatch) -> list[tuple[str, str | None]]:  # noqa: F811
    """The runs that the socket starts: the message and the note."""
    from nerve.agent.engine import _current_turn_options

    ws.engine._skill_manager = SkillManager(env.workspace, ws.db)
    seen: list[tuple[str, str | None]] = []

    async def run(**kwargs):
        seen.append((kwargs["user_message"], _current_turn_options().note))
        return ""

    monkeypatch.setattr(ws.engine, "run", run)
    return seen


async def _tick(_socket: _Socket) -> None:
    await asyncio.sleep(0)


@pytest.mark.asyncio
async def test_a_frame_with_a_skill_runs_with_its_instructions(ws, env, runs):  # noqa: F811
    _write(env.ws_skills / "release-notes", name="Release notes", body="List the merged PRs.")
    await ws.engine._skill_manager.discover()
    socket = _Socket(ws.token, [
        {"type": "message", "session_id": SID, "content": "/release-notes v2", "skill": "release-notes"},
        {"type": "message", "session_id": SID, "content": "/release-notes v2"},
        _tick,
    ])
    await ws.endpoint(socket)

    assert [text for text, _ in runs] == ["/release-notes v2"] * 2
    assert "List the merged PRs." in runs[0][1]
    assert runs[1][1] is None
    assert socket.of_type("error") == []


@pytest.mark.asyncio
async def test_a_frame_with_a_skill_that_cannot_be_used_does_not_run(ws, runs):  # noqa: F811
    socket = _Socket(ws.token, [
        {"type": "message", "session_id": SID, "content": "/gone", "skill": "gone", "client_msg_id": "m-1"},
        {"type": "message", "session_id": OTHER, "content": "still here"},
        _tick,
    ])
    await ws.endpoint(socket)

    assert socket.of_type("error") == [{
        "type": "error", "session_id": SID, "error": "There is no skill gone.", "client_msg_id": "m-1",
    }]
    assert [text for text, _ in runs] == ["still here"]

"""``serving_model``: the model that answers a session in place of its own.

The provider can answer a session with another model than the one the session
asks for (a fallback under load) and switch back later. The chat marks both
changes, and the header's model badge follows them: the ``session_status`` of
a bound session carries ``serving_model`` while another model family answers,
and none once the session's own model answers again.

The engine reads it from the observation that change detection keeps. An
observation counts only for the model it was made under, so a model that the
person picks starts without one.
"""

from __future__ import annotations

import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from nerve.agent.engine import AgentEngine, _TurnState

SID = "s1"
OWN = "claude-fable-5"
FALLBACK = "claude-opus-4-8-20260115"
PICKED = "claude-opus-5"


def _engine() -> AgentEngine:
    """An engine with only what serving-model tracking and the session
    status read."""
    engine = AgentEngine.__new__(AgentEngine)
    engine._session_models = {}
    engine._observed_models = {}
    engine._workflows = {}
    engine._live_usage = {}
    engine._agents_cost_base = {}
    engine._backends = {}
    return engine


def _stored(observed: str | None = FALLBACK, under: str | None = OWN) -> dict:
    """The metadata that the last turn of a session left."""
    meta: dict = {"last_usage": {"input_tokens": 1}}
    if observed:
        meta["observed_model"] = observed
    if under:
        meta["observed_under"] = under
    return meta


def _row(model: str = OWN, **stored) -> dict:
    return {"id": SID, "model": model, "metadata": json.dumps(_stored(**stored))}


class TestServingModel:
    def test_a_session_that_another_model_answers_says_which(self):
        assert _engine().serving_model(_row()) == FALLBACK

    @pytest.mark.parametrize("observed", [None, OWN, f"{OWN}-20260601"])
    def test_a_session_that_its_own_model_answers_has_none(self, observed):
        assert _engine().serving_model(_row(observed=observed)) is None

    def test_the_live_observation_wins_over_the_stored_one(self):
        """A change inside a running turn shows before the turn is stored."""
        engine = _engine()
        engine._session_models[SID] = OWN
        engine._observed_models[SID] = FALLBACK
        assert engine.serving_model(_row(observed=OWN)) == FALLBACK

    def test_an_observation_under_another_model_says_nothing(self):
        """The person picked another model after the turn that stored it."""
        assert _engine().serving_model(_row(model=PICKED)) is None

    def test_a_turn_that_runs_at_the_pick_does_not_bring_it_back(self):
        """Its client is still on the previous model: what it observes, and
        what it stores at its end, was made under that one."""
        engine = _engine()
        engine._session_models[SID] = OWN
        engine._observed_models[SID] = FALLBACK
        assert engine.serving_model(_row(model=PICKED)) is None

    @pytest.mark.parametrize("observed", [FALLBACK, "<synthetic>"])
    def test_an_observation_with_no_model_beside_it_says_nothing(self, observed):
        """Stored before the model was kept with it. ``<synthetic>`` is what
        a turn that ended in an API error could store then."""
        assert _engine().serving_model(_row(observed=observed, under=None)) is None


class TestBaselineOfANewClient:
    def test_the_stored_observation_under_the_same_model_is_the_baseline(self):
        engine = _engine()
        engine._restore_observed_model(SID, _stored(), OWN)
        assert engine._observed_models == {SID: FALLBACK}

    def test_a_live_observation_under_the_same_model_stays(self):
        engine = _engine()
        engine._observed_models[SID] = OWN
        engine._restore_observed_model(SID, _stored(), OWN)
        assert engine._observed_models == {SID: OWN}

    @pytest.mark.parametrize("stored", [_stored(), _stored(under=None), {}])
    def test_an_observation_under_another_model_is_dropped(self, stored):
        engine = _engine()
        engine._observed_models[SID] = FALLBACK
        engine._restore_observed_model(SID, stored, PICKED)
        assert engine._observed_models == {}

    @pytest.mark.asyncio
    async def test_after_a_pick_the_next_reply_is_compared_with_the_new_model(self):
        """The pick itself is no serving-model change, and a fallback of the
        new model is one."""
        engine = _engine()
        engine._observed_models[SID] = FALLBACK
        # What the build of a client on the picked model does.
        engine._restore_observed_model(SID, _stored(), PICKED)
        engine._session_models[SID] = PICKED

        with patch("nerve.agent.engine.broadcaster") as bc:
            bc.broadcast_model_changed = AsyncMock()
            st = _TurnState()
            await engine._track_serving_model(SID, f"{PICKED}-20260301", st)
            assert st.ordered_blocks == []
            await engine._track_serving_model(SID, FALLBACK, st)

        assert st.ordered_blocks == [{
            "type": "model_change", "from": f"{PICKED}-20260301",
            "to": FALLBACK, "downgrade": True,
        }]
        assert engine.serving_model(_row(model=PICKED, observed=None, under=None)) == FALLBACK


@pytest.mark.asyncio
async def test_the_status_of_a_bound_session_carries_it(monkeypatch):
    """A client that opens the chat later has missed the change event."""
    from nerve.gateway import server

    monkeypatch.setattr(server, "_engine", _engine())
    sent: list[dict] = []
    websocket = SimpleNamespace(send_json=AsyncMock(side_effect=sent.append))

    await server._send_session_status(websocket, SID, False, _row(), agents={})
    await server._send_session_status(websocket, SID, False, _row(observed=OWN), agents={})

    assert [message["serving_model"] for message in sent] == [FALLBACK, None]

"""How the agent mentions a person and writes a link in Slack.

The prompt names each person of a hosted Slack message as ``<@ID|name>``,
and the channel gateway posts ``<@ID>`` as a mention. A plain ``@name`` is
text that notifies nobody. A Slack session on hosted Slack gets a
"Mentions" line in its Session Context that says so, and the description of
``send_channel_message`` says it for the sessions that post from elsewhere.
Self-hosted Slack shows ``@name`` without the ID and escapes the form, so
its sessions get no line. The line depends on the source and the
configuration only, so the prompt stays static.

Every Slack session, hosted or self-hosted, gets a "Links" line: Markdown
links work in both, and Slack's own ``<url|label>`` form in neither.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from nerve.agent.prompts import (
    SLACK_LINK_NOTE,
    SLACK_MENTION_NOTE,
    build_system_prompt,
    mention_note,
)
from nerve.agent.tools.handlers.notifications import SEND_CHANNEL_MESSAGE_SPEC
from nerve.channels.slack_presentation import _md_to_slack
from nerve.config import NerveConfig, SlackConfig
from tests.test_channel_outbound import _listing_config
from tests.test_preview_prompt import _engine
from tests.test_widget_prompt import _prompt

MENTIONS = "- **Mentions:**"


def _lines(prompt: str) -> list[str]:
    return prompt.splitlines()


def test_the_line_tells_the_form_and_that_a_plain_name_notifies_nobody():
    assert SLACK_MENTION_NOTE.startswith(MENTIONS)
    assert "`<@ID>`" in SLACK_MENTION_NOTE
    assert "`<@ID|name>`" in SLACK_MENTION_NOTE
    assert "`<!subteam^ID>`" in SLACK_MENTION_NOTE
    assert "`<!subteam^ID|name>`" in SLACK_MENTION_NOTE
    assert "notifies nobody" in SLACK_MENTION_NOTE
    assert "`@here`" in SLACK_MENTION_NOTE


def test_only_a_slack_session_on_hosted_slack_gets_the_line():
    assert mention_note("slack", slack_mentions=True) == f"\n{SLACK_MENTION_NOTE}"
    assert mention_note("slack") == ""
    for source in ("web", "api", "telegram", "cron", "wakeup"):
        assert mention_note(source, slack_mentions=True) == "", source


@pytest.mark.parametrize("static", [True, False])
def test_the_line_follows_the_rendering_line(tmp_path: Path, static: bool):
    lines = _lines(build_system_prompt(
        workspace=tmp_path, source="slack", static=static, slack_mentions=True,
    ))
    at = lines.index(SLACK_MENTION_NOTE)
    assert lines[at - 1].startswith("- **Rendering:**")
    assert lines[at + 1] == SLACK_LINK_NOTE
    assert lines[at + 2].startswith("- **Current date:**")


def test_without_the_line_the_prompt_is_byte_identical(tmp_path: Path):
    """Self-hosted Slack, and every other source on hosted Slack."""
    for source in ("slack", "web", "telegram", "cron"):
        plain = build_system_prompt(workspace=tmp_path, source=source)
        assert MENTIONS not in plain, source
        if source != "slack":
            assert build_system_prompt(workspace=tmp_path, source=source, slack_mentions=True) == plain


def test_the_line_follows_the_session_surface_not_the_turn(tmp_path: Path):
    """A wakeup turn of a Slack session is still read in Slack."""
    prompt = build_system_prompt(
        workspace=tmp_path, source="wakeup", rendering_source="slack", slack_mentions=True,
    )
    assert SLACK_MENTION_NOTE in _lines(prompt)


@pytest.mark.parametrize("static", [True, False])
def test_only_a_slack_session_gets_the_links_line(tmp_path: Path, static: bool):
    """On hosted and on self-hosted Slack, by the surface of the session."""
    def prompt(source: str, **kwargs) -> str:
        return build_system_prompt(workspace=tmp_path, source=source, static=static, **kwargs)

    for hosted in (True, False):
        assert _lines(prompt("slack", slack_mentions=hosted)).count(SLACK_LINK_NOTE) == 1
        assert SLACK_LINK_NOTE in _lines(prompt("wakeup", rendering_source="slack", slack_mentions=hosted))
        for source in ("web", "api", "telegram", "cron", "wakeup"):
            assert "- **Links:**" not in prompt(source, slack_mentions=hosted), source


def test_the_links_line_is_true_for_self_hosted_slack():
    assert "`[label](https://…)`" in SLACK_LINK_NOTE
    assert "`<https://…|label>` shows as raw text" in SLACK_LINK_NOTE
    assert _md_to_slack("[label](https://example.com)") == "<https://example.com|label>"
    assert _md_to_slack("https://example.com") == "https://example.com"
    assert _md_to_slack("<https://example.com|label>") == "&lt;https://example.com|label&gt;"


@pytest.mark.parametrize(
    "enabled,mode,usable,hosted",
    [
        (False, "hosted", True, False),
        (True, "socket", True, False),
        (True, "hosted", False, False),   # the runtime builds no hosted channel
        (True, "hosted", True, True),
    ],
)
def test_slack_is_hosted_only_when_the_hosted_channel_runs(enabled, mode, usable, hosted):
    cfg = _listing_config() if usable else NerveConfig()
    cfg.slack = SlackConfig(enabled=enabled, mode=mode)
    assert cfg.slack_hosted is hosted
    assert bool(cfg.listing_channels) is hosted


@pytest.mark.asyncio
async def test_engine_gives_the_line_to_slack_sessions_on_hosted_slack(tmp_path, db):
    engine, backend = _engine(tmp_path, db, None)
    hosted = _listing_config()
    engine.config.slack, engine.config.channels.hosted = hosted.slack, hosted.channels.hosted
    assert engine.config.slack_hosted is True

    assert SLACK_MENTION_NOTE in _lines(await _prompt(engine, backend, "s-slack", "slack"))
    assert MENTIONS not in await _prompt(engine, backend, "s-web", "web")


@pytest.mark.asyncio
async def test_engine_gives_no_line_on_self_hosted_slack(tmp_path, db):
    engine, backend = _engine(tmp_path, db, None)
    engine.config.slack = SlackConfig(enabled=True, mode="socket")
    assert MENTIONS not in await _prompt(engine, backend, "s-slack", "slack")


def test_send_channel_message_tells_how_to_mention_a_person():
    description = SEND_CHANNEL_MESSAGE_SPEC.description
    assert "write <@U0123ABCD> in the text to mention that person" in description
    assert "notifies nobody" in description

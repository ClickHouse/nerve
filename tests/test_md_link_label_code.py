"""Markdown to Telegram HTML and Slack mrkdwn: spans nested inside a link label."""

from nerve.channels.slack_presentation import _md_to_slack
from nerve.channels.telegram import _md_to_tg_html

URL = "https://example.com/pull/1"


def test_code_in_a_link_label_becomes_plain_text():
    # Telegram rejects a code entity inside a link, and the label must not
    # keep the internal placeholder of the code span.
    html = _md_to_tg_html(f"Done: [Speed up `foo()` in bar]({URL})")

    assert html == f'Done: <a href="{URL}">Speed up foo() in bar</a>'
    assert "\x00" not in html


def test_code_in_a_link_label_is_escaped():
    html = _md_to_tg_html(f"[Use `a<b` here]({URL})")

    assert html == f'<a href="{URL}">Use a&lt;b here</a>'


def test_code_outside_a_link_stays_code():
    html = _md_to_tg_html(f"Ran `make` for [the PR]({URL}), then `test`")

    assert html == f'Ran <code>make</code> for <a href="{URL}">the PR</a>, then <code>test</code>'


def test_slack_code_in_a_link_label_becomes_plain_text():
    html = _md_to_slack(f"Done: [Speed up `a<b` in bar]({URL})")

    assert html == f"Done: <{URL}|Speed up a&lt;b in bar>"


def test_slack_code_outside_a_link_stays_code():
    assert _md_to_slack(f"Ran `make` for [the PR]({URL})") == f"Ran `make` for <{URL}|the PR>"

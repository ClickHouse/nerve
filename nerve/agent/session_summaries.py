"""Written summaries of a chat, for the experimental chat page (``ui.experimental``)."""

from __future__ import annotations

from typing import TYPE_CHECKING

from nerve.agent.plan_summary import _api_client_usable

if TYPE_CHECKING:
    from nerve.config import NerveConfig

NO_CREDENTIAL_TEXT = (
    "Summaries need an Anthropic API key, Amazon Bedrock or the local proxy. "
    "A Claude subscription token cannot write them."
)


def unavailable_reason(config: NerveConfig) -> str | None:
    """Why Nerve cannot write summaries with this configuration, as text for
    the person, or ``None`` when it can."""
    return None if _api_client_usable(config) else NO_CREDENTIAL_TEXT

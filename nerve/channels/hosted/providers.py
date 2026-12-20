"""The hosted chat providers: the providers that a hosted channel can serve.

Each :class:`HostedChatProvider` in :data:`HOSTED_CHAT_PROVIDERS` names a
provider, says when the config puts it in hosted mode, reads its switch, and
gives the local settings of its channel. The runtime builds one
:class:`~nerve.channels.hosted.channel.HostedChannel` for each provider that
the config puts in hosted mode, in table order. A provider that the config
does not put in hosted mode has no channel, and the inbox reader rejects its
events.

A provider needs no Slack-shaped config section. A setting that its config
does not have gets the default of :class:`HostedChannelSettings`.

While a provider is switched off, its channel rejects each of its events,
and the inbox reader continues with the events of the other providers. The
gateway keeps the events of every provider in one ordered inbox, so a
channel that took no events would stop the reading for every provider.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Callable
from urllib.parse import parse_qs, urlsplit

from nerve.channels.hosted.contract.model import EMAIL_PROVIDER

if TYPE_CHECKING:
    from nerve.config import ChannelSourceConfig, NerveConfig


# Answers stream into a placeholder message (``partial``) or are posted when
# they are complete (``full``).
STREAM_MODE_PARTIAL = "partial"


@dataclass(frozen=True)
class HostedChannelSettings:
    """The local settings of one hosted chat channel.

    ``stream_mode`` ``partial`` streams an answer into a placeholder message,
    and ``full`` posts it when it is complete. ``allow_outbound`` lets the
    agent post to a conversation that it names, which must also pass
    ``allow_channels`` and ``deny_channels`` when they are set. ``source`` is
    the grant of observed messages; without it, observations are rejected.
    ``typing_reaction`` marks the message that started a turn and
    ``done_reaction`` that the turn completed, each as an emoji or a short
    name; an empty one is not sent.
    """

    stream_mode: str = STREAM_MODE_PARTIAL
    typing_reaction: str = "\U0001f440"
    done_reaction: str = "\u2705"
    allow_outbound: bool = False
    allow_channels: tuple[str, ...] = ()
    deny_channels: tuple[str, ...] = ()
    source: ChannelSourceConfig | None = None


def _no_settings(config: NerveConfig) -> HostedChannelSettings:
    return HostedChannelSettings()


def _no_options() -> dict[str, Any]:
    return {}


@dataclass(frozen=True)
class HostedChatProvider:
    """One chat provider that a hosted channel can serve.

    ``name`` is the provider token of its events and connections, and the
    name of its channel. ``hosted`` says whether the config puts the
    provider in hosted mode; the runtime reads it once, at startup.
    ``switched_on`` and ``settings`` are read for each use, so they follow a
    reload. ``channel_options`` gives the provider's presentation rules, as
    keyword arguments of :class:`~nerve.channels.hosted.channel.HostedChannel`:
    ``is_id``, ``is_channel_id``, ``reaction_names``, ``button_style`` and
    ``message_link``. A provider without them gets the channel's defaults.
    ``subscribes`` says that the gateway
    takes the provider's events only for an agent whose ``subscriptions``
    frame names the provider. While such a provider is switched on, the
    frame carries an entry with its name and no filters; while it is off,
    the frame leaves it out, and the gateway refuses its events before it
    stores them. ``outbound_setting`` names the config key that lets the
    agent post to a conversation that it names (``allow_outbound`` of the
    settings), for the text of a refusal. It is empty for a provider without
    such a key, which never allows it. ``direct_threads`` says that the
    direct conversations of the provider have threads. A top-level message
    of a direct conversation then roots its own thread, as in a channel: it
    has the target and the session key of that thread, and the answer goes
    into the thread. Without it, a direct conversation is one target with
    one session key. ``names_authors`` says that the text of a message of
    the provider does not say who wrote it. The text of each turn then
    starts with a line that names the author
    (:func:`~nerve.channels.hosted.channel.author_note`), and the target of
    the message while the agent may post to a conversation that it names. A
    provider whose messages name their author in the text, as a mail does,
    leaves it off.
    """

    name: str
    hosted: Callable[[NerveConfig], bool]
    switched_on: Callable[[NerveConfig], bool]
    settings: Callable[[NerveConfig], HostedChannelSettings] = _no_settings
    channel_options: Callable[[], dict[str, Any]] = _no_options
    subscribes: bool = False
    outbound_setting: str = ""
    direct_threads: bool = False
    names_authors: bool = False


# ---------------------------------------------------------------------- #
#  Slack                                                                  #
# ---------------------------------------------------------------------- #


def _slack_hosted(config: NerveConfig) -> bool:
    return config.slack.mode == "hosted"


def _slack_switched_on(config: NerveConfig) -> bool:
    return bool(config.slack.enabled and config.slack.mode == "hosted")


def _slack_settings(config: NerveConfig) -> HostedChannelSettings:
    slack = config.slack
    return HostedChannelSettings(
        stream_mode=slack.stream_mode,
        typing_reaction=slack.typing_reaction,
        done_reaction=slack.done_reaction,
        allow_outbound=slack.allow_outbound,
        allow_channels=tuple(slack.allow_channels or ()),
        deny_channels=tuple(slack.deny_channels or ()),
        source=slack.source,
    )


# A Slack channel ID as the channel gateway takes it: a public (C) or a
# private (G) channel, then 1 to 30 capital letters and digits.
_SLACK_CHANNEL_ID = re.compile(r"[CG][A-Z0-9]{1,30}")


def _slack_channel_id(value: str) -> bool:
    """Whether *value* is the ID of a public or private Slack channel."""
    return _SLACK_CHANNEL_ID.fullmatch(value) is not None


# The path of a link to a Slack message: the conversation, then ``p`` and the
# digits of the message ID, whose last six follow the dot of the ID.
_SLACK_MESSAGE_PATH = re.compile(r"/archives/([A-Z0-9]+)/p([0-9]+)([0-9]{6})")
# The ID of a thread's root message, as the ``thread_ts`` of a link gives it.
_SLACK_MESSAGE_ID = re.compile(r"[0-9]+\.[0-9]{6}")


def _slack_message_link(link: str) -> str | None:
    """The target ``<conversation>:<thread>`` that a Slack message link names, or ``None``.

    A link is ``https://<workspace>.slack.com/archives/<conversation>/p<digits>``,
    and the ID of its message is the digits with a dot before the last six.
    The link of a reply also carries the root of its thread, as
    ``?thread_ts=<ID>&cid=<conversation>``. The thread is that root, else the
    linked message itself, which then roots its own thread. Any other text
    gives ``None``.
    """
    try:
        parts = urlsplit(link)
    except ValueError:
        return None
    path = _SLACK_MESSAGE_PATH.fullmatch(parts.path)
    if parts.scheme != "https" or not (parts.hostname or "").endswith(".slack.com") or path is None:
        return None
    conversation, seconds, fraction = path.groups()
    roots = parse_qs(parts.query).get("thread_ts")
    if roots is None:
        return f"{conversation}:{seconds}.{fraction}"
    if len(roots) != 1 or _SLACK_MESSAGE_ID.fullmatch(roots[0]) is None:
        return None
    return f"{conversation}:{roots[0]}"


def _slack_channel_options() -> dict[str, Any]:
    """Slack IDs and channel IDs, short reaction names, the button styles of
    notification cards, and the links of messages.

    The config does not choose the conversation of a card: the gateway posts
    it in the agent's notification channel, which an admin sets in the
    control plane.
    """
    from nerve.channels.slack import is_slack_id
    from nerve.channels.slack_presentation import approval_style, slack_emoji_by_name

    return {
        "is_id": is_slack_id,
        "is_channel_id": _slack_channel_id,
        "reaction_names": slack_emoji_by_name(),
        "button_style": approval_style,
        "message_link": _slack_message_link,
    }


SLACK = HostedChatProvider(
    name="slack",
    hosted=_slack_hosted,
    switched_on=_slack_switched_on,
    settings=_slack_settings,
    channel_options=_slack_channel_options,
    outbound_setting="slack.allow_outbound",
    direct_threads=True,
    names_authors=True,
)


# ---------------------------------------------------------------------- #
#  Email                                                                  #
# ---------------------------------------------------------------------- #


def email_hosted(config: NerveConfig) -> bool:
    """Whether the config gives Nerve an email channel.

    Email has no mode of its own: the channel gateway is the only way that
    mail arrives, so usable ``channels.hosted`` settings give the channel,
    also while ``email.enabled`` is false. A reload can then switch email on
    without a restart.
    """
    return not config.channels.hosted.problems()


def _email_switched_on(config: NerveConfig) -> bool:
    return bool(config.email.enabled)


def email_warning(config: NerveConfig) -> str | None:
    """Why ``email.enabled`` gives no email channel, or ``None``.

    ``None`` also while email is switched off. Nerve logs the text at
    startup, and ``nerve doctor`` shows it.
    """
    if not config.email.enabled:
        return None
    problems = config.channels.hosted.problems()
    if not problems:
        return None
    return (
        "email.enabled is set, but mail comes only through the channel gateway and the "
        f"channels.hosted settings are not usable ({'; '.join(problems)}); no email channel "
        "is registered"
    )


# The mail that members of the agent send to its address. Each mail is a
# direct conversation of its own sender and thread. The gateway announces the
# connection's behaviour: Nerve posts no answer, and the conversation keeps
# its session. Email has no settings of its own, refuses its events while it
# is switched off, and the gateway takes mail only for a subscribed agent.
EMAIL = HostedChatProvider(
    name=EMAIL_PROVIDER,
    hosted=email_hosted,
    switched_on=_email_switched_on,
    subscribes=True,
)

# Every hosted chat provider, in the order of their channels.
HOSTED_CHAT_PROVIDERS: tuple[HostedChatProvider, ...] = (SLACK, EMAIL)


def hosted_chat_providers(config: NerveConfig) -> list[HostedChatProvider]:
    """The providers that *config* puts in hosted mode, in table order.

    A provider that is switched off is included: its channel reads the
    switch for each event.
    """
    return [provider for provider in HOSTED_CHAT_PROVIDERS if provider.hosted(config)]


__all__ = [
    "EMAIL",
    "HOSTED_CHAT_PROVIDERS",
    "SLACK",
    "STREAM_MODE_PARTIAL",
    "HostedChannelSettings",
    "HostedChatProvider",
    "email_hosted",
    "email_warning",
    "hosted_chat_providers",
]

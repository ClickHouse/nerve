"""Target-addressed delivery — who may post where, unprompted.

Every other outbound path answers a person who wrote in first, so the
destination comes from their message. Here the agent names it, which makes
the destination the thing that has to be authorized. The policy seam is
``BaseChannel.authorize_outbound``: the router asks, the channel decides.

Covers the Slack write policy, the default refusal every other channel
inherits, the router guard on ``deliver``/``deliver_addressed`` and its
resolution of a target before the check, the ``send_channel_message``
handler that reports a refusal's reason, and the answers of
``list_channel_conversations`` and ``read_channel_messages`` that need no
gateway.

What is *not* here is anything that turns on Slack's own answer: whether a
grant written against a channel name matches what ``conversations.info``
calls it, and whether an authorized send arrives. A fixture returning
``{"name": "general"}`` proves only that the test knows what the code reads.
Those live in ``TestAddressedDelivery`` in :mod:`tests.test_slack_live`,
against a real workspace. Kept here: the branches that are pure, the failures
that have to be injected, and the paths a live test cannot provoke.
"""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest

from nerve.agent.backends.base import config_excluded_tools
from nerve.agent.tools.handlers.notifications import (
    delete_channel_message_handler,
    list_channel_conversations_handler,
    read_channel_messages_handler,
    send_channel_message_handler,
)
from nerve.agent.tools.registry import ToolContext
from nerve.channels.access import Decision
from nerve.channels.base import BaseChannel, ChannelCapability, OutboundRefused
from nerve.channels.router import ChannelRouter
from nerve.channels.slack import SlackChannel
from nerve.channels.hosted.channel import MessagesRead
from nerve.channels.hosted.contract.model import ConversationReference
from nerve.config import HostedChannelsConfig, NerveConfig, SlackConfig

pytestmark = pytest.mark.asyncio


# ---------------------------------------------------------------------- #
#  Doubles                                                                #
# ---------------------------------------------------------------------- #


class _PlainChannel(BaseChannel):
    """A channel that never overrode ``authorize_outbound``."""

    def __init__(self, name: str = "plain"):
        self._name = name
        self.sent: list[tuple[str, str]] = []

    @property
    def name(self) -> str:
        return self._name

    @property
    def capabilities(self) -> ChannelCapability:
        return ChannelCapability.SEND_TEXT

    async def start(self) -> None:
        pass

    async def stop(self) -> None:
        pass

    async def send(self, message) -> None:
        self.sent.append((message.target, message.text))


def _slack(**slack_kwargs) -> SlackChannel:
    """A Slack channel with a stub transport, ready to authorize.

    ``allow_outbound`` defaults on here so each test states only the policy
    it is about; the switch itself is covered by TestOutboundSwitch.
    """
    slack_kwargs.setdefault("allow_outbound", True)
    cfg = NerveConfig()
    cfg.slack = SlackConfig(
        enabled=True,
        bot_token="xoxb-test",
        app_token="xapp-test",
        **slack_kwargs,
    )
    channel = SlackChannel(cfg, router=MagicMock())
    channel._web = MagicMock()
    channel._web.chat_postMessage = AsyncMock(return_value={"ts": "1.1"})
    channel._web.conversations_info = AsyncMock(
        return_value={"channel": {"name": "general"}},
    )
    channel._state = "running"
    return channel


def _listing_config() -> NerveConfig:
    """A config with hosted Slack on and usable ``channels.hosted`` settings."""
    cfg = NerveConfig()
    cfg.slack = SlackConfig(enabled=True, mode="hosted")
    cfg.channels.hosted = HostedChannelsConfig(
        gateway_jwks_file=Path("/srv/gateway/jwks.json"),
        tenant_id="6f1d3a2c-0b4e-4f7a-9c1d-2e5b8a3f7c04",
        agent_id="b28c5e91-7d4a-4c3b-8f61-0a9e2d4b6c17",
    )
    return cfg


# ---------------------------------------------------------------------- #
#  Slack write policy                                                     #
# ---------------------------------------------------------------------- #


class TestSlackAuthorizeOutbound:
    async def test_a_denied_conversation_is_refused(self, caplog):
        channel = _slack(allow_channels=["*"], deny_channels=["C0999ZZZZ"])

        with caplog.at_level("INFO"):
            verdict = await channel.authorize_outbound("C0999ZZZZ")

        assert not verdict.allowed
        # Coarse to the agent, specific to the log.
        assert "C0999ZZZZ" not in verdict.reason
        assert "deny pattern" in caplog.text

    async def test_a_group_dm_is_refused(self):
        # A `G` is ambiguous: legacy private channel or multi-person DM.
        # Refusing only `D` would let a group DM in through the door
        # marked "no unsolicited DMs".
        channel = _slack(allow_channels=["*"])
        channel._web.conversations_info = AsyncMock(
            return_value={"channel": {"is_mpim": True}},
        )

        verdict = await channel.authorize_outbound("G0123ABCD")

        assert not verdict.allowed
        assert "direct message" in verdict.reason

    async def test_a_private_channel_is_allowed(self):
        # The other half of the same ambiguity: a real `G` private channel
        # must still work.
        channel = _slack(allow_channels=["G0123ABCD"])
        channel._web.conversations_info = AsyncMock(
            return_value={"channel": {"name": "private-eng", "is_mpim": False}},
        )

        verdict = await channel.authorize_outbound("G0123ABCD")

        assert verdict.allowed

    async def test_an_unknowable_conversation_kind_fails_closed(self):
        channel = _slack(allow_channels=["*"])
        channel._web.conversations_info = AsyncMock(side_effect=RuntimeError("boom"))

        verdict = await channel.authorize_outbound("G0123ABCD")

        assert not verdict.allowed
        assert "could not establish" in verdict.reason

    async def test_a_conversation_name_is_not_a_target(self):
        # Targets are ids. Accepting a name would make the destination
        # depend on a lookup the caller does not control.
        channel = _slack(allow_channels=["general"])

        verdict = await channel.authorize_outbound("general")

        assert not verdict.allowed
        assert "not a name" in verdict.reason

    async def test_a_malformed_id_is_refused(self):
        channel = _slack(allow_channels=["*"])

        verdict = await channel.authorize_outbound("Cx")

        assert not verdict.allowed

    async def test_a_refusal_does_not_name_the_pattern_or_channel(self):
        # The reason goes back to the agent, which may repeat it into a
        # chat. The detail belongs in the log, not the reply.
        channel = _slack(allow_channels=["*"], deny_channels=["secret-*"])
        channel._web.conversations_info = AsyncMock(
            return_value={"channel": {"name": "secret-payroll"}},
        )

        verdict = await channel.authorize_outbound("C0123ABCD")

        assert not verdict.allowed
        assert "secret-payroll" not in verdict.reason
        assert "secret-*" not in verdict.reason

    async def test_a_direct_message_is_refused(self):
        # An inbound DM comes from someone who chose to write. An outbound
        # one does not, and allow_direct_messages never authorized a
        # recipient the agent picks for itself.
        channel = _slack(allow_channels=["*"], allow_direct_messages=True)

        verdict = await channel.authorize_outbound("D0123ABCD")

        assert not verdict.allowed
        assert "direct message" in verdict.reason

    async def test_no_allow_channels_refuses_everything(self):
        # The empty PatternGate allows all comers, which is right for an
        # inbound check that already ran the user gate and wrong here:
        # there is no sender to have vetted. Without an explicit grant
        # there is no approved destination at all.
        channel = _slack(allow_users=["U0123ABCD"])

        verdict = await channel.authorize_outbound("C0123ABCD")

        assert not verdict.allowed
        assert "slack.allow_channels" in verdict.reason

    async def test_an_allowed_user_does_not_grant_a_channel(self):
        # allow_users says who may drive the agent, not where it may
        # broadcast. Reading it as a write grant would hand every
        # conversation the bot sits in to a cron run.
        channel = _slack(allow_users=["*"], deny_channels=["C0999ZZZZ"])

        verdict = await channel.authorize_outbound("C0123ABCD")

        assert not verdict.allowed

    async def test_a_refusal_costs_no_slack_api_call(self):
        channel = _slack()

        await channel.authorize_outbound("C0123ABCD")

        channel._web.conversations_info.assert_not_awaited()

    async def test_a_user_id_is_not_a_conversation(self):
        channel = _slack(allow_channels=["*"])

        verdict = await channel.authorize_outbound("U0123ABCD")

        assert not verdict.allowed
        assert "not a Slack conversation id" in verdict.reason

    async def test_an_empty_target_is_refused(self):
        channel = _slack(allow_channels=["*"])

        verdict = await channel.authorize_outbound("")

        assert not verdict.allowed
        assert "no Slack conversation id" in verdict.reason


class TestOutboundSwitch:
    async def test_addressed_delivery_is_off_by_default(self):
        # allow_channels is set by nearly every Slack deployment for inbound
        # access. Deriving writes from it alone would hand every cron run a
        # megaphone into those channels the moment this shipped.
        channel = _slack(allow_channels=["C0123ABCD"], allow_outbound=False)

        verdict = await channel.authorize_outbound("C0123ABCD")

        assert not verdict.allowed
        assert "slack.allow_outbound" in verdict.reason

    async def test_the_switch_does_not_widen_where_writes_may_go(self):
        # On, but the conversation is still not granted: the switch enables
        # the capability, allow_channels still bounds it.
        channel = _slack(allow_channels=["C0123ABCD"], allow_outbound=True)

        verdict = await channel.authorize_outbound("C0999ZZZZ")

        assert not verdict.allowed

    async def test_the_switch_alone_grants_nothing(self):
        channel = _slack(allow_outbound=True)

        verdict = await channel.authorize_outbound("C0123ABCD")

        assert not verdict.allowed
        assert "slack.allow_channels" in verdict.reason


class TestToolVisibility:
    """The tool is offered only where it could succeed.

    Outbound is off by default and Slack is off by default, so on an
    ordinary install the tool would otherwise be advertised, tried, and
    refused, costing a turn to learn that. Its description also names
    allow_channels as the remaining condition, which is only true once the
    switch is on.
    """

    @pytest.mark.parametrize(
        "enabled,outbound,offered",
        [
            (False, False, False),
            (True, False, False),
            (False, True, False),   # nothing running to post through
            (True, True, True),
        ],
    )
    def test_the_gate_needs_a_running_channel_and_the_switch(
        self, enabled, outbound, offered,
    ):
        cfg = NerveConfig()
        cfg.slack = SlackConfig(enabled=enabled, allow_outbound=outbound)

        assert bool(cfg.outbound_channels) is offered
        excluded = config_excluded_tools(cfg)
        assert ("send_channel_message" not in excluded) is offered

    def test_the_registry_still_holds_it(self):
        # The gate is per session, not per registry: an install that turns
        # outbound on mid-run gets the tool at the next session.
        from nerve.agent.tools import build_default_registry

        assert "send_channel_message" in build_default_registry()
        assert "list_channel_conversations" in build_default_registry()
        assert "read_channel_messages" in build_default_registry()

    @pytest.mark.parametrize(
        "enabled,mode,usable,offered",
        [
            (False, "hosted", True, False),
            (True, "socket", True, False),    # a self-hosted channel cannot list
            (True, "hosted", False, False),   # the runtime builds no hosted channel
            (True, "hosted", True, True),
        ],
    )
    def test_the_list_tool_needs_a_channel_that_can_list(self, enabled, mode, usable, offered):
        cfg = _listing_config() if usable else NerveConfig()
        cfg.slack = SlackConfig(enabled=enabled, mode=mode)

        assert bool(cfg.listing_channels) is offered
        assert ("list_channel_conversations" not in config_excluded_tools(cfg)) is offered
        # The same channel reads messages, so the read tool is offered with the list tool.
        assert ("read_channel_messages" not in config_excluded_tools(cfg)) is offered
        # Listing does not need the outbound switch.
        assert "send_channel_message" in config_excluded_tools(cfg)


class TestDefaultRefusal:
    async def test_a_channel_without_an_override_refuses(self):
        verdict = await _PlainChannel().authorize_outbound("anything")

        assert not verdict.allowed
        assert "addressed delivery" in verdict.reason


# ---------------------------------------------------------------------- #
#  Router guard                                                           #
# ---------------------------------------------------------------------- #


class TestRouterDeliver:
    async def test_the_caller_target_is_used_verbatim(self):
        # The whole point of this path: a session's last inbound message
        # must never redirect a delivery the caller addressed itself.
        router = ChannelRouter(MagicMock())
        channel = _slack(allow_channels=["C0123ABCD"])
        router.register(channel)
        router._message_context["s1"] = {
            "channel_name": "slack",
            "target": "C0999ZZZZ",
            "message_id": "1.0",
        }

        await router.deliver_addressed("slack", "C0123ABCD", "hello", "s1")

        assert channel._web.chat_postMessage.await_args.kwargs["channel"] == "C0123ABCD"

    async def test_the_verdict_names_the_thread_of_the_posted_message(self):
        router = ChannelRouter(MagicMock())
        router.register(_slack(allow_channels=["C0123ABCD"]))

        verdict = await router.deliver_addressed("slack", "C0123ABCD", "hello")

        assert verdict.thread_target == "C0123ABCD:1.1"

    async def test_a_refused_target_is_not_sent_to(self):
        router = ChannelRouter(MagicMock())
        channel = _slack(allow_channels=["C0123ABCD"])
        router.register(channel)

        verdict = await router.deliver_addressed("slack", "C0999ZZZZ", "hello")

        assert not verdict.allowed
        channel._web.chat_postMessage.assert_not_awaited()

    async def test_deliver_refuses_a_channel_that_never_opted_in(self):
        router = ChannelRouter(MagicMock())
        channel = _PlainChannel(name="plain")
        router.register(channel)

        await router.deliver("plain", "somewhere", "hello")

        assert channel.sent == []

    async def test_an_unknown_channel_is_refused(self):
        router = ChannelRouter(MagicMock())

        verdict = await router.deliver_addressed("nope", "C0123ABCD", "hello")

        assert not verdict.allowed
        assert "unknown channel" in verdict.reason

    async def test_a_transport_failure_is_not_reported_as_a_refusal(self):
        # "the policy said no" and "Slack was down" are different answers,
        # and only one of them is worth changing the config over.
        router = ChannelRouter(MagicMock())
        channel = _slack(allow_channels=["C0123ABCD"])
        channel._web.chat_postMessage = AsyncMock(side_effect=RuntimeError("boom"))
        router.register(channel)

        with pytest.raises(RuntimeError):
            await router.deliver_addressed("slack", "C0123ABCD", "hello")


class TestAlsoToChannel:
    """A reply in a thread that the thread's channel shows as well."""

    async def test_the_reply_asks_slack_to_show_it_in_the_channel(self):
        router = ChannelRouter(MagicMock())
        channel = _slack(allow_channels=["C0123ABCD"])
        router.register(channel)

        verdict = await router.deliver_addressed("slack", "C0123ABCD:1.0", "hello", also_to_channel=True)

        posted = channel._web.chat_postMessage.await_args.kwargs
        assert verdict.allowed and verdict.thread_target == "C0123ABCD:1.0"
        assert (posted["thread_ts"], posted["reply_broadcast"]) == ("1.0", True)

    async def test_a_reply_without_the_option_asks_for_nothing(self):
        router = ChannelRouter(MagicMock())
        channel = _slack(allow_channels=["C0123ABCD"])
        router.register(channel)

        await router.deliver_addressed("slack", "C0123ABCD:1.0", "hello")

        assert "reply_broadcast" not in channel._web.chat_postMessage.await_args.kwargs

    async def test_a_target_without_a_thread_is_refused_and_nothing_is_sent(self):
        router = ChannelRouter(MagicMock())
        channel = _slack(allow_channels=["C0123ABCD"])
        router.register(channel)

        verdict = await router.deliver_addressed("slack", "C0123ABCD", "hello", also_to_channel=True)

        assert not verdict.allowed and "names a thread" in verdict.reason
        assert verdict.resolved_target == "C0123ABCD"
        channel._web.chat_postMessage.assert_not_awaited()

    async def test_only_the_first_part_of_a_long_reply_is_shown_in_the_channel(self):
        router = ChannelRouter(MagicMock())
        channel = _slack(allow_channels=["C0123ABCD"])
        router.register(channel)

        await router.deliver_addressed(
            "slack", "C0123ABCD:1.0", "\n".join(["line " * 100] * 20), also_to_channel=True,
        )

        calls = [call.kwargs for call in channel._web.chat_postMessage.await_args_list]
        assert len(calls) > 1
        assert [call.get("reply_broadcast", False) for call in calls] == [True] + [False] * (len(calls) - 1)
        assert {call["thread_ts"] for call in calls} == {"1.0"}

    async def test_a_channel_that_cannot_do_it_refuses_before_it_resolves_the_target(self):
        router = ChannelRouter(MagicMock())
        channel = _ResolvingChannel()
        router.register(channel)

        verdict = await router.deliver_addressed("resolving", "#deploys:1.1", "hello", also_to_channel=True)

        assert not verdict.allowed
        assert verdict.reason == "resolving cannot show a reply in the channel as well"
        assert channel.authorized == channel.sent == []


class _ResolvingChannel(_PlainChannel):
    """A channel that resolves ``#deploys`` and allows every resolved target but one."""

    def __init__(self) -> None:
        super().__init__(name="resolving")
        self.authorized: list[str] = []

    async def resolve_target(self, target: str) -> str:
        if target == "#missing":
            raise OutboundRefused("no channel named #missing")
        if target == "#down":
            raise RuntimeError("gateway down")
        return target.replace("#deploys", "C_FIXTURE_DEPLOYS")

    async def authorize_outbound(self, target: str) -> Decision:
        self.authorized.append(target)
        return Decision(target != "C_FIXTURE_DENIED", "checked")


class TestTargetResolution:
    async def test_the_resolved_target_is_authorized_and_sent_to(self):
        router = ChannelRouter(MagicMock())
        channel = _ResolvingChannel()
        router.register(channel)

        verdict = await router.deliver_addressed("resolving", "#deploys:1.1", "hello")

        assert verdict.allowed and verdict.resolved_target == "C_FIXTURE_DEPLOYS:1.1"
        assert channel.authorized == ["C_FIXTURE_DEPLOYS:1.1"]
        assert channel.sent == [("C_FIXTURE_DEPLOYS:1.1", "hello")]

    async def test_a_target_that_does_not_resolve_is_a_refusal_without_a_check(self, caplog):
        router = ChannelRouter(MagicMock())
        channel = _ResolvingChannel()
        router.register(channel)

        with caplog.at_level("INFO"):
            verdict = await router.deliver_addressed("resolving", "#missing", "hello")

        assert not verdict.allowed and verdict.reason == "no channel named #missing"
        assert channel.authorized == channel.sent == []
        # The reason holds the name that the caller wrote; the log does not.
        assert "#missing" not in caplog.text

    async def test_a_refused_resolved_target_names_what_it_resolved_to(self):
        router = ChannelRouter(MagicMock())
        channel = _ResolvingChannel()
        router.register(channel)

        verdict = await router.deliver_addressed("resolving", "C_FIXTURE_DENIED", "hello")

        assert not verdict.allowed and verdict.resolved_target == "C_FIXTURE_DENIED"
        assert channel.sent == []

    async def test_a_failed_resolution_propagates(self):
        router = ChannelRouter(MagicMock())
        router.register(_ResolvingChannel())

        with pytest.raises(RuntimeError):
            await router.deliver_addressed("resolving", "#down", "hello")

    async def test_cron_delivery_resolves_too(self):
        router = ChannelRouter(MagicMock())
        channel = _ResolvingChannel()
        router.register(channel)

        await router.deliver("resolving", "#deploys", "hello")

        assert channel.sent == [("C_FIXTURE_DEPLOYS", "hello")]

    async def test_a_channel_without_names_keeps_the_target(self):
        assert await _PlainChannel().resolve_target("#deploys") == "#deploys"
        router = ChannelRouter(MagicMock())
        channel = _slack(allow_channels=["*"])
        router.register(channel)

        verdict = await router.deliver_addressed("slack", "#general", "hello")

        assert not verdict.allowed and "not a name" in verdict.reason
        channel._web.chat_postMessage.assert_not_awaited()


# ---------------------------------------------------------------------- #
#  Tool handler                                                           #
# ---------------------------------------------------------------------- #


def _ctx(decision) -> ToolContext:
    engine = MagicMock()
    engine.router.deliver_addressed = AsyncMock(return_value=decision)
    return ToolContext(session_id="s1", engine=engine)


class TestSendChannelMessageHandler:
    @pytest.mark.parametrize(("ids", "expected"), [
        (("1.2",), "message 1.2"),
        (("1.2", "1.3"), "messages 1.2, 1.3"),
    ])
    async def test_the_answer_names_each_post_separately_from_the_thread(self, ids, expected):
        ctx = _ctx(Decision(True, thread_target="C1:1.1", sent_ids=ids))
        result = await send_channel_message_handler(ctx, {"channel": "slack", "target": "C1:1.1", "text": "hi"})
        assert result.content[0]["text"] == (
            f"Message sent to slack target C1:1.1 as {expected}. To reply in its thread, use target C1:1.1."
        )

    async def test_also_to_channel_reaches_the_router_and_the_answer_says_so(self):
        ctx = _ctx(Decision(True, thread_target="C1:1.1", sent_ids=("1.2",)))

        result = await send_channel_message_handler(
            ctx, {"channel": "slack", "target": "C1:1.1", "text": "hi", "also_to_channel": True},
        )

        assert ctx.engine.router.deliver_addressed.await_args.kwargs["also_to_channel"] is True
        assert result.content[0]["text"] == (
            "Message sent to slack target C1:1.1 as message 1.2. The channel shows it as well. "
            "To reply in its thread, use target C1:1.1."
        )

    @pytest.mark.parametrize("arguments", [{}, {"also_to_channel": False}, {"also_to_channel": None}])
    async def test_the_option_is_off_unless_it_is_true(self, arguments):
        ctx = _ctx(Decision(True, thread_target="C1:1.1", sent_ids=("1.2",)))

        result = await send_channel_message_handler(
            ctx, {"channel": "slack", "target": "C1:1.1", "text": "hi", **arguments},
        )

        assert ctx.engine.router.deliver_addressed.await_args.kwargs["also_to_channel"] is False
        assert "The channel shows it" not in result.content[0]["text"]

    @pytest.mark.parametrize("value", ["false", "true", 1, 0])
    async def test_an_option_that_is_not_a_boolean_sends_nothing(self, value):
        # Read as a truth value, the text "false" would post to a whole channel.
        ctx = _ctx(Decision(True, "ok"))

        result = await send_channel_message_handler(
            ctx, {"channel": "slack", "target": "C1:1.1", "text": "hi", "also_to_channel": value},
        )

        assert result.is_error and "also_to_channel must be true or false" in result.content[0]["text"]
        ctx.engine.router.deliver_addressed.assert_not_awaited()

    async def test_a_refusal_reports_the_reason(self):
        ctx = _ctx(Decision(False, "channel general (C1) is not on the allow list"))

        result = await send_channel_message_handler(
            ctx, {"channel": "slack", "target": "C0123ABCD", "text": "hi"},
        )

        text = result.content[0]["text"]
        assert "Refused" in text
        assert "not on the allow list" in text
        assert not result.is_error

    async def test_a_transport_failure_is_reported(self):
        engine = MagicMock()
        engine.router.deliver_addressed = AsyncMock(side_effect=RuntimeError("boom"))
        ctx = ToolContext(session_id="s1", engine=engine)

        result = await send_channel_message_handler(
            ctx, {"channel": "slack", "target": "C0123ABCD", "text": "hi"},
        )

        assert "Failed" in result.content[0]["text"]

    @pytest.mark.parametrize(
        "args,missing",
        [
            ({"channel": "", "target": "C1", "text": "hi"}, "channel"),
            ({"channel": "slack", "target": "  ", "text": "hi"}, "target"),
            ({"channel": "slack", "target": "C1", "text": "  "}, "text"),
        ],
    )
    async def test_a_missing_field_is_named(self, args, missing):
        ctx = _ctx(Decision(True, "ok"))

        result = await send_channel_message_handler(ctx, args)

        assert missing in result.content[0]["text"]
        ctx.engine.router.deliver_addressed.assert_not_awaited()

    async def test_no_engine_is_reported(self):
        result = await send_channel_message_handler(
            ToolContext(session_id="s1"),
            {"channel": "slack", "target": "C1", "text": "hi"},
        )

        assert "Engine not available" in result.content[0]["text"]

    async def test_a_failed_lookup_says_that_nothing_was_sent(self):
        from nerve.channels.hosted.operations import OperationFailed

        texts = {}
        for kind in ("conversation_lookup", "send"):
            engine = MagicMock()
            engine.router.deliver_addressed = AsyncMock(side_effect=OperationFailed(kind, "unavailable"))
            result = await send_channel_message_handler(
                ToolContext(session_id="s1", engine=engine),
                {"channel": "slack", "target": "#deploys", "text": "hi"},
            )
            assert result.is_error
            texts[kind] = result.content[0]["text"]

        assert texts["conversation_lookup"] == (
            "Failed to send message on slack: conversation_lookup operation unavailable. Nothing was sent."
        )
        assert "earlier parts of it may already have been posted" in texts["send"]

    async def test_the_answer_names_the_resolved_target(self):
        sent = _ctx(Decision(True, "ok", resolved_target="C_FIXTURE_DEPLOYS"))
        refused = _ctx(Decision(False, "not approved", resolved_target="C_FIXTURE_DEPLOYS"))
        unchanged = _ctx(Decision(True, "ok", resolved_target="C0123ABCD"))

        texts = [
            (await send_channel_message_handler(
                ctx, {"channel": "slack", "target": target, "text": "hi"},
            )).content[0]["text"]
            for ctx, target in ((sent, "#deploys"), (refused, "#deploys"), (unchanged, "C0123ABCD"))
        ]

        assert texts[0] == "Message sent to slack target #deploys (C_FIXTURE_DEPLOYS)."
        assert texts[1].startswith("Refused: cannot send to slack target #deploys (C_FIXTURE_DEPLOYS)")
        assert texts[2] == "Message sent to slack target C0123ABCD."


class TestDeleteChannelMessageHandler:
    async def test_other_transports_cannot_use_placeholder_cleanup(self):
        engine = MagicMock()
        ctx = ToolContext(session_id="s1", engine=engine, config=_listing_config())
        for name, channel in [("slack", _slack()), ("telegram", MagicMock()), ("email", MagicMock())]:
            engine.router.get_channel.return_value = channel
            channel.delete_message = AsyncMock()
            result = await delete_channel_message_handler(ctx, {"channel": name, "target": "C1", "message_id": "1.2"})
            assert not result.is_error and "cannot delete messages" in result.content[0]["text"]
            channel.delete_message.assert_not_awaited()

    @pytest.mark.parametrize("field", ["channel", "target", "message_id"])
    async def test_a_blank_field_cannot_trigger_deletion(self, field):
        ctx = ToolContext(session_id="s1", engine=MagicMock(), config=_listing_config())
        args = {"channel": "slack", "target": "C1", "message_id": "1.2", field: " "}
        result = await delete_channel_message_handler(ctx, args)
        assert result.is_error and f"{field} is required" in result.content[0]["text"]
        ctx.engine.router.get_channel.assert_not_called()


class TestListChannelConversationsHandler:
    @staticmethod
    def ctx(channel, config: NerveConfig | None = None) -> ToolContext:
        engine = MagicMock()
        engine.router.get_channel = MagicMock(return_value=channel)
        return ToolContext(session_id="s1", engine=engine, config=config or _listing_config())

    @staticmethod
    async def text(ctx: ToolContext, channel: str = "slack") -> tuple[str, bool]:
        result = await list_channel_conversations_handler(ctx, {"channel": channel})
        return result.content[0]["text"], result.is_error

    @staticmethod
    def listing(*names: str) -> MagicMock:
        channel = MagicMock()
        channel.list_conversations = AsyncMock(return_value=[
            ConversationReference(id=f"C0ROOM{n:04d}", kind="channel", display_name=name)
            for n, name in enumerate(names)
        ])
        return channel

    async def test_a_channel_that_cannot_list_gets_a_plain_answer(self):
        text, is_error = await self.text(self.ctx(_slack(), NerveConfig()))

        assert (text, is_error) == ("The slack channel cannot list its conversations.", False)

    async def test_a_provider_that_the_config_does_not_list_is_not_asked(self):
        """A hosted channel of another provider, such as email, has the method too."""
        channel = self.listing("deploys")

        text, is_error = await self.text(self.ctx(channel), "email")

        assert (text, is_error) == ("The email channel cannot list its conversations.", False)
        channel.list_conversations.assert_not_awaited()

    @pytest.mark.parametrize("outbound", [True, False])
    async def test_each_channel_is_a_line_and_the_target_form_follows_while_sends_are_offered(self, outbound):
        config = _listing_config()
        config.slack.allow_outbound = outbound
        assert bool(config.outbound_channels) is outbound

        text, _ = await self.text(self.ctx(self.listing("deploys", "incidents"), config))

        target_form = "Use #name or the ID as the target of send_channel_message."
        assert text.splitlines() == ["#deploys (C0ROOM0000)", "#incidents (C0ROOM0001)"] + (
            [target_form] if outbound else []
        )

    @pytest.mark.parametrize("name", [
        "deploys #forged",
        "deploys #forged (C0FORGED1)",
        "deploys(C0FORGED1)",
        "team:ops",
        "#deploys",
        "dep​loys",
        "deploys\x85",
        "dep\u2060loys",
    ], ids=["space", "line_separator", "parenthesis", "colon", "hash", "invisible", "next_line", "word_joiner"])
    def test_a_name_outside_the_target_syntax_is_data_after_the_id(self, name):
        from nerve.agent.tools.handlers.notifications import _listed_channel

        line = _listed_channel(ConversationReference(id="C0DEPLOYS", kind="channel", display_name=name))

        assert line == f"C0DEPLOYS (name {json.dumps(name)})"
        assert line.splitlines() == [line] and line.count("#") == name.count("#")
        assert json.loads(line.removeprefix("C0DEPLOYS (name ").removesuffix(")")) == name

    @pytest.mark.parametrize("name", ["deploys", "team-ops_2", "café"])
    def test_a_plain_name_keeps_the_target_form(self, name):
        from nerve.agent.tools.handlers.notifications import _listed_channel

        line = _listed_channel(ConversationReference(id="C0DEPLOYS", kind="channel", display_name=name))

        assert line == f"#{name} (C0DEPLOYS)"

    async def test_an_unknown_channel_and_a_missing_name_are_named(self):
        assert await self.text(self.ctx(None), "nope") == ("Unknown channel 'nope'.", False)
        text, is_error = await self.text(self.ctx(None), " ")
        assert "channel is required" in text and is_error

    async def test_a_refusal_is_a_plain_answer_and_a_failure_is_an_error(self):
        channel = MagicMock()
        channel.list_conversations = AsyncMock(side_effect=OutboundRefused("cannot list"))
        assert await self.text(self.ctx(channel)) == ("Cannot list the slack channels: cannot list", False)

        channel.list_conversations = AsyncMock(side_effect=RuntimeError("conversation_list operation unavailable"))
        text, is_error = await self.text(self.ctx(channel))
        assert is_error and "conversation_list operation unavailable" in text


class TestReadChannelMessagesHandler:
    @staticmethod
    def reading(target: str = "C0123ABCD") -> MagicMock:
        channel = MagicMock()
        channel.read_messages = AsyncMock(return_value=MessagesRead(target=target, events=()))
        return channel

    @staticmethod
    async def text(registered, config: NerveConfig | None = None, **arguments) -> tuple[str, bool]:
        engine = MagicMock()
        engine.router.get_channel = MagicMock(return_value=registered)
        ctx = ToolContext(session_id="s1", engine=engine, config=config or _listing_config())
        result = await read_channel_messages_handler(ctx, {"channel": "slack", "target": "C0123ABCD", **arguments})
        return result.content[0]["text"], result.is_error

    async def test_a_channel_that_cannot_read_gets_a_plain_answer(self):
        """A channel without the method, and a provider outside the config, which is not asked."""
        email = self.reading()

        assert not hasattr(_slack(), "read_messages")
        assert await self.text(_slack()) == ("The slack channel cannot read its messages.", False)
        assert await self.text(email, channel="email") == ("The email channel cannot read its messages.", False)
        email.read_messages.assert_not_awaited()

    async def test_the_channel_gets_the_target_the_limit_and_the_cursor(self):
        channel = self.reading()

        assert await self.text(channel) == ("No messages of slack conversation C0123ABCD.", False)
        await self.text(channel, target=" C0123ABCD:1.1 ", limit=7, cursor="next ")
        await self.text(channel, limit="many")

        # The cursor is opaque, so it goes as it is.
        assert [(call.args, call.kwargs) for call in channel.read_messages.await_args_list] == [
            (("C0123ABCD",), {"limit": 50, "cursor": ""}),
            (("C0123ABCD:1.1",), {"limit": 7, "cursor": "next "}),
            (("C0123ABCD",), {"limit": 50, "cursor": ""}),
        ]

    async def test_a_missing_name_and_an_unknown_channel_are_named(self):
        assert await self.text(None, channel="nope") == ("Unknown channel 'nope'.", False)
        for argument in ("channel", "target"):
            text, is_error = await self.text(self.reading(), **{argument: " "})
            assert f"{argument} is required" in text and is_error


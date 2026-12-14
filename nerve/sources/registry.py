"""Source registry — builds SourceRunner instances from config.

Called by CronService.start() to get the list of runners to register
as APScheduler jobs. Centralizes all source construction and config extraction.
"""

from __future__ import annotations

import logging
import shutil
from typing import TYPE_CHECKING, Any, Callable

from nerve.sources.runner import SourceRunner

if TYPE_CHECKING:
    from nerve.config import NerveConfig
    from nerve.db import Database

logger = logging.getLogger(__name__)

# The names of the sources that build_source_runners registers from their own
# blocks (the part before ":" of a compound name such as gmail:<account>). A
# generic hosted source may not take one: it would share their stored
# messages, runner and cursors.
RUNTIME_SOURCE_NAMES = frozenset({"telegram", "gmail", "imap", "github", "github_events", "github_repos"})


def _hosted_source_runner(db: Database, provider: str, block: Any, **common: Any) -> SourceRunner:
    """The runner of a generic hosted source: it drains the buffer of
    *provider* with the rules of *block* as the guardrail, which the gateway
    applied before it stored the records."""
    from nerve.sources.filters import DataRule, InboxFilter
    from nerve.sources.hosted import HostedSource

    return SourceRunner(
        source=HostedSource(db, provider),
        db=db,
        batch_size=block.batch_size,
        condense=block.condense,
        inbox_filter=InboxFilter(rules=[
            DataRule(rule.path, allow=tuple(rule.allow), deny=tuple(rule.deny)) for rule in block.rules
        ]),
        **common,
    )


def build_source_runners(
    config: NerveConfig,
    db: Database,
) -> list[SourceRunner]:
    """Build SourceRunner instances for all enabled sources.

    Runners are pure ingestors — they fetch, preprocess, condense, and persist.
    No agent processing. Consumption is handled separately by consumer tools.

    Returns:
        List of SourceRunner objects ready to be registered as cron jobs.
    """
    runners: list[SourceRunner] = []
    ttl_days = config.sync.message_ttl_days

    # Build condense factory from config — delegates all provider/credential
    # logic to NerveConfig.create_async_anthropic_client()
    condense_model = config.memory.fast_model or ""
    condense_factory: Callable[[], Any] | None = None
    if condense_model and (config.provider.is_bedrock or config.effective_api_key):
        condense_factory = lambda: config.create_async_anthropic_client(timeout=60.0)

    # Telegram
    tg = config.sync.telegram
    if tg.enabled and tg.api_id:
        from nerve.sources.telegram import TelegramSource

        source = TelegramSource(config={
            "api_id": tg.api_id,
            "api_hash": tg.api_hash,
            "monitored_folders": tg.monitored_folders,
            "exclude_chats": getattr(tg, "exclude_chats", []),
        })
        runners.append(SourceRunner(
            source=source,
            db=db,
            batch_size=tg.batch_size,
            condense=tg.condense,
            condense_model=condense_model,
            condense_client_factory=condense_factory,
            ttl_days=ttl_days,
        ))
        logger.info("Registered source: telegram (batch=%d)", tg.batch_size)

    # Gmail — one source per account, each with independent cursor
    gmail = config.sync.gmail
    if gmail.enabled and gmail.accounts:
        from nerve.sources.gmail import GmailSource

        for account in gmail.accounts:
            source = GmailSource(account=account, config={
                "keyring_password": gmail.keyring_password,
            })
            runners.append(SourceRunner(
                source=source,
                db=db,
                batch_size=gmail.batch_size,
                condense=gmail.condense,
                condense_model=condense_model,
                condense_prompt=gmail.condense_prompt or "",
                condense_client_factory=condense_factory,
                ttl_days=ttl_days,
            ))
            logger.info("Registered source: %s (batch=%d)", source.source_name, gmail.batch_size)

    # IMAP — one source per mailbox, each with an independent cursor.
    # Passwords come from sync.imap.passwords (config.local.yaml), keyed by
    # username, so no credential ever sits in the tracked config.
    imap = config.sync.imap
    if imap.enabled and imap.accounts:
        import dataclasses

        from nerve.sources.imap import ImapSource

        # The image pass needs a prompt to send; without one it would ask the
        # model nothing and label every message unreadable, so treat a missing
        # prompt as "not configured" and say so once.
        vision = dataclasses.replace(
            imap.vision, model=imap.vision.model or config.memory.fast_model,
        )
        if vision.enabled and not vision.prompt:
            logger.warning(
                "sync.imap.vision.enabled is set but vision.prompt is empty — "
                "the image pass stays off",
            )
            vision = dataclasses.replace(vision, enabled=False)

        for account in imap.accounts:
            # A half-written entry is dropped here rather than at config load,
            # so one bad account cannot stop the daemon from starting.
            if not account.host or not account.username:
                logger.warning(
                    "Skipping IMAP account %s: an entry in sync.imap.accounts "
                    "needs both a host and a username",
                    account.label or account.host or "<unnamed>",
                )
                continue
            password = imap.passwords.get(account.username, "")
            if not password:
                logger.warning(
                    "Skipping IMAP source %s: no password for %s in "
                    "sync.imap.passwords",
                    account.label, account.username,
                )
                continue
            source = ImapSource(
                host=account.host,
                port=account.port,
                username=account.username,
                password=password,
                mailbox=account.mailbox,
                label=account.label,
                initial_lookback_days=imap.initial_lookback_days,
                match=imap.match,
                vision=vision,
                vision_client_factory=condense_factory,
            )
            runners.append(SourceRunner(
                source=source,
                db=db,
                batch_size=imap.batch_size,
                condense=imap.condense,
                condense_model=condense_model,
                condense_prompt=imap.condense_prompt or "",
                condense_client_factory=condense_factory,
                ttl_days=ttl_days,
            ))
            logger.info(
                "Registered source: %s (batch=%d, only_matched=%s, vision=%s)",
                source.source_name, imap.batch_size,
                imap.match.only_matched, vision.enabled,
            )

    # GitHub (notifications). In hosted mode the gateway polls GitHub and the
    # runner drains the records it delivered; everything past the fetch —
    # guardrail, drop hook, condensing, the source name — is the same.
    gh = config.sync.github
    if gh.enabled:
        from nerve.sources.github import github_inbox_filter

        hosted = gh.mode == "hosted"
        if hosted:
            from nerve.sources.github_hosted import HostedGitHubSource

            source = HostedGitHubSource(db)
        else:
            from nerve.sources.github import GitHubSource

            source = GitHubSource(
                config={"inbox": gh.inbox},
                # A mention stays new in a thread's record until every reader
                # of the inbox has read a record that says so.
                unread=lambda ids: db.unread_source_message_metadata(
                    GitHubSource.source_name, ids,
                ),
            )
        gh_filter = github_inbox_filter(gh)
        gh_runner = SourceRunner(
            source=source,
            db=db,
            batch_size=gh.batch_size,
            condense=gh.condense,
            condense_model=condense_model,
            condense_client_factory=condense_factory,
            ttl_days=ttl_days,
            inbox_filter=gh_filter,
            drop_hook=gh.drop_hook,
        )
        runners.append(gh_runner)
        # The runner's copy is validated (a wrong-shaped value turns it off).
        hook = gh_runner.drop_hook
        label = "github (hosted)" if hosted else "github"
        if gh_filter.active:
            logger.info(
                "Registered source: %s (batch=%d, guardrail: "
                "repos allow=%s deny=%s; actors allow=%s deny=%s; "
                "reasons allow=%s deny=%s; ci_branches deny=%s; drop_hook=%s)",
                label, gh.batch_size,
                gh.allow_repos or "*", gh.deny_repos or [],
                gh.allow_actors or "*", gh.deny_actors or [],
                gh.allow_reasons or "*", gh.deny_reasons or [],
                gh.deny_ci_branches or [],
                hook[0] if hook else "off",
            )
            if hook and shutil.which(hook[0]) is None:
                logger.warning(
                    "sync.github.drop_hook: %r is not an executable on PATH or "
                    "a path to one, so the hook will fail to start",
                    hook[0],
                )
        else:
            logger.info("Registered source: %s (batch=%d)", label, gh.batch_size)
            if hook:
                logger.warning(
                    "sync.github.drop_hook is set but no guardrail is, so "
                    "nothing is ever dropped and the hook never runs",
                )

    # GitHub Events (user's own activity)
    gh_events = config.sync.github_events
    if gh_events.enabled:
        from nerve.sources.github_events import GitHubEventsSource

        source = GitHubEventsSource(config={
            "repos": gh_events.repos,
            "username": gh_events.username,
        })
        runners.append(SourceRunner(
            source=source,
            db=db,
            batch_size=gh_events.batch_size,
            condense=gh_events.condense,
            condense_model=condense_model,
            condense_client_factory=condense_factory,
            ttl_days=ttl_days,
        ))
        logger.info("Registered source: github_events (batch=%d, repos=%s)", gh_events.batch_size, gh_events.repos or "all")

    # GitHub Repos (repositories the agent follows: new PRs, issues, releases,
    # and the new commits of their branches).
    # GitHub is hosted as a whole: with sync.github.mode hosted the gateway
    # polls these repositories too, and the runner drains what it delivered.
    gh_repos = config.sync.github_repos
    if gh_repos.enabled:
        from nerve.sources.github_repos import github_repos_inbox_filter

        if not gh_repos.repos:
            logger.warning(
                "Source github_repos is enabled but no repos are configured — "
                "it will be a no-op until sync.github_repos.repos is set",
            )
        repos_hosted = gh.mode == "hosted"
        if repos_hosted:
            from nerve.sources.github_hosted import HostedGitHubSource

            source = HostedGitHubSource(db, "github_repos")
        else:
            from nerve.sources.github_repos import GitHubReposSource

            source = GitHubReposSource(config={
                "repos": gh_repos.repos,
                "types": gh_repos.types,
                "branches": gh_repos.branches,
                "include_bots": gh_repos.include_bots,
                "include_drafts": gh_repos.include_drafts,
                "updates": gh_repos.updates,
                "deny_authors": gh_repos.deny_authors,
            })
        runners.append(SourceRunner(
            source=source,
            db=db,
            batch_size=gh_repos.batch_size,
            condense=gh_repos.condense,
            condense_model=condense_model,
            condense_client_factory=condense_factory,
            ttl_days=ttl_days,
            inbox_filter=github_repos_inbox_filter(gh_repos),
        ))
        logger.info(
            "Registered source: %s (batch=%d, repos=%s, types=%s, branches=%s, "
            "include_bots=%s, include_drafts=%s, updates=%s, deny_authors=%s)",
            "github_repos (hosted)" if repos_hosted else "github_repos",
            gh_repos.batch_size, gh_repos.repos or "none", gh_repos.types,
            gh_repos.branches or "default", gh_repos.include_bots, gh_repos.include_drafts,
            gh_repos.updates, gh_repos.deny_authors or [],
        )

    # Linear: hosted only. The channel gateway polls Linear with the agent's
    # Linear connector and streams the records; the runner drains them with
    # the rules of sync.linear as the guardrail, which the gateway applied
    # before it stored them.
    linear = config.sync.linear
    hosted_common = {
        "condense_model": condense_model, "condense_client_factory": condense_factory, "ttl_days": ttl_days,
    }
    if linear.enabled:
        from nerve.channels.hosted.sources import LINEAR

        runners.append(_hosted_source_runner(db, LINEAR, linear, **hosted_common))
        logger.info(
            "Registered source: linear (hosted) (batch=%d, events=%s, inbox=%s, "
            "include_bots=%s, drop_own_actions=%s, rules=%d)",
            linear.batch_size, linear.events, linear.inbox, linear.include_bots,
            linear.drop_own_actions, len(linear.rules),
        )

    # Generic hosted sources (sync.hosted_sources): the same runner, named by
    # the provider, with the entry's own schedule.
    if config.sync.hosted_sources:
        from nerve.channels.hosted.sources import hosted_source_entries

        for provider, entry in hosted_source_entries(config):
            runners.append(_hosted_source_runner(db, provider, entry, schedule=entry.schedule, **hosted_common))
            logger.info(
                "Registered source: %s (hosted) (batch=%d, schemas=%s, settings=%s, rules=%d)",
                provider, entry.batch_size, entry.schemas, "set" if entry.settings is not None else "none",
                len(entry.rules),
            )

    # Channel source drains. Not a poll: the channel transport already
    # delivered and buffered these events. This only moves them into the
    # inbox. What to watch is a property of the channel, so the config lives at
    # slack.source / telegram.source rather than under sync.*, and the
    # runner carries its own schedule instead of being looked up there.
    for channel_name, channel_config in (
        ("slack", config.slack),
        ("telegram", config.telegram),
    ):
        source_cfg = getattr(channel_config, "source", None)
        if source_cfg is None or not source_cfg.enabled:
            continue
        if not source_cfg.collects:
            # ChannelSourceConfig.from_dict already warned. Don't build a
            # runner whose policy can never approve anything to drain.
            continue
        from nerve.sources.channel import ChannelSource
        from nerve.sources.filters import FieldRule, InboxFilter

        # Re-apply the deny rules at drain time. The channel already ran the
        # full policy before buffering, so this is a second net, not the gate:
        # it catches rows written before a conversation was added to the deny
        # list, which the buffer would otherwise deliver minutes or a TTL
        # later under the old policy.
        #
        # Deny-only on purpose. These rules match the id field, so a
        # name-based pattern simply will not match — harmless for a deny rule
        # (the row passes, exactly as it does today) but fail-closed for an
        # allow rule, which would drop every message from a policy written
        # against channel names. The allow decision stays where it can be
        # made correctly, at the channel, which knows which of a
        # conversation's names are grantable.
        source_filter = InboxFilter(rules=[
            FieldRule(
                field="conversation_id", deny=list(source_cfg.deny_conversations),
            ),
            FieldRule(field="sender_id", deny=list(source_cfg.deny_senders)),
        ])

        runners.append(SourceRunner(
            source=ChannelSource(channel_name, db),
            db=db,
            batch_size=source_cfg.batch_size,
            condense=source_cfg.condense,
            condense_model=condense_model,
            condense_client_factory=condense_factory,
            ttl_days=ttl_days,
            inbox_filter=source_filter,
            schedule=source_cfg.schedule,
        ))
        logger.info(
            "Registered source: %s observations (batch=%d, schedule=%s, "
            "conversations allow=%s deny=%s, gateway grant=%s)",
            channel_name, source_cfg.batch_size, source_cfg.schedule,
            source_cfg.allow_conversations, source_cfg.deny_conversations or [],
            source_cfg.gateway_grant,
        )

    return runners

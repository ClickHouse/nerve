"""Hosted sources: records that the shared gateway polls for this agent.

In hosted mode the channel gateway polls a source instead of this process.
It applies the filters that Nerve publishes before it stores a record, keeps
the records in the agent's inbox until Nerve reads them, also while Nerve is
not running, and Nerve reads them over the same streams that carry hosted
channel traffic. The hosted sources:

- GitHub, as a whole: with ``sync.github.mode: hosted`` both the
  notifications (provider ``github``) and the repository watch (provider
  ``github_repos``) come from the gateway. Their records carry metadata from
  the contract's closed vocabulary.
- Linear (provider ``linear``), with ``sync.linear.enabled``: a generic
  source. Its records carry ``data``, a JSON object that the provider
  defines (record schema ``linear.issue_event/1``), and its subscription
  carries provider ``settings``, the record ``schemas`` that Nerve reads,
  and ``rules`` on the data.
- Any other generic source that the deployment's gateway serves, with an
  entry of ``sync.hosted_sources`` named by its provider: the same, with the
  entry's settings, schemas and rules as they are written.

:class:`HostedSourceConsumer` takes a provider's records from the inbox reader
and writes each one to the local ``channel_observations`` buffer under the
provider's name. The provider's source runner drains that buffer into the
inbox with the guardrail and condensing of every source, and for GitHub the
drop hook of the polling source (:mod:`nerve.sources.github_hosted`,
:mod:`nerve.sources.hosted`). A record is acknowledged only after its buffer
row is written.

:func:`subscriptions_for` builds the ``subscriptions`` frame from the same
settings that build the inbox filter, so the gateway and Nerve drop the same
records. The runtime adds :func:`chat_subscription` entries for the hosted
chat providers whose events the gateway takes only for a subscribed agent,
such as ``email``, while they are switched on.
"""

from __future__ import annotations

import asyncio
import copy
import inspect
import logging
from collections.abc import Callable, Iterable
from typing import TYPE_CHECKING, Any

from nerve.channels.hosted.contract import (
    EVENT_KIND_SOURCE_RECORD,
    PROTOCOL_VERSION,
    SUBSCRIPTIONS_VERSION,
    THREAD_ITEM_RECORD_TYPE,
    THREAD_ITEMS_PROVIDER,
    Envelope,
    Event,
    Payload,
    RepoWatch,
    SourceFilters,
    SourceRule,
    SourceSubscription,
    Subscriptions,
    validate_thread_item,
)
from nerve.channels.hosted.contract.model import (
    MAX_REPO_WATCH_BRANCHES,
    MAX_REPO_WATCHES,
    MAX_SUBSCRIPTION_PATTERN_BYTES,
    MAX_SUBSCRIPTION_PATTERNS,
    REPO_WATCH_COMMIT,
    REPO_WATCH_PROVIDER,
    REPO_WATCH_TYPES,
    ZERO_TIME,
    byte_length,
    valid_pattern,
    valid_repo_branch,
    valid_repo_name,
)
from nerve.channels.hosted.contract.wire import Rejected, dumps, format_time
from nerve.channels.hosted.intake import Disposition
from nerve.config import LINEAR_EVENTS

if TYPE_CHECKING:
    from nerve.config import (
        GitHubReposSyncConfig,
        GitHubSyncConfig,
        HostedSourceConfig,
        LinearSyncConfig,
        NerveConfig,
        SourceRuleConfig,
    )
    from nerve.db import Database

logger = logging.getLogger(__name__)

GITHUB = "github"
# The repository watch: the repositories that sync.github_repos names.
GITHUB_REPOS = REPO_WATCH_PROVIDER
# Linear issue events of the agent's Linear connector.
LINEAR = "linear"
# The record schemas of Linear records that Nerve reads.
LINEAR_SCHEMAS = ("linear.issue_event/1",)

# Row target of a provider's buffer. The gateway keeps at most this many
# source records for an agent, and the runner drains the buffer after every
# delivery, so it is reached only while the drain keeps failing.
BUFFER_MAX_ROWS = 2_000


def hosted_sources(config: NerveConfig) -> list[str]:
    """The source providers whose records come from the gateway.

    GitHub is hosted as a whole: ``sync.github.mode: hosted`` makes the
    repository watch (``github_repos``) hosted too, switched on or not.
    Linear is hosted only (``sync.linear.mode``), and is a hosted source
    while ``sync.linear.enabled`` is on when the process starts; so is each
    entry of ``sync.hosted_sources`` (see :func:`hosted_source_entries`).
    """
    providers = [GITHUB, GITHUB_REPOS] if config.sync.github.mode == "hosted" else []
    if config.sync.linear.enabled:
        providers.append(LINEAR)
    providers.extend(provider for provider, _ in hosted_source_entries(config))
    return providers


def hosted_source_entries(config: NerveConfig) -> list[tuple[str, HostedSourceConfig]]:
    """The entries of ``sync.hosted_sources`` that are switched on, by provider name.

    Every place that serves these generic sources reads them here: the hosted
    providers, the subscriptions, the source runners and ``nerve doctor``.
    They come after Linear, in the order of their names.
    """
    return sorted(
        ((provider, entry) for provider, entry in config.sync.hosted_sources.items() if entry.enabled),
        key=lambda item: item[0],
    )


def generic_sources(config: NerveConfig, providers: Iterable[str]) -> list[str]:
    """Those of the hosted *providers* that :func:`subscriptions_for` publishes
    as generic subscriptions: Linear while it is switched on, then each entry
    of ``sync.hosted_sources`` that is switched on and names a schema.

    It reads the settings alone, so a caller that only needs the names does
    not build the frame, whose GitHub filters warn about the patterns that
    the gateway cannot take.
    """
    providers = set(providers)
    names = [LINEAR] if LINEAR in providers and config.sync.linear.enabled else []
    names.extend(
        provider for provider, entry in hosted_source_entries(config)
        if provider in providers and entry.schemas
    )
    return names


def subscribed_sources(config: NerveConfig) -> list[str]:
    """The hosted sources whose subscription the settings ask for: GitHub
    while it is switched on, the repository watch while it is on and names a
    repository, Linear while it is on, and each entry of
    ``sync.hosted_sources`` that is on and names a schema.

    It reads the settings alone, as :func:`generic_sources` does.
    """
    providers = hosted_sources(config)
    names: list[str] = []
    if GITHUB in providers and config.sync.github.enabled:
        names.append(GITHUB)
    watch = config.sync.github_repos
    if GITHUB_REPOS in providers and watch.enabled and watch.repos and repo_watch_types(watch):
        names.append(GITHUB_REPOS)
    return names + generic_sources(config, providers)


def rules_setting(provider: str) -> str:
    """The setting that holds the rules of the generic source of *provider*."""
    return "sync.linear.rules" if provider == LINEAR else f"sync.hosted_sources.{provider}.rules"


# ---------------------------------------------------------------------- #
#  Subscriptions                                                          #
# ---------------------------------------------------------------------- #


def subscriptions_for(config: NerveConfig, providers: Iterable[str]) -> Subscriptions:
    """What the agent subscribes to, among the hosted *providers*.

    A provider that is switched off is left out, so the gateway stops polling
    it for this agent. So is a repository watch that names no repository:
    the ``github_repos`` subscription is sent only while the watch is on and
    lists a repository, and an agent without one sends the same frame as
    before the watch existed.

    While ``sync.github.thread_items`` is on, the notifications go with a
    ``github_thread_items`` entry, which says that Nerve accepts a record of
    each comment, review and description of a thread. A gateway that does not
    know the provider ignores the entry. With the setting off the entry is
    left out, and the gateway keeps sending one record per thread.
    """
    providers = set(providers)
    sources: list[SourceSubscription] = []
    if GITHUB in providers and config.sync.github.enabled:
        sources.append(github_subscription(config.sync.github))
        if config.sync.github.thread_items:
            sources.append(SourceSubscription(provider=THREAD_ITEMS_PROVIDER))
    if GITHUB_REPOS in providers and config.sync.github_repos.enabled:
        watch = github_repos_subscription(config.sync.github_repos)
        if watch is not None:
            sources.append(watch)
    if LINEAR in providers and config.sync.linear.enabled:
        sources.append(linear_subscription(config.sync.linear))
    sources.extend(
        hosted_source_subscription(provider, entry)
        for provider, entry in hosted_source_entries(config) if provider in providers
    )
    return Subscriptions(version=SUBSCRIPTIONS_VERSION, sources=tuple(sources))


def subscriptions_frame_bytes(body: Subscriptions) -> int:
    """The UTF-8 bytes of the ``subscriptions`` frame that carries *body*.

    The request ID of a stream's frame (``o-<n>``) can be a few bytes longer
    than the one used here.
    """
    envelope = Envelope(
        version=PROTOCOL_VERSION, kind="subscriptions", request_id="o-1",
        payload=Payload(subscriptions=body),
    )
    return byte_length(dumps(envelope))


def chat_subscription(provider: str) -> SourceSubscription:
    """The subscription of a hosted chat provider: its name with empty filters.

    The gateway takes the events of such a provider, such as ``email``, only
    for an agent whose frame names it. The platform decides which of them
    reach the agent, so there is nothing to filter. A member that the
    gateway does not take would make it close the stream, so the entry
    carries none.
    """
    return SourceSubscription(provider=provider)


def github_subscription(settings: GitHubSyncConfig) -> SourceSubscription:
    """The GitHub subscription, with the inbox guardrail's patterns as filters.

    A list the gateway cannot take is published wider, never narrower: an
    allow list goes empty and a deny list keeps the patterns that fit. The
    gateway then stores records that Nerve's inbox filter still drops, which
    costs a wake but loses nothing.

    ``sync.github.inbox`` is published as ``inbox`` only when it is ``all``.
    The gateway reads a missing one as ``participating``, so the frame of an
    agent that keeps the default stays exactly as it was.
    """
    return SourceSubscription(
        provider=GITHUB,
        filters=SourceFilters(
            allow_repos=_allow_list("sync.github.allow_repos", settings.allow_repos),
            deny_repos=_deny_list("sync.github.deny_repos", settings.deny_repos),
            allow_actors=_allow_list("sync.github.allow_actors", settings.allow_actors),
            deny_actors=_deny_list("sync.github.deny_actors", settings.deny_actors),
            allow_reasons=_allow_list("sync.github.allow_reasons", settings.allow_reasons),
            deny_reasons=_deny_list("sync.github.deny_reasons", settings.deny_reasons),
            deny_ci_branches=_deny_list("sync.github.deny_ci_branches", settings.deny_ci_branches),
        ),
        pr_watch=bool(settings.pr_watch),
        inbox="all" if settings.inbox == "all" else "",
    )


def github_repos_subscription(settings: GitHubReposSyncConfig) -> SourceSubscription | None:
    """The repository watch subscription, or ``None`` when it watches nothing.

    Every repository of ``sync.github_repos.repos`` carries the same
    settings, all of them sent. The config refuses to load names the gateway
    would not take; a list built some other way loses those names, past
    :data:`MAX_REPO_WATCHES` too, with a warning, so that the gateway never
    closes the stream over them. ``deny_authors`` goes as a deny list does:
    the patterns that fit, while the inbox filter applies them all.

    The types are those of :func:`repo_watch_types`. A repository carries
    ``branches`` only with the ``commit`` type and only when the settings
    name one for it (:func:`_published_branches`), so the frame of an agent
    that does not ask for commits is the same as before the type existed.
    """
    names: list[str] = []
    seen: set[str] = set()
    for value in settings.repos or ():
        name = str(value or "").strip()
        if not name:
            continue
        # The gateway compares names ignoring case, as GitHub does.
        if not valid_repo_name(name) or name.lower() in seen:
            logger.warning("sync.github_repos.repos: %r is not published to the gateway", name)
            continue
        seen.add(name.lower())
        names.append(name)
    if len(names) > MAX_REPO_WATCHES:
        logger.warning(
            "sync.github_repos.repos names %d repositories; the gateway watches the first %d",
            len(names), MAX_REPO_WATCHES,
        )
        names = names[:MAX_REPO_WATCHES]
    types = repo_watch_types(settings)
    if not names or not types:
        return None
    deny_authors = _deny_list("sync.github_repos.deny_authors", settings.deny_authors)
    repos: list[RepoWatch] = []
    for name in names:
        branches = _published_branches(settings, name) if REPO_WATCH_COMMIT in types else ()
        # A repository whose branches cannot be published does not report the
        # commits of its default branch in their place.
        reported = tuple(
            kind for kind in types if kind != REPO_WATCH_COMMIT or branches is not None
        )
        if not reported:
            continue
        repos.append(RepoWatch(
            name=name,
            types=reported,
            include_bots=bool(settings.include_bots),
            include_drafts=bool(settings.include_drafts),
            updates=bool(settings.updates),
            deny_authors=deny_authors,
            branches=branches or (),
        ))
    return SourceSubscription(provider=GITHUB_REPOS, repos=tuple(repos)) if repos else None


def repo_watch_types(settings: GitHubReposSyncConfig) -> tuple[str, ...]:
    """The types of ``sync.github_repos.types`` that the gateway is sent.

    Every type that the settings name, in the contract's order. The gateway
    advertises nothing about the types that it knows, and one that does not
    know a type refuses the whole subscription and closes the stream. So
    ``commit`` may be named only where the gateway knows it (docs/sources.md,
    "Hosted repository watch"). This function is the one place that decides
    which types are sent.
    """
    chosen = {str(kind).strip().lower() for kind in settings.types or ()}
    return tuple(kind for kind in REPO_WATCH_TYPES if kind in chosen)


def _published_branches(settings: GitHubReposSyncConfig, repo: str) -> tuple[str, ...] | None:
    """The branches of *repo* whose commits the gateway is asked for.

    Empty when the settings name none: the gateway then follows the
    repository's default branch. The config refuses to load branches the
    gateway would not take; a setting built some other way loses those, the
    ones named twice and the ones past :data:`MAX_REPO_WATCH_BRANCHES`, with
    a warning. ``None`` when the settings name branches and none can be
    published.
    """
    wanted = settings.branches_of(repo)
    branches: list[str] = []
    for branch in wanted:
        if valid_repo_branch(repo, branch) and branch not in branches:
            branches.append(branch)
    if len(branches) < len(wanted) or len(branches) > MAX_REPO_WATCH_BRANCHES:
        logger.warning(
            "sync.github_repos.branches of %s: the gateway is sent %d of %d branches",
            repo, min(len(branches), MAX_REPO_WATCH_BRANCHES), len(wanted),
        )
    if wanted and not branches:
        return None
    return tuple(branches[:MAX_REPO_WATCH_BRANCHES])


def linear_subscription(settings: LinearSyncConfig) -> SourceSubscription:
    """The Linear subscription: provider settings, record schemas, and rules.

    The settings carry only the values that differ from the provider's
    defaults (every event, the inbox on, own actions dropped), so that
    absent settings mean the defaults and an event kind that a later gateway
    adds reaches an agent that keeps the default. ``include_bots`` is sent
    when it is set: without it the Linear server of the catalog decides
    whether the events of actors outside the workspace arrive. The
    config refuses to load rules that the gateway would refuse, so they go
    as they are, and the inbox guardrail applies them again.
    """
    provider_settings: dict[str, Any] = {}
    if set(settings.events) != set(LINEAR_EVENTS):
        provider_settings["events"] = [event for event in LINEAR_EVENTS if event in settings.events]
    if not settings.inbox:
        provider_settings["inbox"] = False
    if settings.include_bots is not None:
        provider_settings["include_bots"] = settings.include_bots
    if not settings.drop_own_actions:
        provider_settings["drop_own_actions"] = False
    return SourceSubscription(
        provider=LINEAR,
        settings=provider_settings or None,
        schemas=LINEAR_SCHEMAS,
        rules=_source_rules(settings.rules),
    )


def hosted_source_subscription(provider: str, entry: HostedSourceConfig) -> SourceSubscription:
    """The generic subscription of an entry of ``sync.hosted_sources``: its
    settings as they are (none when absent), its schemas in the order given,
    and its rules. The config refuses what the gateway would refuse."""
    return SourceSubscription(
        provider=provider,
        settings=copy.deepcopy(entry.settings),
        schemas=tuple(entry.schemas),
        rules=_source_rules(entry.rules),
    )


def _source_rules(rules: Iterable[SourceRuleConfig]) -> tuple[SourceRule, ...]:
    return tuple(SourceRule(path=rule.path, allow=tuple(rule.allow), deny=tuple(rule.deny)) for rule in rules)


def _patterns(values: object) -> list[str]:
    """The non-blank patterns of a setting, stripped as the inbox filter strips them."""
    if not isinstance(values, (list, tuple)):
        return []
    return [text for text in (str(value).strip() for value in values if value is not None) if text]


def _allow_list(setting: str, values: object) -> tuple[str, ...]:
    patterns = _patterns(values)
    if len(patterns) <= MAX_SUBSCRIPTION_PATTERNS and all(valid_pattern(p) for p in patterns):
        return tuple(patterns)
    logger.warning(
        "%s has more than %d patterns, or one longer than %d bytes or with a "
        "control character; the gateway is told to keep every record and the inbox "
        "filter applies the list alone",
        setting, MAX_SUBSCRIPTION_PATTERNS, MAX_SUBSCRIPTION_PATTERN_BYTES,
    )
    return ()


def _deny_list(setting: str, values: object) -> tuple[str, ...]:
    patterns = _patterns(values)
    kept = [p for p in patterns if valid_pattern(p)][:MAX_SUBSCRIPTION_PATTERNS]
    if len(kept) < len(patterns):
        logger.warning(
            "%s has more than %d patterns, or one longer than %d bytes or with "
            "a control character; the gateway gets the first %d usable ones and the inbox "
            "filter applies the rest",
            setting, MAX_SUBSCRIPTION_PATTERNS, MAX_SUBSCRIPTION_PATTERN_BYTES, len(kept),
        )
    return tuple(kept)


# ---------------------------------------------------------------------- #
#  Consumer                                                               #
# ---------------------------------------------------------------------- #


def buffered_record(event: Event) -> dict[str, Any]:
    """The buffer payload of one source record event.

    ``record.metadata`` keeps the wire entries (``key`` with ``value`` or
    ``values``); the source that drains the buffer knows which keys hold
    lists and which hold flags. A record of a generic source adds its
    ``schema`` and its ``data``, with every member.
    """
    record = event.record
    timestamp = record.timestamp if record.timestamp != ZERO_TIME else event.occurred_at
    fields: dict[str, Any] = {
        "id": record.id,
        "record_type": record.record_type,
        "summary": record.summary,
        "content": record.content,
        "timestamp": format_time(timestamp) if timestamp != ZERO_TIME else "",
        "metadata": [
            {"key": entry.key, "value": entry.value, "values": list(entry.values)}
            for entry in record.metadata
        ],
    }
    if record.data is not None:
        fields["schema"] = record.schema
        fields["data"] = record.data
    return {
        "event_id": event.event_id,
        "connection_id": str(event.connection_id),
        "conversation_id": event.conversation.id,
        "record": fields,
    }


class HostedSourceConsumer:
    """The inbox reader's consumer for one provider's hosted source records.

    It holds no stream state and never refuses capacity: the reader pauses
    every provider while any consumer refuses, and a write to the local
    buffer needs no room. A switched-off source still buffers the records
    already on their way; its runner drains them once it is switched on.
    """

    def __init__(
        self,
        provider: str,
        db: Database,
        config_getter: Callable[[], NerveConfig],
    ) -> None:
        self._provider = provider
        self._db = db
        self._config = config_getter
        self._listener: Callable[[str], Any] | None = None
        self._tasks: set[asyncio.Future] = set()

    @property
    def name(self) -> str:
        return self._provider

    def can_accept(self) -> bool:
        return True

    def set_delivery_listener(self, listener: Callable[[str], Any] | None) -> None:
        """Call *listener* with the provider name after each stored record.

        A listener that returns an awaitable runs as its own task, so the
        reader never waits for it.
        """
        self._listener = listener

    async def deliver(self, event: Event) -> Disposition:
        purpose = event.admission.purpose
        if event.kind != EVENT_KIND_SOURCE_RECORD or purpose != "observe" or event.record is None:
            return Disposition.rejected(
                "admission_rejected", f"{event.kind} ({purpose}) is not a {self._provider} source record",
            )
        # The message of a thread item is built from its metadata, so an item
        # without the keys and values of the contract is refused on its own,
        # and the stream goes on.
        if event.record.record_type == THREAD_ITEM_RECORD_TYPE:
            try:
                validate_thread_item(event.record)
            except Rejected as error:
                return Disposition.rejected("admission_rejected", error.detail)
        config = self._config()
        try:
            await self._db.insert_channel_observation(
                channel=self._provider,
                channel_key=f"{self._provider}:{event.conversation.id}",
                payload=buffered_record(event),
                ttl_days=config.sync.message_ttl_days,
                max_rows=BUFFER_MAX_ROWS,
            )
        except Exception as error:  # noqa: BLE001 - the row comes back on a later read
            logger.warning(
                "Could not buffer the %s record %s: %s", self._provider, event.record.id, error,
            )
            return Disposition.deferred("the source record could not be stored")
        self._notify()
        return Disposition.accepted()

    def _notify(self) -> None:
        listener = self._listener
        if listener is None:
            return
        try:
            outcome = listener(self._provider)
        except Exception:  # the record is stored; the runner's schedule still drains it
            logger.exception("The %s delivery listener failed", self._provider)
            return
        if inspect.isawaitable(outcome):
            task = asyncio.ensure_future(outcome)
            self._tasks.add(task)
            task.add_done_callback(self._finished)

    def _finished(self, task: asyncio.Future) -> None:
        self._tasks.discard(task)
        if not task.cancelled() and task.exception() is not None:
            logger.error(
                "The %s delivery listener failed: %s", self._provider, task.exception(),
                exc_info=task.exception(),
            )

    async def stop(self) -> None:
        """Cancel the listener calls still running."""
        tasks, self._tasks = list(self._tasks), set()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


__all__ = [
    "BUFFER_MAX_ROWS",
    "GITHUB",
    "GITHUB_REPOS",
    "LINEAR",
    "LINEAR_SCHEMAS",
    "HostedSourceConsumer",
    "buffered_record",
    "chat_subscription",
    "github_repos_subscription",
    "github_subscription",
    "hosted_source_entries",
    "hosted_source_subscription",
    "hosted_sources",
    "linear_subscription",
    "repo_watch_types",
    "rules_setting",
    "subscriptions_for",
    "subscriptions_frame_bytes",
]

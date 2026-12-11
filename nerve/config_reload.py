"""Unified best-effort config hot reload.

``reload_all`` replaces process config and refreshes services, cron sources,
MCP servers, and skills. It reports each failure without aborting the others.
Reloads happen only through the CLI/API or workspace sync.

``_RESTART_ONLY_PATHS`` tracks settings that cannot apply live and must match
the operator table in ``docs/config.md``.
"""

from __future__ import annotations

import dataclasses
import logging
from pathlib import Path

logger = logging.getLogger(__name__)

# A subsystem that failed is reported in-band, as a marked string in the
# summary, so the caller sees the outcome of every subsystem rather than the
# first exception. Written and parsed through this one constant so the producer
# and the consumers cannot drift apart.
_ERROR_PREFIX = "error: "

# Config paths a reload cannot apply. Mirrors the "What still needs a restart"
# table in ``docs/config.md``; keep the two in step. That table says the check
# covers every unconditional entry in it, so a row without an entry here is a
# promise the daemon does not keep —
# ``tests/test_config_reload.py::TestRestartTableCoverage`` reads the table and
# fails on the difference.
#
# Only the entries this function can decide by comparing two values. The
# conditional ones in that table ("turning X on", "adding the first target", "a
# session already running") depend on runtime state not available here, and
# reporting them unconditionally would mean false alarms on every reload.
#
# A path may name a whole section (``proxy``) rather than its fields: where
# everything under a section is restart-only and there is nothing useful to say
# about which field moved, the section compares in one entry and keeps covering
# it when a field is added later. Where only part of a section is restart-only,
# or the individual values are what an operator needs to read, the entry names
# the field.
_RESTART_ONLY_PATHS = (
    "use_postgresql",
    "postgresql_dsn",
    "tenant_id",
    "workflow_id",
    "agent.max_concurrent",
    "anthropic_base_url",
    "artifacts",
    "auth.jwt_secret",
    "channels.hosted",
    "codex.home_dir",
    "external_agents.enabled",
    "gateway.host",
    "gateway.loop",
    "gateway.port",
    "gateway.ssl.cert",
    "gateway.ssl.key",
    "langfuse.host",
    "langfuse.public_key",
    "langfuse.redact_patterns",
    "langfuse.secret_key",
    "langfuse.sessions",
    "mcp_apps",
    "mcp_endpoint.enabled",
    "mcp_endpoint.include_hoa",
    "mcp_endpoint.path",
    "mcp_gateway_url",
    "memory",
    "platform",
    "proxy",
    "slack.mode",
    "sync.codex",
    "sync.github.mode",
    "telegram.allowed_users",
    "telegram.bot_token",
    "telegram.enabled",
    "timezone",
    "workflows.enabled",
    "workflows.poll_interval_seconds",
    "workflows.review_loop.enabled",
    "workflows.review_loop.reconcile_interval_seconds",
    "workspace",
    "xmemory",
)

# Paths whose value the summary must not carry. It is logged and returned over
# HTTP, so a secret printed here is a secret in the log file as well.
_SECRET_PATHS = frozenset({
    "auth.jwt_secret",
    "langfuse.public_key",
    "langfuse.secret_key",
    "slack.app_token",
    "slack.bot_token",
    "telegram.bot_token",
})

_UNSET = object()


def _dotted_attr(obj, dotted: str):
    """Follow a dotted attribute path, returning ``_UNSET`` if any hop is missing.

    ``_UNSET`` rather than ``None`` so that an absent attribute is distinguishable
    from one whose value is ``None``.
    """
    node = obj
    for part in dotted.split("."):
        if not hasattr(node, part):
            return _UNSET
        node = getattr(node, part)
    return node


def _describe(path: str, before, after) -> str:
    """One summary line for a changed path.

    The values are what make the warning actionable — "8900 → 9100" says which
    edit is waiting on the restart — so they are shown except where they cannot
    be: a secret, and a whole section, whose repr is both unreadable and liable
    to hold one (``proxy`` carries the local proxy's API key).
    """
    if path == "postgresql_dsn" or path in _SECRET_PATHS or dataclasses.is_dataclass(before):
        return f"{path}: changed"
    return f"{path}: {before!r} → {after!r}"


def restart_required(old_config, new_config) -> list[str]:
    """Dotted paths that changed but cannot take effect until a restart.

    Returns an empty list if either argument is ``None`` — no live config yet, or
    the new one failed to load — since there is nothing to compare.
    """
    if old_config is None or new_config is None:
        return []
    changed = []
    for path in _RESTART_ONLY_PATHS:
        before = _dotted_attr(old_config, path)
        after = _dotted_attr(new_config, path)
        if before is _UNSET or after is _UNSET:
            continue
        if before != after:
            changed.append(_describe(path, before, after))
    return changed


# The configuration this process *started* with. "Is a restart pending" is
# answered by comparing it with what is on disk now, so a value written and
# then reverted disappears from the answer, and the answer is empty after a
# restart by construction — nothing has to remember to clear it.
_startup_config = None


def remember_startup_config(config) -> None:
    """Capture the configuration the running process was built from.

    Called by the gateway lifespan right after the config is pinned. A deep
    copy, so later in-place edits to the live object (the external-agents
    routes mutate it) cannot make the snapshot agree with them.
    """
    global _startup_config
    import copy

    try:
        _startup_config = copy.deepcopy(config)
    except Exception:  # noqa: BLE001 — an uncopyable stand-in (tests): keep the reference
        _startup_config = config


def startup_config():
    """The snapshot, or ``None`` outside a started gateway."""
    return _startup_config


def restart_pending() -> list[str]:
    """Restart-only paths whose on-disk value differs from the running one.

    ``[]`` when there is no snapshot (CLI processes, tests): nothing can be
    said, and saying "a restart is pending" with nothing to compare would be
    a guess.
    """
    if _startup_config is None:
        return []
    try:
        from nerve.config import get_config

        live = get_config()
    except Exception:  # noqa: BLE001 — no config loaded
        return []
    return restart_required(_startup_config, live)


def note_applied(path: str, value) -> None:
    """Record that the running process now honours ``value`` at ``path``.

    For the one restart-only path a live handler applies itself:
    ``telegram.allowed_users`` after a successful ``/pair``. Rebuilds the
    startup snapshot with that single leaf replaced, so the next reload does
    not report a change the channel already honours. No-op without a
    snapshot; a path that names nothing is ignored.
    """
    global _startup_config
    if _startup_config is None:
        return
    parts = path.split(".")
    nodes = [_startup_config]
    for part in parts[:-1]:
        node = getattr(nodes[-1], part, _UNSET)
        if node is _UNSET or not dataclasses.is_dataclass(node):
            return
        nodes.append(node)
    if not hasattr(nodes[-1], parts[-1]):
        return
    rebuilt = dataclasses.replace(nodes[-1], **{parts[-1]: value})
    for parent, part in zip(reversed(nodes[:-1]), reversed(parts[:-1])):
        rebuilt = dataclasses.replace(parent, **{part: rebuilt})
    _startup_config = rebuilt


def reload_failures(summary: dict) -> dict[str, str]:
    """The subsystems in a :func:`reload_all` summary that failed, mapped to why.

    ``reload_all`` never raises and keeps going after a failure, so this is the
    only way to tell a reload that applied everything from one that applied part
    of it. An empty dict means every subsystem took the new config.
    """
    return {
        name: outcome[len(_ERROR_PREFIX):]
        for name, outcome in summary.items()
        if isinstance(outcome, str) and outcome.startswith(_ERROR_PREFIX)
    }


def _external_agents_service():
    """The running external-agents sweeper, or ``None`` outside a live gateway."""
    try:
        from nerve.gateway.routes._deps import get_deps

        return get_deps().external_agents_sync
    except Exception:  # noqa: BLE001 — no gateway (CLI, tests): nothing to re-point
        return None


def _workflow_run_service():
    """The running workflow-run service, or ``None`` outside a live gateway."""
    try:
        from nerve.workflows import get_workflow_run_service

        return get_workflow_run_service()
    except Exception:  # noqa: BLE001 — no gateway (CLI, tests): nothing to re-point
        return None


def _repoint(new_config, engine, cron_service) -> list[str]:
    """Hand *new_config* to the long-lived objects still holding the old one.

    Replacing the process-wide config object covers everything that reads it per
    use, but the services built during start-up each kept their own reference. A
    service left pointing at the previous object is worse than a uniformly stale
    daemon: half the process runs on the new config and half on the old, with
    nothing to say which half is which.

    This list is deliberately short, and shrinking it is the better fix wherever
    it can be done: the agent backends used to need re-pointing and now resolve
    config through a callable onto the engine's attribute instead, which also
    removed a second-level cache (``codex``) that re-pointing alone would have
    missed. Prefer that shape — one authority, resolved per read — over adding a
    holder here, because every holder here is a place the two halves can drift.

    Only objects whose config reads all happen per use are re-pointed. A value
    some other object *derived* at construction — a semaphore's size, a
    scheduler's timezone, a bot's cached allow-list, a bound socket — is not
    rebuilt and still needs a restart.

    Returns a description of every holder that could not be re-pointed (normally
    empty). Never raises: having loaded the config, a reload should report which
    part of the hand-off failed rather than lose the whole step. It can only
    report what it attempts, which is the other reason to keep the list short.
    """
    problems: list[str] = []

    def hand_over(label: str, target) -> None:
        if target is None:
            return
        try:
            target.config = new_config
        except Exception as e:  # noqa: BLE001 — report, don't abandon the rest
            problems.append(f"{label}: {e}")
            logger.warning(
                "Could not re-point the %s at the reloaded config: %s", label, e,
            )

    hand_over("cron service", cron_service)
    if engine is not None and hasattr(engine, "config"):
        # Assignment, not a method call: the engine's setter takes the new object
        # and moves the collaborators it seeded (the session manager's backend
        # and model defaults) in the same step, and its backends read config
        # through it, so the whole agent subtree lands together.
        hand_over("agent engine", engine)
        # Every notification setting is read at send time, so re-pointing the
        # service is all it takes for channels, expiry and quiet hours to follow
        # a reload. The Telegram *channel* is not here because it needs nothing:
        # it resolves config through a callable. Its allow-list is still
        # restart-only, cached as a set when the bot was built.
        hand_over(
            "notification service", getattr(engine, "notification_service", None),
        )

    # The workflow-run service holds its own reference and reads through it at
    # use, so the budget ceiling, the concurrency limit, the warning fraction and
    # the journal location all follow a reload. Its poll cadence does not: the
    # monitor loop was handed an interval when it started, which is the
    # start-up-derived case above and still wants a restart.
    hand_over("workflow run service", _workflow_run_service())

    # The external-agents sweeper keeps its own reference, and the routes that
    # add, remove or toggle a target mutate the process config in place. Left on
    # the old object it would keep rendering the old target list while every
    # toggle reported success.
    sweeper = _external_agents_service()
    if sweeper is not None:
        try:
            sweeper.update_config(new_config)
        except Exception as e:  # noqa: BLE001
            problems.append(f"external-agents sync: {e}")
            logger.warning(
                "Could not re-point the external-agents sync at the reloaded "
                "config: %s", e,
            )

    return problems


async def _reconcile_slack(new_config, engine) -> str | None:
    """Ask the installed Slack lifecycle owner to reconcile this generation."""
    if engine is None:
        return None
    try:
        runtime = engine.get_channel_runtime("slack")
        if runtime is None:
            return None
        return await runtime.reconcile(new_config)
    except Exception as e:  # noqa: BLE001 — report the subsystem, continue reload
        detail = str(e) or type(e).__name__
        logger.warning("Slack reload failed: %s", detail)
        return f"{_ERROR_PREFIX}{detail}"


def _reconcile_transcription(old_config, new_config, engine) -> str | None:
    """Turned on, or another model named: try the voice model again now.

    Without this, ``transcription.enabled: true`` after ``false`` would wait
    for the next start of the Telegram bot to install a missing model (and a
    failed attempt for a day). An installed model needs nothing: messages
    read the setting as they arrive.
    """
    new = getattr(new_config, "transcription", None)
    if engine is None or new is None or not new.enabled:
        return None
    old = getattr(old_config, "transcription", None)
    if old is not None and old.enabled and old.model == new.model:
        return None
    try:
        channel = engine.channel("telegram")
        reconsider = getattr(channel, "reconsider_transcription", None)
        return reconsider() if callable(reconsider) else None
    except Exception as e:  # noqa: BLE001 — report the subsystem, continue reload
        detail = str(e) or type(e).__name__
        logger.warning("Voice transcription reload failed: %s", detail)
        return f"{_ERROR_PREFIX}{detail}"


def _reload_hosted_keys(engine) -> str | None:
    """Read the gateway key file of the running hosted channels again."""
    if engine is None:
        return None
    try:
        runtime = engine.get_channel_runtime("hosted")
        if runtime is None:
            return None
        return runtime.reload_keys()
    except Exception as e:  # noqa: BLE001 - report the subsystem and continue
        detail = str(e) or type(e).__name__
        logger.warning("Hosted channel key reload failed: %s", detail)
        return f"{_ERROR_PREFIX}{detail}"


def _reload_actor_context_keys() -> str | None:
    """Read the gateway key file of the actor context check again.

    ``None`` unless external mode checks the actor context
    (``auth.external.gateway_jwks_file``). A changed key file, tenant or
    agent takes effect here as well.
    """
    try:
        from nerve.gateway.auth import reload_actor_context_keys

        return reload_actor_context_keys()
    except Exception as e:  # noqa: BLE001 - report the subsystem and continue
        detail = str(e) or type(e).__name__
        logger.warning("Actor context key reload failed: %s", detail)
        return f"{_ERROR_PREFIX}{detail}"


async def _republish_hosted_subscriptions(engine) -> str | None:
    """Send the hosted subscriptions to the gateway again.

    The filters, ``pr_watch`` and ``inbox`` follow a reload this way, and so
    do the repository watch (``sync.github_repos``: switched on or off, its
    repositories and settings) and ``email.enabled``; the gateway keeps the
    newest subscription it received. (In poll mode they follow with the
    rebuilt source runners.) ``None`` for a runtime that sends no
    subscriptions. When no stream sent them, a "not sent yet" note, not an
    error: every stream that connects sends the current subscriptions before
    Nerve reads from it, so the gateway gets them, and an error would make
    workspace sync run the whole reload again on every cycle.
    """
    if engine is None:
        return None
    try:
        runtime = engine.get_channel_runtime("hosted")
        if runtime is None:
            return None
        return await runtime.republish_subscriptions()
    except Exception as e:  # noqa: BLE001 - report the subsystem and continue
        detail = str(e) or type(e).__name__
        logger.warning("Hosted subscriptions: %s", detail)
        return f"{_ERROR_PREFIX}{detail}"


def _email_reload_notes(new_config, engine) -> tuple[str | None, str | None]:
    """What a reload says about ``email.enabled``: a warning and a restart line.

    Nothing while email is switched off or while its channel runs. Without
    usable ``channels.hosted`` settings, the warning of the startup check.
    With usable settings but no email channel in this process, because the
    settings became usable after startup or the hosted runtime did not
    start, a restart line: the channel is built only at startup.
    """
    email = getattr(new_config, "email", None)
    if not getattr(email, "enabled", False):
        return None, None
    from nerve.channels.hosted.providers import EMAIL, email_warning

    warning = email_warning(new_config)
    if warning is not None:
        logger.warning("config reload: %s", warning)
        return warning, None
    try:
        runtime = engine.get_channel_runtime("hosted") if engine is not None else None
    except Exception:  # noqa: BLE001 - a stand-in engine without runtimes
        runtime = None
    if EMAIL.name in (getattr(runtime, "channels", None) or {}):
        return None, None
    note = (
        "email.enabled is set and the channels.hosted settings are usable, but this "
        "process has no email channel: it is built at startup, so restart Nerve"
    )
    logger.warning("config reload: %s", note)
    return note, "email.enabled: the email channel starts at the next restart"


def _hosted_source_restart_lines(new_config, engine) -> list[str]:
    """The restart lines of a reload for the generic hosted sources that are
    switched on but have no consumer in this process: ``sync.linear`` and the
    entries of ``sync.hosted_sources``.

    The consumer of a provider's records is built only at startup. A source
    that a reload switches on, or an entry that it adds, therefore takes no
    record and sends no subscription until a restart, and without this line
    the reload would look complete. Nothing for a source whose consumer runs,
    and nothing without usable ``channels.hosted`` settings: a restart would
    not help then, and ``nerve doctor`` names what is missing.
    """
    from nerve.channels.hosted.sources import LINEAR, hosted_source_entries

    try:
        wanted = [LINEAR] if new_config.sync.linear.enabled else []
        wanted += [provider for provider, _ in hosted_source_entries(new_config)]
        if not wanted or new_config.channels.hosted.problems():
            return []
    except AttributeError:  # a stand-in config without these sections
        return []
    try:
        runtime = engine.get_channel_runtime("hosted") if engine is not None else None
    except Exception:  # noqa: BLE001 - a stand-in engine without runtimes
        runtime = None
    running = getattr(runtime, "sources", None) or {}
    return [
        f"{'sync.linear' if provider == LINEAR else f'sync.hosted_sources.{provider}'}.enabled: "
        f"the {provider} source starts at the next restart"
        for provider in wanted if provider not in running
    ]


async def reload_all(engine, cron_service, config_dir: Path) -> dict:
    """Re-read config and hot-reload all reloadable subsystems.

    Returns a per-subsystem summary dict; :func:`reload_failures` turns it into
    the list of subsystems that did not take the new config. Never raises — each
    step is guarded — so a caller that does not inspect the summary is claiming a
    success it has not checked.
    """
    from nerve.config import get_config, load_config, set_config

    summary: dict = {}

    # Captured before set_config replaces it, since the comparison below needs
    # the values the running process is actually using.
    try:
        old_config = get_config()
    except Exception:  # noqa: BLE001 — no config set yet (early boot, tests)
        old_config = None

    # 1. Config object — so lockdown and settings changes engage everywhere.
    try:
        new_config = load_config(config_dir)
        if old_config is not None and any(
            getattr(old_config, key, None) != getattr(new_config, key, None)
            for key in ("use_postgresql", "postgresql_dsn", "tenant_id", "workflow_id")
        ):
            raise ValueError("Storage configuration changes require a restart")
        set_config(new_config)
    except Exception as e:  # noqa: BLE001 — e.g. an invalid edit; report, keep going
        summary["config"] = f"{_ERROR_PREFIX}{e}"
        logger.warning("config reload failed: %s", e, exc_info=True)
    else:
        summary["config"] = "reloaded"
        # Not an error — the reload applied everything it can. Reported so the
        # caller can tell "applied" from "cannot apply without a restart".
        pending = restart_required(old_config, new_config)
        email, email_restart = _email_reload_notes(new_config, engine)
        if email is not None:
            summary["email"] = email
        if email_restart is not None:
            pending.append(email_restart)
        pending.extend(_hosted_source_restart_lines(new_config, engine))
        if pending:
            summary["restart_required"] = "; ".join(pending)
            logger.warning(
                "config reload: these changed but need a restart to take "
                "effect: %s", summary["restart_required"],
            )
        stale = _repoint(new_config, engine, cron_service)
        if stale:
            # The config itself loaded, so this is its own line: the daemon is
            # running the new config in some places and the old one in others,
            # which is the state worth shouting about.
            summary["services"] = f"{_ERROR_PREFIX}{'; '.join(stale)}"
        slack = await _reconcile_slack(new_config, engine)
        if slack is not None:
            summary["slack"] = slack
        transcription = _reconcile_transcription(old_config, new_config, engine)
        if transcription is not None:
            summary["transcription"] = transcription
        hosted = _reload_hosted_keys(engine)
        if hosted is not None:
            summary["hosted"] = hosted
        actor_keys = _reload_actor_context_keys()
        if actor_keys is not None:
            summary["actor_context"] = actor_keys

    # 2. Cron jobs + sources.
    if cron_service is not None:
        try:
            summary["cron"] = await cron_service.reload()
        except Exception as e:  # noqa: BLE001
            summary["cron"] = f"{_ERROR_PREFIX}{e}"
        try:
            summary["sources"] = await cron_service.reload_sources()
        except Exception as e:  # noqa: BLE001
            summary["sources"] = f"{_ERROR_PREFIX}{e}"
    subscriptions = await _republish_hosted_subscriptions(engine)
    if subscriptions is not None:
        summary["subscriptions"] = subscriptions

    # 3. MCP servers.
    if engine is not None:
        try:
            servers = await engine.reload_mcp_config()
            summary["mcp"] = f"{len(servers)} server(s)"
        except Exception as e:  # noqa: BLE001
            summary["mcp"] = f"{_ERROR_PREFIX}{e}"

    # 4. Skills (re-scan the workspace and platform skill dirs).
    mgr = getattr(engine, "_skill_manager", None) if engine is not None else None
    if mgr is not None:
        try:
            skills = await mgr.discover()
            summary["skills"] = f"{len(skills)} discovered"
        except Exception as e:  # noqa: BLE001
            summary["skills"] = f"{_ERROR_PREFIX}{e}"

    return summary

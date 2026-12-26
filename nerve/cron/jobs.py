"""Cron job definitions and persistence.

Jobs are defined in a YAML file and loaded at startup.
"""

from __future__ import annotations

import logging
import math
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any

import yaml

if TYPE_CHECKING:
    from nerve.agent.mcp_selection import McpSelection
    from nerve.cron.gates import CronGate

logger = logging.getLogger(__name__)


# Scheduler ids the daemon owns; a job defined in system.yaml/jobs.yaml may not
# claim one. `source:` is reserved as a whole namespace rather than as the set of
# runners that happen to be live: source runners register as `source:<name>`, and
# which ones exist depends on the sync config, so reserving only the live ones
# would let a job take `source:telegram` while telegram is switched off and then
# be silently replaced the moment it is switched back on.
RESERVED_JOB_IDS = frozenset({"cleanup", "wakeup_sweep"})
RESERVED_JOB_ID_PREFIX = "source:"


def is_reserved_job_id(job_id: str) -> bool:
    """True if *job_id* belongs to the daemon and can't be used by a cron job."""
    return job_id in RESERVED_JOB_IDS or job_id.startswith(RESERVED_JOB_ID_PREFIX)


def describe_reserved_job_ids() -> str:
    """Human-readable summary of the reservation, for logs and CLI output."""
    return (
        f"{', '.join(sorted(RESERVED_JOB_IDS))}, "
        f"and anything starting with '{RESERVED_JOB_ID_PREFIX}'"
    )


def _none_to_empty(value: Any) -> Any:
    """``None`` becomes ``[]``; every other value is returned verbatim.

    A bare ``run_if:`` / ``skip_when_idle:`` key parses to None and means "no
    gates". Nothing else does — see :meth:`CronJob.from_dict`.
    """
    return [] if value is None else value


def _listed(d: dict, key: str) -> Any:
    """The value of ``key``; None only when the key is not there.

    A bare ``mcp_only:`` parses to None too. It says nothing about which
    servers are meant, so it is passed on as a value that validation refuses.
    """
    return ("" if d[key] is None else d[key]) if key in d else None


@dataclass
class CronJob:
    """A cron job definition."""
    id: str
    schedule: str  # crontab expression or interval (e.g., "*/30 * * * *", "2h")
    prompt: str = ""  # The message/instruction sent to the agent (inline)
    # Path to a file containing the prompt. Relative paths resolve against
    # the directory of the YAML file the job was loaded from. When set, the
    # file is read fresh on every run (edits apply without a restart) and
    # multiple jobs may share the same prompt file. Takes precedence over
    # the inline prompt; the inline prompt acts as a fallback if the file
    # is unreadable.
    prompt_file: str = ""
    # Workflow-run declaration: instead of prompting a cron session, the
    # job launches a budget-capped workflow run (see nerve/workflows) and
    # returns immediately — the run notifies on its own. Required keys:
    # 'engine', 'prompt', and a positive numeric 'budget_usd'. Optional:
    # title, model, effort, cwd. Takes precedence over prompt/prompt_file.
    workflow: dict | None = None
    description: str = ""
    model: str = ""  # Override model; empty = use config default
    effort: str = ""  # Override reasoning effort (low/medium/high/xhigh/max); empty = source default (cron_effort)
    # Agent backend for this job's sessions: "claude", "codex" or
    # "antigravity"; empty = agent.cron_backend. With a backend and no model,
    # the job runs that backend's cron model. A persistent job whose backend
    # changes starts a new chat: a session never changes its backend.
    backend: str = ""
    # Per-job prompt-cache TTL override: "5m", "1h" or "auto"; empty = use
    # agent.cache_ttl from config. See nerve/agent/cache_policy.py.
    cache_ttl: str = ""
    # Per-job context window of a Claude session, as written: `400k`, `1M`
    # or a number of tokens; empty = agent.context_window from config, else
    # the CLI's own choice. See nerve/agent/context_window.py.
    context_window: str = ""
    # The MCP servers of the job's sessions: ``mcp_only`` names the ones they
    # get (an empty list is none), ``mcp_exclude`` the ones they do not get.
    # None = the key is not there; with neither key a session gets them all.
    # See nerve/agent/mcp_selection.py.
    mcp_only: list[str] | None = None
    mcp_exclude: list[str] | None = None
    # The built-in tools and the tools of Nerve that the job's sessions get,
    # and no other; None = no such limit. It does not limit MCP servers.
    tools_only: list[str] | None = None
    # Single tools of MCP servers that the job's sessions do not get, by
    # server: {"chrome": ["browser_run_code_unsafe"]}; None = the key is not
    # there.
    mcp_tools_exclude: dict[str, list[str]] | None = None
    session_mode: str = "isolated"  # "isolated" (new session per run) or "persistent" (reuse context)
    context_rotate_hours: int = 24  # Hours before persistent context is rotated (0 = never)
    context_rotate_at: str = ""  # Time of day to rotate (e.g. "04:00"); overrides hours-based rotation
    reminder_mode: bool = False  # Persistent only: send short reminder instead of full prompt on subsequent runs
    catchup: bool = True  # Fire once on startup if missed while server was down
    enabled: bool = True
    lock: bool = False  # When True, prevent concurrent runs of this job (next run waits for previous)
    # Run gates — preconditions evaluated before each fire. Each entry is a
    # spec dict like {"type": "tasks", "status": "pending"}. All gates must
    # pass (AND) for the job to run. See nerve/cron/gates.py.
    run_if: list[dict] = field(default_factory=list)
    # Legacy shorthand for a "messages" gate, kept for backward compatibility.
    skip_when_idle: list[str] = field(default_factory=list)  # Source names to check; skip run if no new messages
    idle_consumer: str = "inbox"  # Consumer cursor name for the idle check
    show_session_label: bool = True  # Show "Session: ..." in notification messages
    metadata: dict = field(default_factory=dict)
    # Built run gates (derived from run_if + legacy fields in __post_init__).
    # Not serialized; excluded from equality/repr.
    gates: list["CronGate"] = field(
        default_factory=list, init=False, repr=False, compare=False,
    )
    # Resolved absolute path for prompt_file (set by from_dict/load_jobs).
    # Not serialized; excluded from equality/repr.
    prompt_path: Path | None = field(
        default=None, init=False, repr=False, compare=False,
    )

    def __post_init__(self) -> None:
        self.gates = self._build_gates()
        self._validate_backend()
        self._validate_mcp()
        if self.workflow is not None:
            self._validate_workflow()
        elif not self.prompt and not self.prompt_file:
            raise ValueError(
                f"Cron job {self.id!r} needs a 'prompt', 'prompt_file', "
                "or 'workflow'"
            )
        if self.prompt_file and self.prompt_path is None:
            # Direct construction (tests, programmatic) — resolve against cwd.
            self.prompt_path = Path(self.prompt_file).expanduser()

    def _validate_backend(self) -> None:
        """Normalize ``backend`` and refuse a name that is no backend.

        Raises ValueError, so the job is dropped at load with a log: a typo
        would otherwise fail every run of the job.
        """
        from nerve.config import AGENT_BACKENDS

        # Only a missing value is "no backend": YAML reads `no` and `off` as
        # False, which must be refused like any other name.
        self.backend = "" if self.backend is None else str(self.backend).strip().lower()
        if not self.backend:
            return
        if self.backend not in AGENT_BACKENDS:
            raise ValueError(
                f"Cron job {self.id!r}: 'backend' must be one of "
                f"{AGENT_BACKENDS}, got {self.backend!r}"
            )
        if self.workflow is not None:
            raise ValueError(
                f"Cron job {self.id!r}: 'backend' does not apply to a "
                "workflow job (the workflow's 'engine' selects the backend)"
            )

    @property
    def mcp_selection(self) -> "McpSelection":
        """The MCP servers and tools of the job's sessions."""
        from nerve.agent.mcp_selection import parse_selection

        return parse_selection(
            self.mcp_only, self.mcp_exclude, self.tools_only, self.mcp_tools_exclude,
        )

    def _validate_mcp(self) -> None:
        """Refuse a choice of MCP servers that cannot be read.

        Raises ValueError, so the job is dropped at load with a log: it must
        not run with the servers that the file wants to keep from it.
        """
        try:
            selection = self.mcp_selection
        except ValueError as e:
            raise ValueError(f"Cron job {self.id!r}: {e}") from e
        if selection and self.workflow is not None:
            raise ValueError(
                f"Cron job {self.id!r}: 'mcp_only', 'mcp_exclude', "
                "'tools_only' and 'mcp_tools_exclude' do not apply to a workflow job"
            )

    def _validate_workflow(self) -> None:
        """Validate the workflow declaration at construction time.

        Raises ValueError with a precise message so invalid jobs are
        dropped at load with a log, same as jobs missing a prompt.
        """
        w = self.workflow
        if not isinstance(w, dict):
            raise ValueError(
                f"Cron job {self.id!r}: 'workflow' must be a mapping, "
                f"got {type(w).__name__}"
            )
        if not str(w.get("engine") or "").strip():
            raise ValueError(
                f"Cron job {self.id!r}: workflow needs a non-empty 'engine'"
            )
        if not str(w.get("prompt") or "").strip():
            raise ValueError(
                f"Cron job {self.id!r}: workflow needs a non-empty 'prompt'"
            )
        budget = w.get("budget_usd")
        if (
            isinstance(budget, bool)
            or not isinstance(budget, (int, float))
            or budget <= 0
            or not math.isfinite(float(budget))
        ):
            raise ValueError(
                f"Cron job {self.id!r}: workflow needs a positive finite "
                f"numeric 'budget_usd', got {budget!r}"
            )
        sandbox = w.get("sandbox")
        if sandbox is not None and sandbox != "":
            from nerve.workflows.service import _SANDBOX_MODES, ENGINE_CODEX

            if not isinstance(sandbox, str) or sandbox not in _SANDBOX_MODES:
                raise ValueError(
                    f"Cron job {self.id!r}: workflow 'sandbox' must be one of "
                    f"{', '.join(_SANDBOX_MODES)}, got {sandbox!r}"
                )
            if str(w.get("engine") or "").strip() != ENGINE_CODEX:
                raise ValueError(
                    f"Cron job {self.id!r}: workflow 'sandbox' is only "
                    f"supported for {ENGINE_CODEX} runs"
                )

    def resolve_prompt(self) -> str:
        """Return the effective prompt for a run.

        Reads prompt_file fresh on every call so edits apply without a
        restart. Falls back to the inline prompt if the file is unreadable;
        raises if neither is usable.
        """
        if self.prompt_path is not None:
            try:
                return self.prompt_path.read_text(encoding="utf-8")
            except OSError as e:
                if self.prompt:
                    logger.error(
                        "Cron job %s: cannot read prompt_file %s (%s) — "
                        "falling back to inline prompt",
                        self.id, self.prompt_path, e,
                    )
                    return self.prompt
                raise RuntimeError(
                    f"Cron job {self.id!r}: cannot read prompt_file "
                    f"{self.prompt_path} and no inline prompt fallback: {e}"
                ) from e
        return self.prompt

    def _build_gates(self) -> list["CronGate"]:
        """Construct gate objects from run_if plus the legacy shorthand.

        A spec that cannot be built raises out of __post_init__ and takes the
        whole job with it — see :func:`nerve.cron.gates.build_gates` for why that
        beats quietly dropping the gate. The same goes for the two fields
        themselves: both hold whatever the config said (from_dict normalizes only
        a bare key), so either may be the wrong shape here, and a shape nobody
        can read is not permission to run the job unguarded.

        Messages name the job and the offending value, because that is what the
        operator has to go and fix — and for a spec, what reaches the reload's
        400.
        """
        from nerve.cron.gates import GateConfigError, build_gates

        if not isinstance(self.run_if, list):
            raise GateConfigError(
                f"Cron job {self.id!r}: 'run_if' must be a list of gate specs, "
                f"got {self.run_if!r}"
            )
        specs: list[dict] = list(self.run_if)
        # Translate the legacy skip_when_idle shorthand into a messages gate
        # so old configs keep working without rewrites.
        if not isinstance(self.skip_when_idle, list):
            raise GateConfigError(
                f"Cron job {self.id!r}: 'skip_when_idle' must be a list of "
                f"source names, got {self.skip_when_idle!r}"
            )
        if self.skip_when_idle:
            specs.append({
                "type": "messages",
                "sources": list(self.skip_when_idle),
                "consumer": self.idle_consumer,
            })
        try:
            return build_gates(specs)
        except GateConfigError as e:
            raise GateConfigError(f"Cron job {self.id!r}: {e}") from e

    @classmethod
    def from_dict(
        cls, d: dict, base_dir: Path | None = None, *, gates: bool = True,
    ) -> CronJob:
        """Build a job from its YAML mapping.

        ``gates=False`` attaches the gate specs without building them. Only
        ``nerve config validate`` wants that: it never loads the bundle's gate
        plugins, so every plugin-provided type looks unregistered to it, and
        building would refuse jobs that are in fact fine. It checks the specs
        itself instead — per type and per field — and reports an unrecognized
        type as unverified rather than wrong.
        """
        job = cls(
            id=d["id"],
            schedule=d["schedule"],
            prompt=d.get("prompt", ""),
            # Blank means unset: it is truthy, and it outranks ``prompt`` below,
            # so a stray space would beat a perfectly good inline prompt and
            # then fail every run trying to read a file named for a space.
            prompt_file=str(d.get("prompt_file") or "").strip(),
            workflow=d.get("workflow"),
            description=d.get("description", ""),
            model=d.get("model", ""),
            effort=d.get("effort", ""),
            backend=d.get("backend"),
            cache_ttl=d.get("cache_ttl", ""),
            # Kept as written (YAML reads `600000` as a number). The run reads
            # the size, so a value that is no size never drops the job.
            context_window=(
                "" if d.get("context_window") is None
                else str(d["context_window"]).strip()
            ),
            mcp_only=_listed(d, "mcp_only"),
            mcp_exclude=_listed(d, "mcp_exclude"),
            tools_only=_listed(d, "tools_only"),
            mcp_tools_exclude=_listed(d, "mcp_tools_exclude"),
            session_mode=d.get("session_mode", "isolated"),
            context_rotate_hours=int(d.get("context_rotate_hours", 24)),
            context_rotate_at=d.get("context_rotate_at", ""),
            reminder_mode=bool(d.get("reminder_mode", False)),
            catchup=d.get("catchup", True),
            enabled=d.get("enabled", True),
            lock=bool(d.get("lock", False)),
            # A bare `run_if:` parses to None, which means "no gates" and must
            # not reach gate construction. Only None is normalized: any other
            # wrong shape (`run_if: {}`) is kept verbatim so validation can
            # reject it, rather than silently reading as an ungated job.
            #
            # Held back when gates aren't being built, so __post_init__ has
            # nothing to construct; the real values are attached below.
            run_if=_none_to_empty(d.get("run_if")) if gates else [],
            skip_when_idle=(
                _none_to_empty(d.get("skip_when_idle")) if gates else []
            ),
            idle_consumer=d.get("idle_consumer", "inbox"),
            show_session_label=d.get("show_session_label", True),
            metadata=d.get("metadata", {}),
        )
        if not gates:
            # Attached after construction, so ``gates`` stays empty while the
            # specs are still there to be inspected. The pair is deliberately
            # inconsistent and only validation ever sees it.
            job.run_if = _none_to_empty(d.get("run_if"))
            job.skip_when_idle = _none_to_empty(d.get("skip_when_idle"))
        if job.prompt_file:
            p = Path(job.prompt_file).expanduser()
            if not p.is_absolute() and base_dir is not None:
                p = (base_dir / p).resolve()
            job.prompt_path = p
        return job


def merge_jobs(system_jobs: list[CronJob], user_jobs: list[CronJob]) -> list[CronJob]:
    """The jobs that run: a user job replaces the system job with the same id.

    System jobs come first, in their order; a user job with a new id follows.
    The scheduler and the setup checklist both use this merge.
    """
    jobs_by_id = {j.id: j for j in system_jobs}
    for j in user_jobs:
        jobs_by_id[j.id] = j
    return list(jobs_by_id.values())


def _with_default_run_if(
    item: Any, default_run_if: Callable[[str], list[dict]] | None,
) -> Any:
    """*item* with the default gates of its job as ``run_if``, when it states
    none; otherwise *item* itself.

    A ``run_if`` or ``skip_when_idle`` key that is there, even bare or empty,
    is the file's answer: only an entry with neither gets a default.
    """
    if default_run_if is None or not isinstance(item, dict):
        return item
    if "run_if" in item or "skip_when_idle" in item:
        return item
    job_id = item.get("id")
    specs = default_run_if(job_id) if isinstance(job_id, str) else None
    return {**item, "run_if": specs} if specs else item


#: The keys of a job that limit the MCP servers and tools of its sessions.
LIMIT_KEYS = ("mcp_only", "mcp_exclude", "tools_only", "mcp_tools_exclude")


def load_jobs(
    jobs_file: Path,
    strict: bool = False,
    errors: list[str] | None = None,
    *,
    build_gates: bool = True,
    default_run_if: Callable[[str], list[dict]] | None = None,
    refused_limits: set[str] | None = None,
) -> list[CronJob]:
    """Load cron jobs from a YAML file.

    By default this is *tolerant*: a YAML parse failure or an invalid job entry
    is logged and skipped (so a typo never takes down daemon startup). With
    ``strict=True`` any such failure raises :class:`nerve.config.ConfigError`
    instead — used by hot-reload so a malformed file is refused rather than
    silently unscheduling every job. A missing file is never an error (returns
    ``[]``) in either mode.

    Pass ``errors`` to collect per-job failures instead of raising or logging
    them: each bad entry appends one message and is skipped, and the jobs that
    did build are still returned. ``nerve config validate`` needs that, because
    raising on the first bad job would hide every problem after it in the same
    file, and its whole job is to list them all in one pass. File-level failures
    still follow ``strict``.

    ``build_gates=False`` is passed straight to :meth:`CronJob.from_dict`; see
    there for who wants it and why.

    ``default_run_if`` gives the run gates of a job whose entry states none.
    It is called with the id of each entry that has neither a ``run_if`` nor
    a ``skip_when_idle`` key, and a non-empty answer becomes the entry's
    ``run_if``; each job that gets one is logged. A default that does not
    build is logged as an error and left out: the entry loads as the file has
    it. The scheduler passes it for ``system.yaml``, so that a built-in job
    has the gates it ships with without the file stating them.

    ``refused_limits`` collects the id of each entry that is skipped and names
    one of :data:`LIMIT_KEYS`. The scheduler passes it for ``jobs.yaml``: the
    built-in job of such an id must not run in the entry's place, with every
    server and tool that the entry wants to keep from it.
    """
    if not jobs_file.exists():
        logger.info("No cron jobs file at %s", jobs_file)
        return []

    try:
        with open(jobs_file) as f:
            data = yaml.safe_load(f) or {}
    except Exception as e:
        logger.error("Failed to load cron jobs from %s: %s", jobs_file, e)
        if strict:
            from nerve.config import ConfigError
            raise ConfigError(f"Failed to parse cron file {jobs_file}: {e}") from e
        return []

    jobs_data = data.get("jobs", []) if isinstance(data, dict) else data
    if not isinstance(jobs_data, list):
        if strict:
            from nerve.config import ConfigError
            raise ConfigError(
                f"Cron file {jobs_file} must contain a 'jobs:' list"
            )
        logger.error("Cron file %s has no valid 'jobs' list — ignoring", jobs_file)
        return []

    jobs = []
    for item in jobs_data:
        try:
            entry = _with_default_run_if(item, default_run_if)
            try:
                job = CronJob.from_dict(
                    entry, base_dir=jobs_file.parent, gates=build_gates,
                )
            except (KeyError, TypeError, ValueError) as e:
                if entry is item:
                    raise
                # The default may be what does not build, and the file never
                # stated it: the entry loads as written. If the entry itself
                # is at fault, this raises what it would have raised.
                job = CronJob.from_dict(
                    item, base_dir=jobs_file.parent, gates=build_gates,
                )
                logger.error(
                    "Cron job %s: its default gates do not build (%s). It "
                    "runs as %s has it, on every schedule.",
                    job.id, e, jobs_file.name,
                )
                entry = item
            jobs.append(job)
            if entry is not item:
                logger.info(
                    "Cron job %s: %s states no run_if for it, so it runs "
                    "under its default gates (%s). Write `run_if: []` to run "
                    "it on every schedule.",
                    job.id, jobs_file.name,
                    "; ".join(gate.describe() for gate in job.gates) or "not built",
                )
        except (KeyError, TypeError, ValueError) as e:
            if (
                refused_limits is not None and isinstance(item, dict)
                and isinstance(item.get("id"), str)
                and any(key in item for key in LIMIT_KEYS)
            ):
                refused_limits.add(item["id"])
            message = f"Invalid cron job in {jobs_file}: {item!r} — {e}"
            if errors is not None:
                errors.append(message)
                continue
            logger.warning("Invalid cron job definition: %s — %s", item, e)
            if strict:
                from nerve.config import ConfigError
                raise ConfigError(message) from e

    logger.info("Loaded %d cron jobs from %s", len(jobs), jobs_file)
    return jobs


def save_jobs(jobs: list[CronJob], jobs_file: Path) -> None:
    """Save cron jobs to a YAML file.

    Guarded even though nothing calls it today: the file it writes is
    ``<workspace>/config/cron/jobs.yaml`` on a migrated install, which is tracked
    config, and a guard added when the first caller appears is a guard that was
    missing for however long the caller took to notice.
    """
    from nerve.config import ensure_path_not_tracked_config

    ensure_path_not_tracked_config(jobs_file, "save cron jobs to")
    jobs_file.parent.mkdir(parents=True, exist_ok=True)
    data = {"jobs": []}
    for job in jobs:
        data["jobs"].append({
            "id": job.id,
            "schedule": job.schedule,
            "prompt": job.prompt,
            "prompt_file": job.prompt_file,
            "workflow": job.workflow,
            "description": job.description,
            "model": job.model,
            "effort": job.effort,
            "backend": job.backend,
            "cache_ttl": job.cache_ttl,
            "context_window": job.context_window,
            # Left out when not set: a null is refused at load.
            **{
                key: value for key, value in (
                    ("mcp_only", job.mcp_only), ("mcp_exclude", job.mcp_exclude),
                    ("tools_only", job.tools_only),
                    ("mcp_tools_exclude", job.mcp_tools_exclude),
                ) if value is not None
            },
            "session_mode": job.session_mode,
            "context_rotate_hours": job.context_rotate_hours,
            "context_rotate_at": job.context_rotate_at,
            "reminder_mode": job.reminder_mode,
            "catchup": job.catchup,
            "enabled": job.enabled,
            "lock": job.lock,
            "run_if": job.run_if,
            "skip_when_idle": job.skip_when_idle,
            "idle_consumer": job.idle_consumer,
            "show_session_label": job.show_session_label,
            "metadata": job.metadata,
        })

    with open(jobs_file, "w") as f:
        yaml.safe_dump(data, f, default_flow_style=False)

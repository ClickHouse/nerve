"""YAML config loader with local overrides.

Loads config.yaml (committed) and merges config.local.yaml (gitignored secrets) on top.
Supports ~ expansion in paths and environment variable references.
"""

from __future__ import annotations

import json
import logging
import math
import os
import re
import unicodedata
import uuid
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from nerve import paths
from nerve.agent.context_window import lenient_context_window, parse_context_window
from nerve.coerce import FALSY, TRUTHY
from nerve.coerce import as_bool as _as_bool
from nerve.coerce import coerced as _coerced
from nerve.coerce import lenient_float as _lenient_float
from nerve.coerce import lenient_int as _lenient_int
from nerve.inference_principal import direct_client_headers, has_custom_header_line
from nerve.sources.source_json import SourceJSONError, check_source_json_object, pointer_tokens

import yaml

logger = logging.getLogger(__name__)

# Default Claude models — update HERE when Anthropic ships a new generation.
#
# This block is the only place a default model id is spelled. Every other
# site (the setup writer, the Bedrock geo-prefixed ids, the Claude CLI's
# ``opus``, ``sonnet``, ``haiku`` and ``fable`` aliases, the terminal wizard's
# example line) references these names, and ``tests/test_default_models.py``
# fails on a model-id literal anywhere else under ``nerve/`` — so the next
# update is one edit here plus the regenerated goldens, examples and docs.
DEFAULT_MODEL = "claude-opus-5-6"               # agent.model (conversations)
# A Bedrock install keeps the 5.5 models: on 2026-12-21 Bedrock offers Opus 5.6
# and Sonnet 5.6 only under the ``global`` and ``us`` prefixes (no ``eu``, ``jp``
# or ``au`` inference profile), and the installer writes the prefix of the
# instance's own geography. Move the two with DEFAULT_MODEL and
# DEFAULT_SONNET_MODEL once those profiles exist.
DEFAULT_BEDROCK_MODEL = "claude-opus-5-5"           # agent.model that the installer writes for Bedrock
DEFAULT_BEDROCK_SONNET_MODEL = "claude-sonnet-5-5"  # the cron, recall and memorize models it writes for Bedrock
DEFAULT_CRON_MODEL = "claude-sonnet-5-6"        # agent.cron_model
DEFAULT_TITLE_MODEL = "claude-haiku-5-5"        # agent.title_model
DEFAULT_RECALL_MODEL = "claude-sonnet-5-6"      # memory.recall_model
DEFAULT_MEMORIZE_MODEL = "claude-sonnet-5-6"    # memory.memorize_model
DEFAULT_FAST_MODEL = "claude-haiku-5-5"         # memory.fast_model; also the CLI's ``haiku`` alias
DEFAULT_FALLBACK_MODEL = "claude-fable-5-2"     # Fable entry of the built-in model menu; also the CLI's ``fable`` alias
DEFAULT_SONNET_MODEL = "claude-sonnet-5-6"      # Sonnet entry of the built-in model menu; also the CLI's ``sonnet`` alias
DEFAULT_EFFORT = "xhigh"                        # agent.effort (conversations); max is slower for no real gain on the 5.5 models

# The Claude models of the composer's model menu when ``agent.models`` is
# unset: the newest model of each tier, largest first. Update it when a tier
# gets a new model. Bare Anthropic API IDs: they do not apply on Bedrock, where
# model IDs are region-prefixed.
DEFAULT_CLAUDE_MODELS: tuple[str, ...] = (
    DEFAULT_FALLBACK_MODEL,
    DEFAULT_MODEL,
    DEFAULT_SONNET_MODEL,
    "claude-haiku-5-5",
)

# Runtime queue of session ids to auto-resume after ``nerve restart --resume``.
# The CLI appends ids here (synchronously, before triggering the restart) and
# the fresh daemon drains it on startup. Kept next to the other machine-local
# runtime state (pid/log/db) and independent of ``-c`` so writer and reader
# always agree — which is why it goes through the path provider rather than a
# literal home: with NERVE_HOME set, a hardcoded path would have the CLI write
# one file and the daemon read another.
RESUME_QUEUE_FILE = paths.nerve_path("resume-after-restart")


def _deep_merge(base: dict, override: dict) -> dict:
    """Recursively merge override into base, returning a new dict."""
    result = base.copy()
    for key, value in override.items():
        if key in result and isinstance(result[key], dict) and isinstance(value, dict):
            result[key] = _deep_merge(result[key], value)
        else:
            result[key] = value
    return result


def _normalize_anthropic_base_url(value: Any) -> str:
    """Return ``anthropic_base_url`` without a trailing ``/`` or ``/v1``.

    The SDK clients and the Claude CLI add ``/v1/...`` themselves, so a value
    that ends in ``/v1`` would otherwise request ``/v1/v1/messages``. Raises
    ValueError for a value that is not an http or https URL with a host. The
    URL may not carry credentials: it is logged, and the key goes in
    ``anthropic_api_key``.
    """
    url = "" if value is None else str(value).strip()
    if not url:
        return ""
    parts = urlsplit(url)
    if (
        parts.scheme not in ("http", "https")
        or not parts.hostname
        or parts.username is not None
        or parts.query
        or parts.fragment
    ):
        raise ValueError(
            "anthropic_base_url must be an http:// or https:// URL with a host "
            "and no credentials, query or fragment"
        )
    url = url.rstrip("/")
    return url.removesuffix("/v1")


def _expand_path(p: str | None) -> Path | None:
    """Expand a configured path; a blank value means "not set" (``None``).

    Blank has to mean unset because ``Path("")`` is ``Path(".")``, which is
    *truthy*. Callers spell their defaults as ``_expand_path(...) or
    <default>``, so a key written ``runs_dir: ""`` — or left as a bare
    ``runs_dir:`` with a stray space after it — would otherwise sail past the
    fallback and quietly mean "the directory the daemon was started in": run
    journals, proxy auth material, and the gate-plugin directory whose ``*.py``
    files get imported and executed, all landing somewhere nobody chose, with
    nothing logged to say so. ``gateway.ssl`` is sharper still because it has no
    fallback at all — ``enabled`` is "cert and key are both set", so a blank
    cert would switch TLS *on* with ``.`` as the certificate file. Blank there
    means TLS off.

    Expansion covers ``~`` and environment variables that are set, and the
    blank check is applied to what comes back out as well: a variable that is
    set but *empty* (``NERVE_RUNS_DIR=`` in a unit file or a compose env block)
    expands to nothing and would land right back on ``Path(".")``. An unset
    ``$VAR`` is a different case — ``expandvars`` leaves it in the string
    verbatim, which yields a literal, obviously-wrong path instead of another
    silent "unset", and that is the more useful failure. Stripping happens
    before ``expanduser`` because ``expanduser`` only expands a leading ``~``,
    so ``" ~/runs"`` would otherwise keep its tilde.
    """
    if p is None:
        return None
    expanded = os.path.expanduser(os.path.expandvars(str(p).strip())).strip()
    if not expanded:
        return None
    return Path(expanded)


def _setting_str(value: object, default: str = "") -> str:
    """The same "blank means unset" rule for path settings that stay ``str``.

    A few settings are declared ``str`` rather than ``Path`` because something
    downstream expands them instead, so they never reach :func:`_expand_path`
    and need the rule spelled out again. Writing it once keeps the two from
    drifting: the ``or <default>`` idiom on its own catches ``""`` and a missing
    key but not ``"  "``, which is truthy and survives to become a directory
    named for a space, created relative to wherever the process happened to
    start. Where there is no default, ``""`` *is* the unset value and callers
    gate on it, so whitespace would read as deliberately configured.

    Non-strings are stringified rather than rejected, matching the surrounding
    ``str(d.get(...))`` calls; a wrong *type* is a separate concern from a blank
    value, and it surfaces as an obviously-wrong path rather than a silent one.
    """
    return str(value or "").strip() or default


def _str_list(value: object, *, clean: bool = False) -> object:
    """Copy a ``list[str]`` field's value, or hand a non-list straight through.

    ``list("a@b.com")`` is nineteen single-character entries, and a builder that
    widens the value itself gets there before ``@_coerced`` can intervene — at
    which point nothing downstream can tell the result from a genuine list. So a
    non-list is returned untouched for :func:`nerve.coerce.coerce_scalars` to
    wrap as one element, which is what a ``${VAR}`` reference on a list field
    means.

    ``clean`` additionally strips each entry and drops the blanks, for the fields
    that were already doing that.
    """
    if not isinstance(value, list):
        return value
    if clean:
        return [s for s in (str(v or "").strip() for v in value) if s]
    return list(value)
class ConfigError(ValueError):
    """Raised when configuration cannot be loaded (e.g. an unresolved
    required ``${ENV_VAR}`` reference)."""


# Matches an escaped ``$$`` (literal dollar) or a ``${...}`` reference.
# We deliberately only interpolate the *braced* form so that values which
# legitimately contain a bare ``$`` — bcrypt ``password_hash`` (``$2b$..``),
# jwt secrets, connection strings — are never touched.
_ENV_REF_RE = re.compile(r"\$\$|\$\{([^}]*)\}")


def _interpolate_str(value: str, missing: list[str]) -> str:
    """Resolve ``${VAR}`` / ``${VAR:-default}`` references in a single string.

    * ``${VAR}``            — required; if unset, the name is appended to
      ``missing`` and the reference is left intact (the caller raises).
    * ``${VAR:-default}``   — use ``default`` when VAR is unset *or* empty
      (shell ``:-`` semantics).
    * ``$$``                — an escaped literal ``$`` (so ``$${X}`` yields the
      literal text ``${X}``).
    """

    def _replace(match: re.Match[str]) -> str:
        if match.group(0) == "$$":
            return "$"
        expr = match.group(1)
        if ":-" in expr:
            name, default = expr.split(":-", 1)
            name = name.strip()
            resolved = os.environ.get(name)
            return resolved if resolved else default
        name = expr.strip()
        if not name:
            # `${}` — almost certainly a typo. Leave it intact rather than
            # emitting a confusing "missing variable: ''" error.
            return match.group(0)
        if name in os.environ:
            return os.environ[name]
        missing.append(name)
        return match.group(0)

    return _ENV_REF_RE.sub(_replace, value)


def _interpolate_env(obj: Any, missing: list[str]) -> Any:
    """Recursively resolve ``${ENV_VAR}`` references in all string values of a
    merged config structure. Non-string leaves are returned unchanged."""
    if isinstance(obj, dict):
        return {k: _interpolate_env(v, missing) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_interpolate_env(v, missing) for v in obj]
    if isinstance(obj, str):
        return _interpolate_str(obj, missing)
    return obj


def _resolve_env_refs(merged: dict[str, Any]) -> dict[str, Any]:
    """Interpolate ``${ENV_VAR}`` references across a merged config dict,
    raising :class:`ConfigError` listing every unresolved required variable."""
    missing: list[str] = []
    resolved = _interpolate_env(merged, missing)
    if missing:
        names = ", ".join(sorted(set(missing)))
        raise ConfigError(
            f"Unresolved required environment variable(s) in config: {names}. "
            "Set them in the environment, or use ${VAR:-default} to supply a "
            "fallback."
        )
    return resolved


# --- Multi-source config resolution ----------------------------------------- #
#
# Configuration is assembled from up to four layers, lowest precedence first:
#
#   1. defaults.yaml                   — optional defaults of whoever runs the
#      instance, for what the other layers leave out (read_defaults_layer)
#   2. workspace/config/settings.yaml  — shareable, git-tracked settings (the
#      portable surface synced from a remote workspace repo)
#   3. config.yaml                     — machine-local base (the historical file)
#   4. config.local.yaml               — machine-local secrets / overrides
#
# ${ENV_VAR} interpolation is applied once at the end. This keeps existing
# single-file installs working unchanged (layer 1 absent → prior behavior) while
# letting shared settings live in the workspace.


def _path_exists(path: Path) -> bool:
    """``path.exists()`` that answers ``False`` for a path this account cannot
    even stat.

    ``Path.exists()`` raises ``PermissionError`` when a parent directory may not
    be traversed. The host side of a Docker deployment hits that on Linux:
    ``config.yaml`` names the container's workspace under ``/root``, which the
    host's user cannot look into, and there is nothing of ours to read there.
    For the config loader an unreachable path is an absent one; a file we can
    see but not open is still reported by the caller (``open()`` fails).
    """
    try:
        return path.exists()
    except OSError as e:
        logger.debug("config: %s is not reachable from this account (%s); treating it as absent", path, e)
        return False


def _read_yaml_mapping(path: Path, *, strict: bool = False) -> dict[str, Any]:
    """Read a YAML file into a dict; ``{}`` if absent or empty.

    ``strict`` controls what happens when the file parses to something that
    isn't a mapping — a list, a bare string, a number. Without it the file is
    ignored with a warning, which is a bad failure mode for a config layer:
    every key it was supposed to supply silently reverts to whatever the lower
    layers said, and validation reports the bundle as fine. A truncated write,
    a `yq` mishap, or a merge conflict resolved into a sequence all produce
    exactly this shape.

    An *empty* file (or one that is nothing but comments) still yields ``{}``
    in both modes — the shipped ``settings.yaml`` scaffold is all comments and
    parses to ``None``, so treating that as an error would break every fresh
    install.

    Every way this can fail is raised as :class:`ConfigError` rather than
    escaping as a parser or OS exception, so the callers that route around a
    broken config (``nerve doctor``, ``config validate``, the reload paths) can
    report it instead of showing a traceback. That includes the file being
    unreadable: a mode-600 file owned by another user, or one deleted between
    the ``exists()`` check and the open, is a config problem like any other and
    deserves the same one-line message naming the path and the reason.

    The content is decoded as UTF-8 rather than in whatever encoding the locale
    implies. The daemon usually runs under a service manager with ``LC_ALL=C``,
    where the interpreter's default is ASCII unless it manages to coerce the
    locale to C.UTF-8 — so on a box that lacks that locale, a settings file with
    an accent in a name or a prompt hint refuses to load under the service
    manager and loads fine from an interactive shell, which is a miserable thing
    to debug. YAML is UTF-8 by spec, so pinning it is also the correct reading
    of the file.
    """
    if not _path_exists(path):
        return {}
    try:
        with open(path, encoding="utf-8") as f:
            data = yaml.safe_load(f)
    except yaml.YAMLError as e:
        raise ConfigError(f"Failed to parse {path}: {e}") from e
    except (OSError, UnicodeDecodeError) as e:
        # A file that exists but cannot be read — mode 000, a directory in its
        # place, a dead mount — or one whose bytes are not the encoding we pinned.
        # Same promise as a parse failure: the callers that route around a broken
        # config report it, they don't show a traceback.
        raise ConfigError(f"Cannot read {path}: {e}") from e
    if data is None:
        return {}
    if not isinstance(data, dict):
        if strict:
            raise ConfigError(
                f"{path}: root must be a mapping of config keys, got "
                f"{type(data).__name__}"
            )
        logger.warning("config: %s is not a mapping — ignoring", path)
        return {}
    return data


def workspace_config_dir(workspace: Path) -> Path:
    """The git-syncable config subtree inside a workspace (``<ws>/config``)."""
    return Path(workspace) / "config"


# The reviewed surface of a workspace: what a locked instance takes as
# instruction rather than as data, and therefore what may only arrive as a
# reviewed, merged commit.
#
# It is not one directory because the layout is not one directory. ``config/``
# is the declarative half. ``skills/`` is executable policy in all but name: a
# SKILL.md is model-invocable text carrying its own ``allowed-tools``
# frontmatter, and ``SkillManager.discover`` indexes whatever is on disk at
# startup and on every reload without consulting lockdown, so a file dropped
# there is live on the next sync. The skill endpoints already refuse under
# lockdown; refusing the endpoint and not the file it would have written is not
# a refusal. The root instruction files are the system prompt itself — the
# standing orders every turn starts from.
#
# Not a discovery list, and deliberately not derived from one:
# ``nerve.agent.prompts.PROMPT_FILES`` also names TASK.md, which is runtime state
# the agent maintains and has to go on being able to write.
REVIEWED_DIRS = ("config", "skills")
REVIEWED_ROOT_FILES = frozenset({
    "AGENTS.md", "SOUL.md", "IDENTITY.md", "USER.md", "TOOLS.md",
})


def workspace_reviewed_paths(workspace: Path) -> list[Path]:
    """Every member of the reviewed surface of ``workspace``, subtrees first.

    One list so the write guard and sync's dirty-state check ask about the same
    files. They answer different questions — may this be written, has this been
    edited locally — and when the two disagreed about what the surface *is*, a
    skill the reviewer never saw was both writable and invisible to sync.
    """
    ws = Path(workspace)
    return [ws / name for name in REVIEWED_DIRS] + [
        ws / name for name in sorted(REVIEWED_ROOT_FILES)
    ]


def workspace_settings_file(workspace: Path) -> Path:
    """Shareable settings file inside a workspace (``<ws>/config/settings.yaml``)."""
    return workspace_config_dir(workspace) / "settings.yaml"


# Filenames served at /favicon.ico when one is present in the tracked config
# subtree, best format first. Only one should exist; the order decides it if
# several do.
#
# A convention rather than a setting. The file has to travel with the config repo
# to be worth anything — a fleet pointed at one repo is exactly the case where
# telling the instances apart in a tab bar matters — and the config subtree is
# already synced, already reviewed, and already the surface a proposal may touch.
# A path setting would add a second thing to keep in step with the file, and a
# machine-local path in shared settings is the mistake `gateway.ssl.cert` is
# documented as: a box without that file. There is nothing here to misconfigure.
_FAVICON_FILES: tuple[tuple[str, str], ...] = (
    ("favicon.svg", "image/svg+xml"),
    ("favicon.png", "image/png"),
    ("favicon.ico", "image/x-icon"),
)

# Sent with the favicon, and the reason SVG can be on the list above.
#
# An SVG fetched through ``<link rel="icon">`` is an image and scripts in it do
# not run, but the same URL *navigated to* is a same-origin document, and there
# they do — the standard stored-XSS shape for uploaded SVG. The token this UI
# authenticates with lives in ``localStorage``, so a script reaching that origin
# reaches the session.
#
# What makes it worth a header rather than a note: an agent may propose a favicon
# (SVG is text, so it fits through ``propose_config_change``), and the effect
# classifier there judges by what a file causes the daemon to *run*, which is
# nothing — so a reviewer is shown a graphic with no notice attached. Reviewing
# an icon for embedded script is not a thing to ask of them.
#
# ``default-src 'none'`` stops script and every outbound request; ``img-src
# data:`` keeps an embedded raster working, since design tools emit them; and
# ``style-src 'unsafe-inline'`` keeps ordinary SVG styling working. ``nosniff``
# is for the raster formats: it stops a ``favicon.png`` that is really HTML from
# being re-interpreted as HTML.
FAVICON_RESPONSE_HEADERS: dict[str, str] = {
    "Content-Security-Policy": (
        "default-src 'none'; img-src data:; style-src 'unsafe-inline'"
    ),
    "X-Content-Type-Options": "nosniff",
}


def workspace_favicon(workspace: Path) -> tuple[Path, str] | None:
    """The tracked favicon and its content type, or ``None`` if there is none.

    Answered per call rather than cached at start-up, so a favicon that arrives
    by sync — or is simply dropped in — is served without a restart.

    The candidate is resolved and required to stay inside the config subtree,
    which matters more here than the feature's size suggests. Git tracks
    symlinks, so a config repo can carry ``config/favicon.png ->
    /etc/shadow``; the route that serves this is unauthenticated by design,
    since a browser asks for a favicon before anyone logs in. Following the link
    would turn "set your own favicon" into an unauthenticated read of any file
    the daemon can open, and a reviewer skimming a config PR would see a
    plausible filename.
    """
    config_root = workspace_config_dir(workspace)
    for name, content_type in _FAVICON_FILES:
        candidate = config_root / name
        if not candidate.is_file():
            continue
        if not _is_within(candidate, config_root):
            logger.warning(
                "Ignoring %s: it resolves outside the tracked config subtree %s",
                candidate, config_root,
            )
            continue
        return candidate, content_type
    return None


def _load_workspace_settings(workspace: Path) -> dict[str, Any]:
    """Load ``workspace/config/settings.yaml``.

    The ``workspace`` key is stripped: the workspace location is resolved from
    the machine-local config *before* this file is read, so honoring a
    ``workspace`` value here would be circular.

    Read strictly. This is the layer that arrives from a shared repo, where
    nobody is watching the daemon's log — a file of the wrong shape has to
    fail loudly rather than evaporate into ``{}``.
    """
    data = _read_yaml_mapping(workspace_settings_file(workspace), strict=True)
    if "workspace" in data:
        logger.warning(
            "config: ignoring 'workspace' key in workspace/config/settings.yaml "
            "(the workspace location must come from config.yaml or the default)"
        )
        data = {k: v for k, v in data.items() if k != "workspace"}
    return data


# The literal an unresolved ``${VAR}`` reference leaves behind. Interpolation is
# a string substitution, so a reference nothing resolved is still sitting in the
# value — which is how a "present" secret can turn out to be nothing of the kind.
_UNRESOLVED_REF = "${"

# The two variables that anchor lockdown outside every file on the box. Set in
# the service definition (systemd ``Environment=``, docker ``-e``), which is the
# one place neither the agent nor a config edit reaches.
LOCKDOWN_ANCHOR_ENV = "NERVE_LOCKDOWN"
WORKSPACE_ANCHOR_ENV = "NERVE_WORKSPACE"
# Turns ``setup.local_secrets`` off from the service definition, so the setup
# page of an instance whose connections the operator provides cannot be talked
# into storing a credential by a file on the box. One-way, like the anchor.
LOCAL_SECRETS_ENV = "NERVE_SETUP_LOCAL_SECRETS"

def _require_auth_mapping(value: Any, where: str) -> None:
    """Refuse an ``auth`` section that is present but not a mapping.

    Reading a malformed section as "no auth" would turn a broken or tampered
    configuration into a passwordless instance.
    """
    if value is not None and not isinstance(value, dict):
        raise ConfigError(
            f"auth in {where} must be a mapping of settings, got "
            f"{type(value).__name__} {value!r}. A malformed auth section is refused "
            f"rather than read as 'no authentication'."
        )


def _normalise_layer_auth(layer: dict[str, Any], where: str) -> dict[str, Any]:
    """Validate and normalise one layer's ``auth`` section before any merge.

    A non-mapping ``auth`` is refused. A null ``auth:`` becomes ``{}``:
    :func:`_deep_merge` replaces a lower section with ``None``, so a bare
    ``auth:`` line would erase the ``password_hash`` and ``jwt_secret`` below
    it. Other sections keep that merge behavior, because removing them resets
    a default rather than removing protection.

    Mutates and returns ``layer``.
    """
    _require_auth_mapping(layer.get("auth"), where)
    if "auth" in layer and layer["auth"] is None:
        layer["auth"] = {}
    return layer


def lockdown_anchor() -> bool:
    """Whether the environment forces this instance into lockdown.

    Hardening the flag's *value* does nothing about which file supplies it, and
    that file is chosen by ``workspace:`` in the machine-local ``config.yaml``.
    One local edit repoints the workspace at a tree whose ``settings.yaml`` says
    nothing, lockdown evaluates to false, the machine layers come back, and with
    them ``auth.jwt_secret``. Every guarantee in this module rests on a file the
    thing being guarded against can rewrite. The anchor is the way out: an
    environment variable set by whatever starts the daemon is outside the config
    tree, outside the workspace, and outside anything the agent can edit.

    **The anchor can only lock.** The effective state is this OR the tracked
    flag, so ``NERVE_LOCKDOWN=false`` and an unset variable both mean "the
    environment has no opinion", never "force unlocked". Monotonicity is the
    property worth having: once an operator has anchored a box, nothing that
    arrives in a file can take it back — including a file the agent wrote. It
    also means the anchor cannot be used to *escape* a locked tracked config;
    unlocking still takes a reviewed, merged change.

    An empty value is "no opinion" rather than an error, unlike an empty
    ``lockdown:`` in the tracked file. ``Environment=NERVE_LOCKDOWN=`` and a
    bare ``docker -e NERVE_LOCKDOWN`` both produce it, and under the OR above it
    can only ever fail to *add* a restriction — the tracked flag still decides.
    An unreadable value is refused, because the only other reading is "no
    opinion", which would silently discard an operator's intent to lock.
    """
    raw = os.environ.get(LOCKDOWN_ANCHOR_ENV)
    if raw is None:
        return False
    text = raw.strip().lower()
    if not text or text in FALSY:
        return False
    if text in TRUTHY:
        return True
    raise ConfigError(
        f"{LOCKDOWN_ANCHOR_ENV}={raw!r} is neither true nor false. Accepted "
        f"spellings are true/false, 1/0, yes/no, on/off (case-insensitive); "
        f"unset or empty means the environment has no opinion and the tracked "
        f"settings decide. Refused rather than assumed, because assuming would "
        f"mean discarding an instruction to lock this instance."
    )


def _anchored_workspace() -> Path:
    """The workspace an env-anchored instance must use.

    Anchoring the flag alone buys nothing. ``workspace:`` still comes from the
    machine-local ``config.yaml``, so an attacker who can write that file
    repoints the workspace and gets an instance that is locked *onto config they
    supplied* — strictly worse than an unlocked one, because it now treats that
    tree as its sole authority and stops reading anything else. The anchor has
    to cover both, so the two variables are a single deployment unit: whatever
    sets ``NERVE_LOCKDOWN`` sets ``NERVE_WORKSPACE`` beside it.

    Refused rather than defaulted. Falling back to ``~/nerve-workspace`` would
    quietly re-admit a path that is a machine-local decision, and defaulting is
    how an operator ends up believing an anchor holds when it does not.
    """
    raw = os.environ.get(WORKSPACE_ANCHOR_ENV, "").strip()
    if not raw:
        raise ConfigError(
            f"{LOCKDOWN_ANCHOR_ENV} anchors this instance in lockdown, but "
            f"{WORKSPACE_ANCHOR_ENV} is not set. Anchoring the flag alone is not "
            f"an anchor: the workspace — which selects the settings.yaml that is "
            f"then the only source of truth — would still come from the "
            f"machine-local config.yaml. Set both in the service definition "
            f"(systemd Environment=, docker -e)."
        )
    workspace = _expand_path(raw)
    if workspace is None or not workspace.is_absolute():
        raise ConfigError(
            f"{WORKSPACE_ANCHOR_ENV}={raw!r} must be an absolute path — a "
            f"relative one means a different directory in every process that "
            f"reads it."
        )
    return workspace


def local_secrets_denied_by_environment() -> bool:
    """Whether the environment forbids the setup page to store credentials.

    ``NERVE_SETUP_LOCAL_SECRETS`` is read the way the lockdown anchor is, and
    with the same one-way rule: a falsy value (``0``, ``false``, ``no``,
    ``off``) turns ``setup.local_secrets`` off whatever the files say; a
    truthy, empty or unset one is "no opinion" and leaves the files to decide.
    The environment can take the page's permission to store a credential
    away, never grant it over a tracked ``false`` — so an operator who
    provisions an instance to keep nothing on disk keeps that guarantee
    whatever a file on the box says later.

    An unreadable value is refused rather than read as "no opinion", because
    that reading would discard an operator's instruction to keep credentials
    off this machine.
    """
    raw = os.environ.get(LOCAL_SECRETS_ENV)
    if raw is None:
        return False
    text = raw.strip().lower()
    if not text or text in TRUTHY:
        return False
    if text in FALSY:
        return True
    raise ConfigError(
        f"{LOCAL_SECRETS_ENV}={raw!r} is neither true nor false. Accepted "
        f"spellings are true/false, 1/0, yes/no, on/off (case-insensitive); "
        f"unset or empty means the environment has no opinion and "
        f"setup.local_secrets in the settings decides. Refused rather than "
        f"assumed, because assuming would mean discarding an instruction to "
        f"keep credentials off this instance."
    )


def _as_lockdown(value: Any) -> bool:
    """Parse the ``lockdown`` flag, refusing anything that isn't a plain yes/no.

    Every other boolean in this module is coerced *leniently*: a value nobody can
    parse falls back to the field's declared default, so one typo in a section
    that isn't even switched on cannot stop the daemon from booting. That trade
    is the wrong way round here, because this field's default is ``False``, and
    ``False`` is the position in which nothing else is protected — the
    machine-local layers come back, the legacy cron directory comes back, and
    runtime writes to tracked config are allowed again. Guessing "off" from a
    value we could not read would quietly undo every guarantee the flag exists to
    make, and it would do it on a box nobody is watching. So an unreadable value
    is a hard :class:`ConfigError` instead: the instance does not start, and
    ``nerve config validate`` reports it before the change is ever merged.

    ``None`` (a bare ``lockdown:`` in YAML, or the key absent) is off — that is
    the file declining to set the flag, which is what the default is for. An
    *empty string* is not: it arrives from an environment variable that exists
    and carries no value, and while blanking a variable is a perfectly good way
    to switch an ordinary feature off, the one switch that governs whether
    anything else is enforced must not be flipped by a value that says nothing.
    Spell a default-unlocked box ``${VAR:-false}``.
    """
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    shown = repr(value)
    if isinstance(value, str):
        # The flag decides which layers get merged, so it is read before the
        # single post-merge interpolation pass and has to resolve its own
        # reference — otherwise `lockdown: ${NERVE_LOCKDOWN}` is judged as the
        # literal string it still is, which is truthy whatever the variable says.
        resolved = _interpolate_str(value, []).strip()
        if resolved.lower() in TRUTHY:
            return True
        if resolved.lower() in FALSY:
            return False
        if resolved != value.strip():
            shown = f"{value!r} (which resolved to {resolved!r})"
        if _UNRESOLVED_REF in resolved:
            raise ConfigError(
                f"lockdown: {shown} names an environment variable that is not "
                f"set, so whether this instance is locked cannot be determined. "
                f"Set it, or write ${{VAR:-false}} to declare the unlocked "
                f"default explicitly."
            )
    raise ConfigError(
        f"lockdown must be true or false, got {shown}. Accepted spellings are "
        f"true/false, 1/0, yes/no, on/off (case-insensitive); an empty value is "
        f"not one of them. Refused rather than assumed, because assuming would "
        f"mean assuming 'unlocked' — the setting that drops every restriction "
        f"lockdown exists to impose."
    )


def _as_local_secrets(value: Any) -> bool:
    """Parse ``setup.local_secrets``, refusing anything that isn't a plain yes/no.

    The lenient coercion every other boolean gets falls back to the field's
    default for a value it cannot read — and this field's default is ``True``,
    the position in which the setup page stores every credential it is
    handed. An operator who wrote ``local_secrets: flase`` into the tracked
    settings meant to keep credentials off this instance; reading that as
    "allowed" would undo the instruction with one log line as the only
    signal, and the first person through the page would store the keys the
    setting exists to keep away. So the key is read the way ``lockdown`` is:
    real booleans and the documented spellings pass, anything else is a hard
    :class:`ConfigError`.

    A bare key (``local_secrets:``, YAML ``null``) is ``False`` — the rule
    every boolean in this module follows (see :func:`nerve.coerce.as_bool`):
    a key written with no value is "off", never "use the default", because
    here the default is the permissive position and a value that says
    nothing must not grant it. That is also what ``lockdown`` does with its
    bare key — read it as the restrictive position — which for that flag
    happens to be its default. An *empty string* is not a bare key: it comes
    from a ``${VAR}`` that is set to nothing, and is refused like ``lockdown``
    refuses it.

    By the time this runs the ``${VAR}`` pass is over, so a reference that
    did not resolve has already been refused by name; what reaches here is
    the resolved text, judged as the setting's value.
    """
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    if isinstance(value, str):
        text = value.strip().lower()
        if text in TRUTHY:
            return True
        if text in FALSY:
            return False
    raise ConfigError(
        f"setup.local_secrets must be true or false, got {value!r}. Accepted "
        f"spellings are true/false, 1/0, yes/no, on/off (case-insensitive); an "
        f"empty value is not one of them. Refused rather than assumed, because "
        f"assuming would mean assuming 'true' — letting the setup page store on "
        f"this instance the credentials the setting exists to keep off it."
    )


def _resolved(path: Path) -> Path:
    """``path`` with symlinks followed; the path itself if it cannot be resolved."""
    try:
        return path.resolve()
    except (OSError, RuntimeError, ValueError):
        return path


def _is_within(path: Path, root: Path) -> bool:
    """True if ``path`` resolves inside ``root``, symlinks followed.

    Both sides are resolved, so ``..`` segments, an absolute path elsewhere, a
    symlink pointing out of the tree, and a path inside the workspace but
    outside its ``config/`` subtree all answer False. An unreadable path (a
    symlink loop, a permission refusal partway up) answers False too: not being
    able to establish that something is contained is not containment.

    Note what resolving ``root`` too means: containment is judged *relative to
    wherever root actually is*. If ``root`` is itself a symlink out of the tree,
    everything under it is contained and this answers True — correctly, for the
    question it is asked. Whether ``root`` is the tree it claims to be is a
    separate question, and :func:`lockdown_workspace_problems` is where it is
    asked.
    """
    try:
        return path.resolve().is_relative_to(root.resolve())
    except (OSError, RuntimeError, ValueError):
        return False


def _is_lexically_within(path: Path, root: Path) -> bool:
    """True if ``path`` *names* a location under ``root``, symlinks not followed.

    The counterpart to :func:`_is_within`, and needed because the two disagree
    exactly where a symlink is. ``_is_within`` answers "where does this path end
    up", which is the right question for a path that reaches into the subtree
    from outside. It is the wrong question for a reviewed *name*: put a symlink
    at ``config/settings.yaml`` and the resolved path leaves the subtree, so a
    guard that only resolves concludes the write is none of its business and
    permits it — writing, through the link, the file the daemon then loads as
    tracked config.

    ``normpath`` collapses ``.`` and ``..`` textually, without touching the
    filesystem, which is the point: a lexical comparison a symlink can influence
    would answer the resolved question again. Collapsing ``..`` across a
    symlinked directory can name a location the OS would not, so this can
    over-refuse; callers pair it with :func:`_is_within` and only ever add
    refusals that way.
    """
    try:
        return Path(os.path.normpath(path)).is_relative_to(os.path.normpath(root))
    except (OSError, RuntimeError, ValueError):
        return False


def read_machine_layers(config_dir: Path) -> dict[str, Any]:
    """The machine-local overlay on its own, for diagnostics.

    Lockdown discards these layers, so reporting what was discarded needs a way
    to read them afterwards. Two small YAML reads, not memoized: a caller asking
    for this wants the current contents of the files.
    """
    return _deep_merge(
        _read_yaml_mapping(config_dir / "config.yaml"),
        _read_yaml_mapping(config_dir / "config.local.yaml"),
    )


#: The defaults file of a configuration directory, the lowest layer.
DEFAULTS_FILE_NAME = "defaults.yaml"

# Keys a defaults file cannot state: the workspace is located before any layer
# below the machine's is read, and lockdown belongs to the tracked settings.
_DEFAULTS_REFUSED_KEYS = ("workspace", "lockdown")


def config_defaults_file(config_dir: Path) -> Path:
    """The defaults file of a configuration directory (``<config_dir>/defaults.yaml``)."""
    return Path(config_dir) / DEFAULTS_FILE_NAME


def read_defaults_layer(config_dir: Path) -> dict[str, Any]:
    """The defaults layer of ``config_dir``, or ``{}`` when there is no file.

    ``defaults.yaml`` answers for the settings that no other layer states: it
    sits below the tracked settings, so what an instance says for itself
    always wins. It is for whoever runs the instance for somebody else (a
    hosting platform, the operator of a fleet): a default written there
    belongs to them and moves when they replace the file, where a value
    written into the instance's own ``settings.yaml`` stays as it is until
    somebody edits it. A setting the instance leaves out follows the file,
    then the built-in default.

    Read strictly, like the tracked settings: a file of the wrong shape is an
    error, not an empty layer whose defaults quietly go back to the built-in
    ones. ``workspace`` and ``lockdown`` are dropped with a warning.
    """
    path = config_defaults_file(config_dir)
    data = _read_yaml_mapping(path, strict=True)
    refused = [key for key in _DEFAULTS_REFUSED_KEYS if key in data]
    if refused:
        logger.warning(
            "config: ignoring %s in %s (the workspace location comes from "
            "config.yaml or the default, and lockdown from the tracked settings)",
            ", ".join(f"'{key}'" for key in refused), path,
        )
        data = {k: v for k, v in data.items() if k not in refused}
    return data


def defaults_layer_leaves(config_dir: Path) -> dict[str, Any]:
    """The settings that the defaults file of ``config_dir`` states, by
    dotted path, with the value it gives each: every leaf that holds one.

    These are what setup leaves to the file. The installer writes none of
    its own defaults for the agent, the sessions and the memory models among
    them, the setup page none of the defaults it fills in, and the page does
    not ask for the model or the effort among them
    (:mod:`nerve.setup_writer`, :mod:`nerve.setup_checklist`): a value
    written into the instance's settings would outrank the file and hold the
    instance at that value when the file moves. A leaf with no value
    (``key:`` or ``""``) states nothing.

    Never raises: no file states nothing, and neither does a file that cannot
    be read, which the loader reports.
    """
    try:
        data = _read_yaml_mapping(config_defaults_file(config_dir), strict=True)
    except (ConfigError, OSError):
        return {}
    found: dict[str, Any] = {}

    def _walk(node: dict[str, Any], prefix: str) -> None:
        for key, value in node.items():
            path = f"{prefix}{key}"
            if isinstance(value, dict):
                _walk(value, f"{path}.")
            elif value is not None and value != "":
                found[path] = value

    _walk({k: v for k, v in data.items() if k not in _DEFAULTS_REFUSED_KEYS}, "")
    return found


def defaults_layer_paths(config_dir: Path) -> frozenset[str]:
    """The dotted paths of :func:`defaults_layer_leaves`."""
    return frozenset(defaults_layer_leaves(config_dir))


def _read_config_sources(config_dir: Path, *, workspace: Path | None = None) -> dict[str, Any]:
    """Merge all config layers for ``config_dir`` and resolve ${ENV_VAR} refs.

    Returns the fully-merged, env-interpolated config dict (untyped). Shared by
    :func:`load_config` and :func:`load_mcp_servers` so both see the same view.

    The layers, lowest first: ``defaults.yaml`` (:func:`read_defaults_layer`),
    the tracked settings, ``config.yaml``, ``config.local.yaml``. A locked
    instance reads the tracked settings alone.

    ``workspace`` overrides where the workspace is: the tracked settings file
    is read from there and the ``workspace`` key resolves to it. The host side
    of a Docker deployment needs this — ``config.yaml`` names the *container*
    path while the same directory is bind-mounted somewhere on the host — so
    ``nerve status``/``doctor`` can derive the setup checklist from the real
    files. A lockdown anchor still wins (the environment decides there).
    """
    override = Path(workspace).expanduser() if workspace is not None else None
    base = _read_yaml_mapping(config_dir / "config.yaml")
    local = _read_yaml_mapping(config_dir / "config.local.yaml")
    # Check each layer's ``auth`` before the merge. After it, a valid machine
    # section would hide a broken tracked one, and a bare ``auth:`` would
    # already have replaced the credentials below it.
    _normalise_layer_auth(base, "config.yaml")
    _normalise_layer_auth(local, "config.local.yaml")

    machine = _deep_merge(base, local)
    # An env-anchored instance takes its workspace from the environment too, so
    # that the file which decides everything else cannot decide *which* file that
    # is. Without the anchor nothing changes: the workspace comes from the
    # machine-local config, which is where it has always come from and which is
    # the right place for a per-machine path.
    anchored = lockdown_anchor()
    if anchored:
        workspace = _anchored_workspace()
    elif override is not None:
        workspace = override
    else:
        # The workspace path comes from the machine-local config (or the
        # default), never from the tracked settings file — resolve it first.
        # Best-effort ${VAR}/${VAR:-default} interpolation is applied so an
        # env-based workspace path is honored when locating settings.yaml; an
        # unresolved required ref is left intact here and surfaces later in the
        # full _resolve_env_refs pass.
        ws_raw = machine.get("workspace")
        if isinstance(ws_raw, str) and "${" in ws_raw:
            ws_raw = _interpolate_str(ws_raw, [])
        workspace = _expand_path(ws_raw) or paths.default_workspace()

    ws_settings = _load_workspace_settings(workspace)
    _normalise_layer_auth(ws_settings, "workspace/config/settings.yaml")

    # Lockdown is owned by the *tracked* settings file only, so a local edit to
    # config.yaml/config.local.yaml can't unlock (or fake-lock) an instance — the
    # remote is the authority. When locked, the machine layers are dropped
    # entirely: config comes only from workspace/config + ${ENV_VAR} (secrets from
    # the environment), never from local drop-in files.
    # OR, not override: the environment can add lockdown but never remove it.
    # The tracked flag is still evaluated (and still refuses an unreadable value)
    # so an anchored box doesn't quietly run a bundle nobody can parse.
    locked = _as_lockdown(ws_settings.get("lockdown")) or anchored
    if "lockdown" in machine:
        # Mirrors the warning for a `workspace` key in settings.yaml. Ignoring it
        # is the point of the feature, but ignoring it *in silence* leaves someone
        # who wrote it in the wrong file believing the box is locked when nothing
        # about it is, and no other signal would ever tell them.
        logger.warning(
            "config: ignoring 'lockdown' in config.yaml/config.local.yaml — the "
            "flag is honored only in workspace/config/settings.yaml, so that a "
            "local edit cannot unlock or fake-lock an instance. This instance is "
            "%s.", "LOCKED" if locked else "not locked",
        )
    if locked:
        merged = dict(ws_settings)
        merged["workspace"] = str(workspace)  # keep the machine-local workspace path
        if _path_exists(config_defaults_file(config_dir)):
            # A file on the box, like the machine layers: a locked instance
            # takes nothing from it, and says so once per load.
            logger.warning(
                "config: ignoring %s: this instance is locked and reads only "
                "the tracked settings", config_defaults_file(config_dir),
            )
    else:
        # Precedence, lowest first:
        # defaults.yaml < settings < config.yaml < config.local.yaml
        defaults = _normalise_layer_auth(read_defaults_layer(config_dir), DEFAULTS_FILE_NAME)
        merged = _deep_merge(_deep_merge(_deep_merge(defaults, ws_settings), base), local)
        if override is not None:
            merged["workspace"] = str(workspace)  # the caller's view, not config.yaml's
    # Authoritative: the effective lockdown flag matches the resolution decision.
    merged["lockdown"] = locked
    # The same one-way rule for the setup page's permission to store a
    # credential: the environment can only take it away.
    if local_secrets_denied_by_environment():
        section = merged.get("setup")
        merged["setup"] = {**(section if isinstance(section, dict) else {}), "local_secrets": False}

    return _resolve_env_refs(merged)


@dataclass
class SSLConfig:
    cert: Path | None = None
    key: Path | None = None

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> SSLConfig:
        return cls(cert=_expand_path(d.get("cert")), key=_expand_path(d.get("key")))

    @property
    def enabled(self) -> bool:
        return self.cert is not None and self.key is not None


# Event-loop implementations uvicorn can be asked for (its ``--loop`` option).
# ``auto`` is uvicorn's own default: uvloop whenever it is importable, which it is
# here because ``uvicorn[standard]`` pulls it in.
_GATEWAY_LOOPS = ("asyncio", "uvloop", "auto")

#: The environment variable that gives the address of the web UI when no
#: settings layer names ``gateway.public_url``. A hosted platform can set it
#: for each agent.
PUBLIC_URL_ENV = "NERVE_PUBLIC_ORIGIN"
# The refused addresses that this process logged already, each with where it
# came from: a config is built again at every reload.
_refused_public_urls: set[tuple[str, str]] = set()
# A scheme, a host and an optional port, in ASCII. The host is a name of
# letters, digits, ``-``, ``.`` and ``_``, an IPv4 address or a bracketed IPv6
# address. Nothing else is in the address, so it goes into a message's markup
# as it is.
_PUBLIC_URL_RE = re.compile(
    r"https?://"
    r"(?:\[[0-9A-Fa-f:.]+\]|[A-Za-z0-9](?:[A-Za-z0-9._-]*[A-Za-z0-9])?)"
    r"(?::(?P<port>[0-9]{1,5}))?",
    re.IGNORECASE,
)


def _public_url(value: Any, source: str) -> str:
    """``value`` as the address of the web UI, or ``""`` when it is not one.

    The address is ``http://`` or ``https://``, a host and an optional port; a
    ``/`` at its end is dropped. The web UI is served at the root of its
    address, so an address with a path cannot open a page and is refused,
    like one with credentials, a query or a fragment. A refused value gives
    ``""`` and one warning that names ``source``, the setting or the variable
    that the value came from: a wrong address costs the links in messages and
    must not stop the gateway. A value that still holds a ``${VAR}`` reference
    gives ``""`` without a warning, because the loader reports the reference.
    """
    url = "" if value is None else str(value).strip()
    if not url or "${" in url:
        return ""
    address = url.rstrip("/")
    match = _PUBLIC_URL_RE.fullmatch(address)
    if match and (match["port"] is None or 0 < int(match["port"]) <= 65535):
        return address
    refused = (source, url)
    if refused not in _refused_public_urls:
        _refused_public_urls.add(refused)
        logger.warning(
            "%s must be the address of the web UI: http:// or https://, a host "
            "name or an IP address, an optional port, and nothing after it; "
            "messages get no links to the web UI",
            source,
        )
    return ""


@dataclass
class GatewayConfig:
    host: str = "0.0.0.0"
    port: int = 8900
    ssl: SSLConfig = field(default_factory=SSLConfig)
    # The address at which people open the web UI, for example
    # ``https://nerve.example.com``. Nerve cannot tell it from the bind address
    # (a reverse proxy, a tunnel or a host name can stand in front), so links
    # to the web UI in messages that leave it, such as the session link of a
    # Telegram or Slack notification, are built from this value. Empty means
    # that those messages carry no links. Read at every use, so a reload
    # applies it.
    public_url: str = ""
    # The stdlib loop is the default on purpose. uvloop spawns subprocesses with a
    # full ``fork()``, which copies the parent's page tables: at the ~100 GB RSS a
    # memU-loaded gateway reaches, every spawn — each agent CLI session, each
    # ``gh api`` call of the GitHub source, each cron-gate plugin — blocks the
    # loop for seconds, and the gateway's own HTTP/WebSocket traffic stalls with
    # it. The stdlib loop spawns with ``vfork()`` (milliseconds, independent of
    # process size); uvloop's faster I/O buys nothing at the gateway's request
    # rates. ``uvloop``/``auto`` remain available for a deployment that wants
    # them. Takes effect at startup only.
    loop: str = "asyncio"
    # On SIGTERM or SIGINT, how long to wait for running turns to end before
    # the shutdown. New turns are refused during the wait. 0 means no wait.
    # Under Kubernetes, set it below terminationGracePeriodSeconds so the
    # shutdown that follows can finish. Read when the signal arrives.
    drain_timeout_seconds: int = 0

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> GatewayConfig:
        loop = _setting_str(d.get("loop"), "asyncio").lower()
        if loop not in _GATEWAY_LOOPS:
            raise ValueError(
                f"gateway.loop must be one of {_GATEWAY_LOOPS}, got {loop!r}"
            )
        # A blank value is unset, as for the path settings: the environment's
        # address then applies. A value that is refused does not fall back to
        # it.
        named = _setting_str(d.get("public_url"))
        public_url = (
            _public_url(named, "gateway.public_url") if named
            else _public_url(os.environ.get(PUBLIC_URL_ENV), PUBLIC_URL_ENV)
        )
        return cls(
            host=d.get("host", "0.0.0.0"),
            port=d.get("port", 8900),
            ssl=SSLConfig.from_dict(d.get("ssl", {})),
            loop=loop,
            drain_timeout_seconds=d.get("drain_timeout_seconds", 0),
            public_url=public_url,
        )


@dataclass
class ProviderConfig:
    """LLM provider configuration — controls how Nerve connects to Claude.

    Supported types:
      - "anthropic" (default): Direct Anthropic API or Claude Code proxy.
      - "bedrock": AWS Bedrock. Uses IAM role on EC2/ECS/EKS automatically;
        outside AWS, configure credentials via AWS CLI, env vars, or explicit keys.
    """

    type: str = "anthropic"             # "anthropic" | "bedrock"
    aws_region: str = ""                # Bedrock region (falls back to us-east-1)
    aws_profile: str = ""               # AWS SSO profile name (optional)
    aws_access_key_id: str = ""         # Explicit creds (optional — IAM role preferred)
    aws_secret_access_key: str = ""     # Explicit creds (optional)

    @property
    def is_bedrock(self) -> bool:
        return self.type == "bedrock"

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> ProviderConfig:
        return cls(
            type=d.get("type", "anthropic"),
            aws_region=d.get("aws_region", ""),
            aws_profile=d.get("aws_profile", ""),
            aws_access_key_id=d.get("aws_access_key_id", ""),
            aws_secret_access_key=d.get("aws_secret_access_key", ""),
        )


@dataclass
class PromptRewriteConfig:
    """First-prompt rewrite — refine the opening message of a new chat.

    When enabled, the web UI offers a toggle in the composer of a new
    (empty) chat. With the toggle on, the first prompt is rewritten and
    shown to the user for approval before anything is sent.
    `enabled` here is the server-side master switch: it controls whether
    the feature is offered at all (the per-user toggle lives in the UI).

    The rewrite defaults to the main chat model (`agent.model`) — the
    rewrite shapes the whole conversation, so quality wins over speed
    here. It runs once per chat and the preview shows progress, so the
    extra latency is acceptable. Set `model` to a fast model (e.g. the
    title model) to trade quality for speed/cost.
    """

    enabled: bool = True
    model: str = ""              # empty → falls back to agent.model
    max_tokens: int = 1024
    timeout_seconds: float = 45.0

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> PromptRewriteConfig:
        return cls(
            enabled=d.get("enabled", True),
            model=d.get("model", ""),
            max_tokens=d.get("max_tokens", 1024),
            timeout_seconds=d.get("timeout_seconds", 45.0),
        )


# SDK retries for Anthropic clients that go through the local proxy. The proxy
# does not forward Retry-After on Claude errors, so the SDK falls back to its
# own exponential backoff (0.5 s doubling, capped at 8 s); six retries wait
# roughly 18-24 s in total, long enough to outlast a short rate limit. The
# SDK default of two gives up after about 1.5 s.
PROXY_CLIENT_MAX_RETRIES = 6

# Arguments that every Anthropic SDK client of Nerve gets. The SDK makes no
# OpenTelemetry span of its own and sends no trace context headers. With
# Langfuse on, ``AnthropicInstrumentor`` makes the span of each call (see
# nerve.observability.langfuse). A span of the SDK would give Langfuse a
# second span of the same call, with the same token counts.
ANTHROPIC_CLIENT_OPTIONS: dict[str, Any] = {"open_telemetry": False}

# The Anthropic SDK sends API version 2026-10-21. On Amazon Bedrock, this
# version accepts only Claude 4.7 and later models.
BEDROCK_SDK_MIN_CLAUDE_VERSION = (4, 7)

# ``claude-<family>-<major>[-<minor>]``, for example ``claude-sonnet-4-5``.
_CLAUDE_VERSION_NEW = re.compile(r"claude-[a-z]+-(\d+)(?:-(\d+))?")
# ``claude-<major>[-<minor>]-<family>``, for example ``claude-3-5-haiku``.
_CLAUDE_VERSION_OLD = re.compile(r"claude-(\d+)(?:-(\d+))?-[a-z]+")
# The first IDs: ``claude-2.1`` and ``claude-instant-1.2``, and on Bedrock
# ``claude-v2:1`` and ``claude-instant-v1``.
_CLAUDE_VERSION_FIRST = re.compile(r"claude-(?:instant-)?v?(\d+)(?:[.:](\d+))?")


def claude_model_version(model: str) -> tuple[int, int] | None:
    """The ``(major, minor)`` version that a Claude model ID names.

    Reads bare and dated IDs (``claude-opus-4-1-20250805``), the ``[1m]``
    suffix, Bedrock IDs with a region prefix, a version suffix and a
    context window (``us.anthropic.claude-sonnet-4-5-20250929-v1:0``,
    ``anthropic.claude-3-haiku-20240307-v1:0:48k``), the first IDs
    (``claude-2.1``, ``anthropic.claude-v2:1``,
    ``anthropic.claude-instant-v1``), and an ARN that ends in such an ID.
    ``None`` for an ID that it cannot read, for example an application
    inference profile ARN or an alias.
    """
    m = model.strip().lower().rsplit("/", 1)[-1]
    if "anthropic." in m:
        m = m.rsplit("anthropic.", 1)[1]
    m = m.split("[", 1)[0]
    m = re.sub(r":\d+k$", "", m)
    match = _CLAUDE_VERSION_FIRST.fullmatch(m)
    if match is None:
        m = re.sub(r"-v\d+(?::\d+)?$", "", m)
        m = re.sub(r"-latest$", "", m)
        m = re.sub(r"-20\d{6}$", "", m)
        match = _CLAUDE_VERSION_NEW.fullmatch(m) or _CLAUDE_VERSION_OLD.fullmatch(m)
    if match is None:
        return None
    return int(match.group(1)), int(match.group(2) or 0)


# The default model ids live in the constants block at the top of this file
# (DEFAULT_MODEL and friends, DEFAULT_CLAUDE_MODELS).


@dataclass
class SubagentsConfig:
    """Sub-agents and background tasks inside a session (``agent.subagents``).

    See docs/agents.md. Every key hot-reloads except the three a runtime
    reads when it starts (``per_task_stop_affordance``,
    ``progress_summaries``, ``forward_subagent_text``), which apply to
    clients built after the change.
    """

    # Stop (the red button, Esc, /stop) ends only the orchestrator's turn and
    # spares background agents. Sent to the CLI as an initialize flag; with it
    # off, Stop asks before it would end background agents.
    per_task_stop_affordance: bool = True
    # A one-line, model-written status per running agent (agentProgressSummaries).
    # Costs a few small-model calls per agent.
    progress_summaries: bool = True
    # Stream foreground and nested sub-agents' text and thinking to Nerve
    # (background agents always stream everything).
    forward_subagent_text: bool = True
    # The UI flags a running agent with no activity for this long as quiet.
    quiet_after_minutes: int = 10
    # A member of the CLI's live background set that disappears without a
    # final frame becomes "lost" after this long.
    lost_grace_seconds: int = 30
    # A stop with no final frame after this long is flagged "stop not confirmed".
    stop_confirm_seconds: int = 10
    # Cap per stored or streamed tool payload (input or result) of a transcript item.
    transcript_item_max_bytes: int = 16384

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> SubagentsConfig:
        return cls(
            per_task_stop_affordance=d.get("per_task_stop_affordance", True),
            progress_summaries=d.get("progress_summaries", True),
            forward_subagent_text=d.get("forward_subagent_text", True),
            quiet_after_minutes=d.get("quiet_after_minutes", 10),
            lost_grace_seconds=d.get("lost_grace_seconds", 30),
            stop_confirm_seconds=d.get("stop_confirm_seconds", 10),
            transcript_item_max_bytes=d.get("transcript_item_max_bytes", 16384),
        )


# The agent runtimes a session can run on: ``agent.backend``,
# ``agent.cron_backend`` and a cron job's ``backend``.
AGENT_BACKENDS: tuple[str, ...] = ("claude", "codex", "antigravity")

#: The environment variable that names the launcher of the Claude CLI when no
#: settings layer names ``agent.cli_launcher``: a service unit can set it for
#: the machine without a line in a settings file.
CLI_LAUNCHER_ENV = "NERVE_AGENT_CLI_LAUNCHER"


@dataclass
class AgentConfig:
    # Agent backend for NEW sessions: "claude" (Claude Agent SDK),
    # "codex" (OpenAI Codex app-server; see CodexConfig) or "antigravity"
    # (Google Antigravity SDK; see AntigravityConfig). Existing
    # sessions are sticky — the backend they were created with is stored
    # in sessions.backend and always wins over this setting.
    backend: str = "claude"
    # Backend for NEW cron/hook sessions; empty → same as `backend`.
    # Wakeup turns fire on existing sessions and inherit their stored
    # backend — this only affects freshly minted cron/hook sessions.
    cron_backend: str = ""
    model: str = DEFAULT_MODEL
    cron_model: str = DEFAULT_CRON_MODEL
    title_model: str = DEFAULT_TITLE_MODEL  # Session title generation
    outcome_titles: bool = True  # Retitle a session from what its first answer did
    # Model-alias remapping for the Claude CLI subprocess: alias → model ID,
    # emitted as ANTHROPIC_DEFAULT_<ALIAS>_MODEL env vars so short aliases
    # ("opus" in Agent/Workflow tool calls, skill frontmatter, cron model
    # overrides) resolve to the mapped model. Supported aliases: opus,
    # sonnet, haiku, fable. Nerve defaults opus → DEFAULT_MODEL,
    # sonnet → DEFAULT_SONNET_MODEL, haiku → DEFAULT_FAST_MODEL and
    # fable → DEFAULT_FALLBACK_MODEL on non-Bedrock providers, so an alias
    # names the model Nerve lists whatever the CLI's own mapping is; the
    # CLI also uses the haiku model for its background calls. Entries here
    # merge over those defaults, and an empty value ("") unsets one (falls
    # back to the CLI's built-in mapping).
    model_aliases: dict[str, str] = field(default_factory=dict)
    # Claude models in the web composer's model menu (GET /api/models), in
    # this order (deduped). The configured `model` above is put first when
    # the list does not name it, so the menu always offers it.
    # Empty → the whole catalog when `model_discovery` below is on, else the
    # built-in list of the newest model of each tier (DEFAULT_CLAUDE_MODELS).
    # On Bedrock only the models named in config are offered (Bedrock IDs
    # are region-prefixed, so neither discovery nor the bare built-ins
    # resolve there).
    models: list[str] = field(default_factory=list)
    # Ask the Anthropic Models API (GET /v1/models) which models the
    # configured credentials' catalog endpoint advertises, and offer all of
    # them in the menu instead of the built-in list. Catalog membership is
    # not a serving guarantee: an advertised ID can still fail on send, and
    # discovery runs no serving probe (see `model_discovery_excluded_models`
    # to prune such entries). Best-effort: ignored when `models` above is
    # set explicitly, on Bedrock, without an API key, or when the API is
    # unreachable; the built-in list applies then.
    model_discovery: bool = False
    # Case-insensitive model-ID substrings pruned from the discovered catalog
    # before it reaches the picker (empty/whitespace patterns ignored). A
    # catalog advertising a model is not a serving guarantee — an advertised ID
    # can still fail on send, and discovery runs no probe — so this drops such
    # entries without a code change, and hot-reloads. Only discovered entries
    # are filtered; the configured default and an explicit `models` list are
    # authoritative, so naming a model in config overrides a pattern.
    model_discovery_excluded_models: list[str] = field(default_factory=list)
    # Agentic turns (model ↔ tool round-trips) one request may take before the
    # CLI stops it ("Reached maximum number of turns (N)"). A last-resort stop
    # for a looping agent, not a budget: real work passes 50 and 100 routinely.
    # 0 = no cap.
    max_turns: int = 1000
    max_concurrent: int = 32
    thinking: str = "max"       # max, high, medium, low, disabled, adaptive, or number (budget_tokens)
    effort: str = DEFAULT_EFFORT  # max, xhigh, high, medium, low
    # Effort for cron- and hook-sourced turns (sensing / triage work). These
    # fire far more often than interactive sessions and rarely need Opus-tier
    # deliberation, so they default lower than `effort` above to cut token
    # spend. Applied by the claude backend when source is "cron" or "hook";
    # interactive sources (web, telegram, wakeup) keep the full `effort`.
    cron_effort: str = "medium"  # max, xhigh, high, medium, low
    context_1m: bool = True     # Enable 1M context window beta
    # Substrings of model names for which the context-1m beta header must NOT
    # be sent (some subscriptions reject the beta for specific models — e.g.
    # claude-sonnet-4-6 returns 400 "long context beta not yet available for
    # this subscription"). Match is case-insensitive substring on the resolved
    # model name. Empty list = send beta for all models when context_1m=True.
    context_1m_excluded_models: list[str] = field(default_factory=list)
    # How full the context of a Claude session gets before the CLI compacts
    # the conversation (the CLI's auto-compact window), as written: `400k`,
    # `1M` or a number of tokens; at least 100000, and the CLI caps it at the
    # model's own window. Empty (the key left out, empty or `auto`) leaves it
    # to the CLI, which picks a window for the model: 400K on a model with a
    # 1M context in current CLI versions. A cron job's `context_window` and a
    # session's own pick come first (nerve/agent/context_window.py). Read
    # through `context_window_tokens` when a session's runtime is built.
    context_window: str = ""
    # Prompt-cache write TTL policy: "5m" (status quo — every write uses the
    # default 5-minute TTL), "1h" (always request the 1-hour TTL: writes cost
    # 2x base input instead of 1.25x but survive sparse turn cadences), or
    # "auto" (per session at client-build time — sparse-cadence sessions such
    # as persistent crons, wakeup loops and spaced conversations get 1h;
    # dense sessions stay on 5m). See nerve/agent/cache_policy.py.
    cache_ttl: str = "5m"
    # Substrings of model names that must never request the 1h cache TTL
    # (same matching semantics as context_1m_excluded_models).
    cache_ttl_excluded_models: list[str] = field(default_factory=list)
    # Keep the appended system prompt byte-identical across sessions of the
    # same workspace/source/tool set so Anthropic's exact-prefix prompt cache
    # can share it: the per-session parts (session id, pre-recalled memories)
    # are delivered in the block of a `context` note at the top of the first user
    # message instead of in the system prompt. With per-session bytes in the
    # prompt, every session start is a cache WRITE of the whole block (on a
    # fleet of ~800 cron sessions/day that was measured at ~$850/day) instead
    # of a cache READ. False restores the legacy shape (id + recall inline).
    static_system_prompt: bool = True
    # Hung-CLI detection: max idle time between SDK messages on a single
    # turn before the engine treats the subprocess as dead and falls into
    # the existing CLI-crash retry path.  Set to 0 to disable (legacy
    # behaviour: turns can hang forever).  900s comfortably covers a 10-min
    # Bash tool call plus SDK round-trips while still catching real hangs.
    # Silence while a question or plan decision waits for the person never
    # counts (the interaction timeout bounds that wait).
    cli_idle_timeout_seconds: int = 900
    # A turn gets the current time in the message that starts it. After a
    # tool call of a turn that has run this many minutes since that time or
    # since its last note, the Claude backend adds a note with the current
    # time and the minutes the turn has run (nerve.agent.turn_clock). Each
    # agent of the turn (the main loop, each sub-agent) gets at most one
    # note per interval. 0 turns the notes off. Read when a turn starts.
    time_note_minutes: int = 10
    # Upper bound on ONE stream-json message read from the CLI subprocess (the
    # Agent SDK's ``max_buffer_size``).  The SDK's own default is 1 MiB and a
    # line over it is fatal to the SDK's reader, i.e. it aborts the whole turn.
    # Image tool results are the routine offender: the Read tool ships the
    # base64 image TWICE per line (content block + ``tool_use_result``) and
    # re-encodes anything over 2000 px, so a 300 KB screenshot can become a
    # 1.3 MB line.  The CLI caps one image at 5 MiB of base64 (~10.5 MB per
    # line worst case); 64 MiB leaves headroom for document blocks.
    cli_max_message_bytes: int = 64 * 1024 * 1024
    # A program that starts the Claude CLI in Nerve's place (an absolute path;
    # empty = Nerve starts the CLI itself).  Nerve runs it with the CLI's
    # arguments and names the CLI in NERVE_AGENT_CLI_PATH; the program ends by
    # replacing itself with that CLI (``exec "$NERVE_AGENT_CLI_PATH" "$@"``),
    # so the CLI keeps the process ID and the pipes Nerve talks to.  It is the
    # place to put the agent's commands, which the CLI starts, apart from
    # Nerve itself: under a memory limit, a lower CPU priority or a process
    # group of their own (docs/config.md, "A launcher for the agent CLI").
    # When no settings layer names it, NERVE_AGENT_CLI_LAUNCHER does.  Read at
    # every start of a CLI.
    cli_launcher: str = ""
    # When True, background sub-agents (the Agent tool with run_in_background, or
    # background Bash) get the SAME auto-approved tool permissions as foreground
    # agents, via a PreToolUse hook that pre-approves all non-interactive tools.
    # Background tasks are detached and non-blocking, so the CLI never surfaces an
    # approval prompt for them — the can_use_tool callback is never invoked for
    # their nested Write/Edit/Bash calls, and the CLI denies them by default.
    # A PreToolUse hook DOES fire for those nested calls (it is a programmatic
    # callback, not a user prompt), so returning permissionDecision="allow" there
    # grants the permission. Set False to restore the CLI default (background
    # sub-agent writes denied; build/write agents must then run in foreground).
    background_agent_permissions: bool = True
    # Agent teams (CLAUDE_CODE_EXPERIMENTAL_AGENT_TEAMS). The CLI gates the
    # `SendMessage` tool behind this flag, and without it the Agent tool still
    # advertises SendMessage in its own description and in every spawn result
    # ("use SendMessage with to: '<id>' to continue this agent") — so the model
    # is told to resume sub-agents with a tool that does not exist, tries, and
    # fails. Enabling it makes SendMessage real: sub-agents become resumable
    # with their context intact, and teammates can message each other.
    # Nerve loads no settings files (setting_sources=[]), so the flag can only
    # reach the CLI through the env dict built in the claude backend.
    # Teammates are opt-in per turn — the model still has to spawn them — and
    # they cost a full context window each. Note the CLI cannot restore
    # in-process teammates on resume: a session whose client is recycled (idle
    # timeout, restart, crash retry) comes back without them, and the lead may
    # message teammates that no longer exist. Set False to restore the CLI
    # default (no SendMessage, no teams).
    agent_teams: bool = True
    # What the Claude CLI does when the model's safeguards stop a response.
    # It first continues once on the same model, with a note. When the
    # response is stopped again, True (the CLI's default) lets another model
    # answer for the rest of the session, where the CLI has one for the
    # session's model; the chat then shows a model change. False sets
    # CLAUDE_CODE_DISABLE_REFUSAL_FALLBACK for the CLI: no other model
    # answers, and the turn fails with the reason (a cron run ends as an
    # error). Like agent_teams, the flag reaches the CLI only through the
    # env dict built in the claude backend.
    refusal_fallback: bool = True
    prompt_rewrite: PromptRewriteConfig = field(default_factory=PromptRewriteConfig)
    # Sub-agents and background tasks inside a session (docs/agents.md).
    subagents: SubagentsConfig = field(default_factory=SubagentsConfig)

    @property
    def resolved_cron_backend(self) -> str:
        """Backend used for new cron/hook sessions."""
        return self.cron_backend or self.backend

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> AgentConfig:
        return cls(
            backend=str(d.get("backend", "claude")).strip().lower(),
            cron_backend=str(d.get("cron_backend") or "").strip().lower(),
            model=d.get("model", DEFAULT_MODEL),
            cron_model=d.get("cron_model", DEFAULT_CRON_MODEL),
            title_model=d.get("title_model", DEFAULT_TITLE_MODEL),
            outcome_titles=d.get("outcome_titles", True),
            model_aliases={
                str(k): str(v or "")
                for k, v in (d.get("model_aliases") or {}).items()
            },
            models=_str_list(d.get("models"), clean=True),
            model_discovery=d.get("model_discovery", False),
            model_discovery_excluded_models=_str_list(
                d.get("model_discovery_excluded_models")
            ),
            max_turns=d.get("max_turns", 1000),
            max_concurrent=d.get("max_concurrent", 32),
            thinking=str(d.get("thinking", "max")),
            effort=str(d.get("effort", DEFAULT_EFFORT)),
            cron_effort=str(d.get("cron_effort", "medium")),
            context_1m=d.get("context_1m", True),
            context_1m_excluded_models=_str_list(
                d.get("context_1m_excluded_models")
            ),
            # A value that is no size is logged here, once, and dropped.
            context_window=(
                str(d["context_window"]).strip()
                if lenient_context_window(
                    d.get("context_window"), "agent.context_window", logger,
                )
                else ""
            ),
            cache_ttl=str(d.get("cache_ttl", "5m")),
            cache_ttl_excluded_models=_str_list(
                d.get("cache_ttl_excluded_models")
            ),
            static_system_prompt=d.get("static_system_prompt", True),
            cli_idle_timeout_seconds=d.get("cli_idle_timeout_seconds", 900),
            time_note_minutes=d.get("time_note_minutes", 10),
            cli_max_message_bytes=int(
                d.get("cli_max_message_bytes", 64 * 1024 * 1024)
            ),
            # A blank value is unset: the environment's launcher then applies.
            cli_launcher=(
                _setting_str(d.get("cli_launcher"))
                or _setting_str(os.environ.get(CLI_LAUNCHER_ENV))
            ),
            background_agent_permissions=d.get("background_agent_permissions", True),
            agent_teams=d.get("agent_teams", True),
            refusal_fallback=d.get("refusal_fallback", True),
            prompt_rewrite=PromptRewriteConfig.from_dict(d.get("prompt_rewrite") or {}),
            subagents=SubagentsConfig.from_dict(d.get("subagents") or {}),
        )

    def context_window_tokens(self) -> int | None:
        """The configured context window in tokens; ``None`` when no size is
        configured."""
        return parse_context_window(self.context_window)

    def context_1m_enabled_for(self, model: str | None) -> bool:
        """Whether the context-1m beta applies to *model* (or the default
        model when None).  False if globally disabled or if the model name
        matches any entry in ``context_1m_excluded_models``."""
        if not self.context_1m:
            return False
        resolved = (model or self.model).lower()
        return not any(
            tok and tok.lower() in resolved for tok in self.context_1m_excluded_models
        )

    def is_model_discovery_excluded(self, model: str | None) -> bool:
        """Whether *model* is pruned from DISCOVERY results.

        Case-insensitive substring match against any non-empty entry in
        ``model_discovery_excluded_models``; empty/whitespace patterns are
        ignored (an empty pattern must never match everything). Only entries
        taken from discovery are checked — see
        :meth:`NerveConfig.selectable_claude_models`."""
        resolved = (model or "").lower()
        if not resolved:
            return False
        patterns = self.model_discovery_excluded_models
        # A non-list value (e.g. a YAML mapping) is invalid for this field and
        # carries no patterns — never iterate a dict's keys as exclusions.
        if not isinstance(patterns, list):
            return False
        for tok in patterns:
            pattern = str(tok or "").strip().lower()
            if pattern and pattern in resolved:
                return True
        return False


_DEFAULT_CHANNEL_SOURCE_SCHEDULE = "*/5 * * * *"


def _pattern_list(value: object, label: str) -> list[str]:
    """Coerce a ``source`` allow/deny value to a list of patterns.

    Stricter than the generic coercion, because these lists decide whose
    messages get recorded. The case that matters is a **mapping**:
    ``allow_conversations: {"*": false}`` survives the general coercion
    unchanged, and ``list()`` of it yields its *keys* — so a rule that reads
    like a disabled wildcard silently becomes one that grants everything.
    A mapping is discarded rather than salvaged.

    A bare scalar still wraps to a single pattern. That is how a ``${VAR}``
    env reference arrives, and dropping it would break the documented way to
    configure a list field from the environment.
    """
    if value is None:
        return []
    if isinstance(value, (dict, set)):
        logger.warning(
            "source.%s must be a list of patterns, got %s — discarding it. "
            "A mapping's keys would read as patterns, so a rule that looks "
            "switched off would grant them.",
            label, type(value).__name__,
        )
        return []
    if not isinstance(value, (list, tuple)):
        text = _strip_display_sigil(value)
        return [text] if text else []
    patterns: list[str] = []
    for entry in value:
        if isinstance(entry, (dict, list, tuple, set)):
            logger.warning(
                "source.%s: ignoring non-scalar entry %r", label, entry,
            )
            continue
        text = _strip_display_sigil(entry)
        if text:
            patterns.append(text)
    return patterns


def _strip_display_sigil(value: object) -> str:
    """Drop a leading ``#`` or ``@`` from a pattern.

    Chat UIs render a channel as ``#eng-backend`` and a person as ``@alice``,
    so that is what an operator copies — but the API names carry no sigil and
    matching is literal. Left alone, ``#eng-backend`` matches nothing, which
    on an allow list means an inbox that stays empty with no error to explain
    why.

    Unambiguous to strip: neither platform lets a channel, chat, or user name
    begin with ``#`` or ``@``. A ``@`` *inside* the value is untouched, so an
    email pattern like ``*@example.com`` still works.
    """
    text = str(value).strip()
    return text[1:].strip() if text[:1] in "#@" else text


_MIN_STORED_MESSAGES = 100


def _stored_message_target(value: object, default: int) -> int:
    """Coerce a ``source.max_stored_messages``, holding it above a floor.

    Zero is the case to catch: it reads like "no limit" and tells the trim to
    keep no rows, emptying the buffer before the drain reads it. A negative
    does the same, since SQLite reads a negative OFFSET as zero.
    """
    target = _lenient_int(value, default, label="source.max_stored_messages")
    if target >= _MIN_STORED_MESSAGES:
        return target
    logger.warning(
        "source.max_stored_messages is %r, which would trim the buffer to "
        "nothing before the drain reads it. Using %d instead.",
        value, _MIN_STORED_MESSAGES,
    )
    return _MIN_STORED_MESSAGES


def _channel_source_schedule(value: object) -> str:
    """Coerce a ``source.schedule``, falling back to the default.

    A channel source carries its own schedule, so an unusable value has
    no ``sync.<name>`` section to fall back to — it would leave the channel
    buffering with nothing ever draining it. Fall back loudly instead.
    """
    if value is None:
        return _DEFAULT_CHANNEL_SOURCE_SCHEDULE
    if not isinstance(value, str) or not value.strip():
        logger.warning(
            "source.schedule must be a non-empty crontab or interval "
            "string, got %r — falling back to %r. Left unset, the buffer "
            "would fill with nothing draining it.",
            value, _DEFAULT_CHANNEL_SOURCE_SCHEDULE,
        )
        return _DEFAULT_CHANNEL_SOURCE_SCHEDULE
    return value.strip()


@dataclass
class ChannelSourceConfig:
    """Which conversations feed the inbox, independent of live routing.

    A separate grant from the access rules, and evaluated independently of
    them. "May this person drive the agent?" and "may this room's traffic
    reach the agent's inbox?" are different questions. A message can qualify
    for the live route, the source route, both, or neither. Deriving one answer
    from the other would block watching a channel the agent takes no orders
    from, or widen command access to everything worth watching.

    Fail-closed twice over: off unless ``enabled``, and collecting nothing
    unless the allow list names something. An empty allow list here means
    "nothing", not "everything" — the opposite of the access gates, because
    this one is a standing grant to record other people's messages rather
    than a check that already ran a sender rule first.

    The fields are transport-neutral, but the YAML keys are not: each channel
    passes the ``subject`` its own users would recognise, so Slack reads
    ``allow_channels`` and Telegram reads ``allow_chats``. Sharing one noun
    was worse than it looks — on Telegram a "channel" is a specific entity
    type distinct from a group, so ``allow_channels`` there would name the
    wrong thing, and "conversations" named nothing anyone could act on.

    What actually matches is per transport and documented in ``config.md``;
    the short version is that a platform id always works, and a name works
    only where the platform, not the subject, controls it.

    ``gateway_grant`` is for a hosted channel only (``slack.mode: hosted``).
    There the gateway sends an observation only for a conversation that the
    agent's channel policy observes, so that policy is already a written
    grant. With the switch on, an empty allow list collects every
    observation the gateway sends; a non-empty allow list still narrows it,
    and the deny lists still apply. Anywhere else the switch is ignored.

    ``schedule`` is the drain cadence, not a poll: the messages are already
    in the buffer by the time it fires.
    """

    enabled: bool = False
    allow_conversations: list[str] = field(default_factory=list)
    deny_conversations: list[str] = field(default_factory=list)
    allow_senders: list[str] = field(default_factory=list)
    deny_senders: list[str] = field(default_factory=list)
    schedule: str = _DEFAULT_CHANNEL_SOURCE_SCHEDULE
    batch_size: int = 50
    # Off by default: most chat messages are shorter than the runner's
    # 800-char condense threshold, so this would build an LLM client that
    # never gets used.
    condense: bool = False
    # Trim target per transport, checked every 100 writes. One budget for all
    # of a transport's watched conversations, not one each.
    max_stored_messages: int = 10_000
    # Whether a message accepted for live routing is also collected.
    # Off by default. Turn it on only when source consumers should receive the
    # same message later, such as when the source is an archive or digest.
    include_handled_messages: bool = False
    # Hosted channels only: the gateway's observation grant counts as the
    # local one. See the class docstring.
    gateway_grant: bool = False

    @property
    def collects(self) -> bool:
        """Whether this grant can ever approve a message."""
        return self.enabled and (bool(self.allow_conversations) or self.gateway_grant)

    def outside_hosted_mode(self, subject: str) -> ChannelSourceConfig:
        """This grant for a channel that takes no events from a gateway.

        ``gateway_grant`` stands for a gateway's grant, so it is dropped here,
        with a warning. ``subject`` names the YAML keys, as in ``from_dict``.
        """
        if not self.gateway_grant:
            return self
        logger.warning(
            "source.gateway_grant applies only to a channel in hosted mode "
            "(slack.mode: hosted); ignored, so source.allow_%s alone decides "
            "what is collected%s.",
            subject, "" if self.allow_conversations else ", and it names nothing",
        )
        return replace(self, gateway_grant=False)

    @classmethod
    @_coerced
    def from_dict(
        cls, d: dict, *, subject: str = "conversations",
    ) -> ChannelSourceConfig:
        """Parse a ``<channel>.source`` block.

        ``subject`` is the noun this transport calls the thing being watched
        — ``"channels"`` for Slack, ``"chats"`` for Telegram — and names both
        the YAML keys and every warning, so an operator is told about the key
        they actually wrote. ``gateway_grant`` is read as written; a channel
        that is not hosted drops it through ``outside_hosted_mode``.
        """
        enabled = _as_bool(
            d.get("enabled", False), False, label="source.enabled",
        )
        allow_key, deny_key = f"allow_{subject}", f"deny_{subject}"
        allow = _pattern_list(d.get(allow_key), allow_key)
        gateway_grant = _as_bool(
            d.get("gateway_grant", False), False, label="source.gateway_grant",
        )
        if enabled and not allow and not gateway_grant:
            logger.warning(
                "source.enabled is set but source.%s names nothing usable — "
                "nothing will be collected. List the %s to watch; an empty "
                "list is not a wildcard here.",
                allow_key, subject,
            )
        return cls(
            enabled=enabled,
            allow_conversations=allow,
            deny_conversations=_pattern_list(d.get(deny_key), deny_key),
            allow_senders=_pattern_list(d.get("allow_senders"), "allow_senders"),
            deny_senders=_pattern_list(d.get("deny_senders"), "deny_senders"),
            schedule=_channel_source_schedule(d.get("schedule")),
            batch_size=d.get("batch_size", 50),
            condense=_as_bool(
                d.get("condense", False), False, label="source.condense",
            ),
            max_stored_messages=_stored_message_target(
                d.get("max_stored_messages"), 10_000,
            ),
            include_handled_messages=_as_bool(
                d.get("include_handled_messages", False), False,
                label="source.include_handled_messages",
            ),
            gateway_grant=gateway_grant,
        )


@dataclass
class TelegramConfig:
    enabled: bool = True
    bot_token: str = ""
    allowed_users: list[int] = field(default_factory=list)
    stream_mode: str = "partial"
    # DM authorization policy:
    #   "pairing" (default) — unknown users may pair with a one-time code
    #                         (`nerve pair`); everyone else is rejected.
    #   "open"              — anyone can talk to the bot. Dangerous: full
    #                         agent access for any Telegram user. A warning
    #                         is logged at startup.
    dm_policy: str = "pairing"
    # On (the default), a Telegram *reply* is routed to the session that
    # produced the replied-to message (and that session becomes active); a
    # reply that can't be tied to a live session is refused with a hint rather
    # than delivered to the active session. `/new <message>` is the escape
    # hatch: it starts a fresh session with that message, reply or not. False
    # restores the old behaviour: a reply is context-only — it quotes the
    # replied-to message and lands in the active session, like a plain message.
    reply_routes_to_origin_session: bool = True
    # On (the default), a file the user sends — a photo, a document of any
    # type, a voice message, audio, a video, a video note or a GIF, on the
    # message itself or on the message it replies to — is saved in the
    # session's upload directory (<workspace>/.uploads/<session id>/), and
    # the turn names the saved path, so the agent can open the file with its
    # tools. False writes nothing to disk: the turn names the attachment and
    # carries only what is read inline (photos, images, PDFs, text, ZIPs).
    save_attachments: bool = True
    # Chats whose traffic feeds the inbox — see ChannelSourceConfig.
    source: ChannelSourceConfig = field(default_factory=ChannelSourceConfig)

    @classmethod
    @_coerced
    def from_dict(cls, d: dict, locked: bool = False) -> TelegramConfig:
        dm_policy = d.get("dm_policy", "pairing")
        if dm_policy not in ("pairing", "open"):
            logger.warning(
                "telegram.dm_policy %r is not one of ('pairing', 'open') — "
                "falling back to 'pairing'",
                dm_policy,
            )
            dm_policy = "pairing"
        # Whether a given box answers Telegram DMs is a per-machine decision, so
        # `nerve init` writes this key to the machine-local config.yaml. Lockdown
        # drops that layer, which would leave the declared default — on —
        # deciding for it: a box where Telegram was switched off would start
        # serving DMs, with full agent access, the moment the shared settings
        # carried a token this machine's environment can resolve.
        #
        # So the fallback direction is chosen by lockdown, and parsed here rather
        # than left to @_coerced. The decorator falls back to the *declared*
        # default, which is True, so `enabled: ${TG_ON:-nope}` — an env-reference
        # spelling this file's own docs recommend for per-box fleet config — would
        # turn the bot on everywhere one bad value reached. Deliberately still
        # lenient rather than fatal: an unreadable value in one section must not
        # stop the daemon booting, and off is the safe end of the guess.
        enabled = (
            _as_bool(d["enabled"], not locked, label="TelegramConfig.enabled")
            if "enabled" in d
            else not locked
        )
        return cls(
            enabled=enabled,
            bot_token=d.get("bot_token", ""),
            # Deliberately uncast. The declared list[int] is converted after
            # construction, which logs an unconvertible entry and keeps it
            # verbatim; casting here raises instead, so one bad value in a
            # section that may not even be enabled would stop the daemon
            # booting. It also stopped a bare string being read character by
            # character — "123" became the three user IDs 1, 2 and 3.
            allowed_users=d.get("allowed_users") or [],
            stream_mode=d.get("stream_mode", "partial"),
            dm_policy=dm_policy,
            reply_routes_to_origin_session=d.get(
                "reply_routes_to_origin_session", True,
            ),
            save_attachments=d.get("save_attachments", True),
            source=ChannelSourceConfig.from_dict(
                d.get("source", {}), subject="chats",
            ).outside_hosted_mode("chats"),
        )


# Every `/nerve` subcommand, and the set enabled when the operator says
# nothing. Kept here rather than in the channel so config validation can
# name them without importing the transport.
SLACK_ALL_COMMANDS: tuple[str, ...] = (
    "sessions", "new", "stop", "star", "unstar", "reply", "doctor", "restart",
)
# `sessions` is absent on purpose: it reaches every interactive session in the
# instance, and Slack has no ownership model yet to narrow that list. Replies
# are safe by default because notification lookup is delivery-target scoped.
SLACK_DEFAULT_COMMANDS: tuple[str, ...] = (
    "new", "stop", "star", "unstar", "reply",
)
# Subcommands that act on the host rather than on the conversation they were
# typed in, and are refused in a shared channel however the allow lists read.
# Enabling one is a decision about this instance; letting any member of a
# shared channel invoke it is a second decision, and `commands` — one flat
# list — cannot express the difference.
#
# The rest stay channel-usable because they cannot reach past the conversation:
# `stop`, `star` and `unstar` choose among that channel's own thread sessions,
# and `reply` answers a question already delivered there, which is the whole
# point of `notifications.slack_channel_id`. `sessions` and `new` are refused
# in a channel as well, for the unrelated reason that a slash payload carries
# no thread to bind a session to — see ``_THREADED_CHANNEL_REFUSAL``.
SLACK_HOST_COMMANDS: tuple[str, ...] = ("doctor", "restart")
# How Slack traffic reaches this process: its own Socket Mode connection, or
# streams from a shared channel gateway.
SLACK_MODES: tuple[str, ...] = ("socket", "hosted")


def _slack_commands(raw: object) -> list[str] | None:
    """Normalize ``slack.commands``.

    Absence keeps the defaults, an empty list disables commands, and a sole
    ``all`` or ``*`` enables every command. Unknown names are warned and dropped.
    """
    if raw is None:
        return None
    if isinstance(raw, str):
        raw = [raw]
    if not isinstance(raw, (list, tuple)):
        logger.warning(
            "slack.commands must be a list — ignoring %r and keeping the "
            "default set", raw,
        )
        return None

    names = [str(v).strip().lstrip("/").lower() for v in raw if str(v).strip()]
    if names == ["all"] or names == ["*"]:
        return list(SLACK_ALL_COMMANDS)

    kept, unknown = [], []
    for name in names:
        (kept if name in SLACK_ALL_COMMANDS else unknown).append(name)
    if unknown:
        logger.warning(
            "slack.commands has no such subcommand(s): %s — known ones are %s",
            ", ".join(sorted(set(unknown))), ", ".join(SLACK_ALL_COMMANDS),
        )
    return kept


@dataclass
class SlackConfig:
    """Slack transport and access settings.

    Direct messages require explicit opt-in. Sender and channel patterns match
    Slack IDs or resolved names using :mod:`nerve.channels.access` semantics.
    In hosted mode the tokens and access lists are unused; the source grant
    still decides what reaches the inbox.
    """

    # Off until the workspace is set up. Slack reaches an installation that
    # never asked for it, so an absent or credential-less section resolves to
    # disabled and `nerve doctor` stays quiet about a channel nobody uses.
    enabled: bool = False
    bot_token: str = ""      # xoxb-… — Web API calls
    app_token: str = ""      # xapp-… — Socket Mode connection
    allow_users: list[str] = field(default_factory=list)
    deny_users: list[str] = field(default_factory=list)
    # Direct messages are a distinct conversation kind, not a channel name.
    # Keep them opt-in even when a sender allow-list grants access elsewhere.
    allow_direct_messages: bool = False
    allow_channels: list[str] = field(default_factory=list)
    deny_channels: list[str] = field(default_factory=list)
    # Whether an agent may post to a conversation it names, unprompted
    # (send_channel_message). Off by default and separate from the read
    # grant: allow_channels is set by nearly every Slack deployment for
    # inbound access, so deriving writes from it alone would hand every
    # cron run a megaphone into those channels on upgrade. Turning this on
    # never widens where writes may go — allow_channels still bounds that.
    allow_outbound: bool = False
    stream_mode: str = "partial"
    # The reactions that mark a message being answered and a completed turn,
    # as Slack short names (a workspace's custom emoji works too). An empty
    # string turns that reaction off.
    typing_reaction: str = "eyes"
    done_reaction: str = "white_check_mark"
    # None keeps safe defaults; [] disables commands. Host-wide and
    # cross-channel commands are opt-in. See SLACK_*_COMMANDS.
    commands: list[str] | None = None
    # Channels whose traffic feeds the inbox. Its own grant, not derived
    # from allow_channels — see ChannelSourceConfig.
    source: ChannelSourceConfig = field(default_factory=ChannelSourceConfig)
    # "socket": this process holds the tokens and a Socket Mode connection.
    # "hosted": a shared channel gateway holds them and streams events here
    # (see HostedChannelsConfig). The access lists above apply to socket
    # mode only; in hosted mode the gateway admits each event.
    mode: str = "socket"

    @classmethod
    @_coerced
    def from_dict(cls, d: dict, locked: bool = False) -> SlackConfig:
        stream_mode = d.get("stream_mode", "partial")
        if stream_mode not in ("partial", "full"):
            logger.warning(
                "slack.stream_mode %r is not one of ('partial', 'full') — "
                "falling back to 'partial'",
                stream_mode,
            )
            stream_mode = "partial"
        mode = str(d.get("mode") or "socket").strip().lower()
        if mode not in SLACK_MODES:
            logger.warning(
                "slack.mode %r is not one of %s; falling back to 'socket'",
                mode, SLACK_MODES,
            )
            mode = "socket"
        bot_token = d.get("bot_token", "")
        app_token = d.get("app_token", "")
        # Explicit `enabled` wins. Otherwise hosted mode enables Slack, since
        # naming the mode is an explicit opt-in that needs no token. In socket
        # mode both tokens enable it, except under lockdown where the
        # machine-local opt-in is unavailable. Invalid boolean values fail
        # closed.
        enabled = (
            _as_bool(d["enabled"], False, label="SlackConfig.enabled")
            if "enabled" in d
            else mode == "hosted" or (bool(bot_token and app_token) and not locked)
        )
        source = ChannelSourceConfig.from_dict(d.get("source", {}), subject="channels")
        if mode != "hosted":
            source = source.outside_hosted_mode("channels")
        return cls(
            mode=mode,
            enabled=enabled,
            bot_token=bot_token,
            app_token=app_token,
            allow_users=d.get("allow_users") or [],
            deny_users=d.get("deny_users") or [],
            allow_direct_messages=d.get("allow_direct_messages", False),
            allow_channels=d.get("allow_channels") or [],
            deny_channels=d.get("deny_channels") or [],
            allow_outbound=_as_bool(
                d.get("allow_outbound", False), False,
                label="SlackConfig.allow_outbound",
            ),
            stream_mode=stream_mode,
            typing_reaction=_status_reaction(d, "typing_reaction", "eyes"),
            done_reaction=_status_reaction(d, "done_reaction", "white_check_mark"),
            commands=_slack_commands(d.get("commands")),
            source=source,
        )


def _status_reaction(d: dict, key: str, default: str) -> str:
    """A Slack status reaction setting as a short name; ``""`` turns it off.

    A missing key keeps *default*. ``null``, ``false`` and an empty string
    turn the reaction off. Colons around the name are dropped, so
    ``:name:`` and ``name`` are the same setting.
    """
    if key not in d:
        return default
    value = d[key]
    if value is None or value is False:
        return ""
    if not isinstance(value, str):
        logger.warning(
            "slack.%s %r is not a string — falling back to %r", key, value, default,
        )
        return default
    return value.strip().strip(":").strip()


@dataclass
class TranscriptionConfig:
    """Local speech-to-text for voice messages (see nerve.transcription).

    On by default and never asked about: when the Telegram bot starts, the
    model recommended for this host is installed in the background, or
    skipped when none fits. Nothing is sent off the machine. Machine-local,
    as the model is installed on this box.
    """

    # False: no model is installed and voice messages stay files.
    enabled: bool = True
    # A faster-whisper model offered by nerve.transcription.MODELS; "" is
    # the one recommended for this host.
    model: str = ""
    # An ISO 639-1 code such as "ru" to skip language detection; "" detects.
    language: str = ""
    # A transcription that runs longer is stopped and the file goes on alone.
    timeout_seconds: int = 300

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> TranscriptionConfig:
        return cls(
            enabled=d.get("enabled", True),
            model=d.get("model") or "",
            language=d.get("language") or "",
            timeout_seconds=d.get("timeout_seconds", 300),
        )


@dataclass
class EmailConfig:
    """The email channel: mail that members of the agent send to its address.

    Hosted mode only. The channel gateway delivers each member mail as an
    event that starts or continues a session, and Nerve posts no answer: the
    agent answers with a tool. The platform decides which mail reaches the
    agent; ``enabled`` decides only whether Nerve takes it. The channel
    exists when the ``channels.hosted`` settings are usable at startup, and
    ``enabled`` is read for each event, so a reload switches it on or off.
    Without usable ``channels.hosted`` settings, Nerve logs a warning and
    registers no email channel. See docs/config.md "Email".
    """

    enabled: bool = False

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> EmailConfig:
        return cls(enabled=d.get("enabled", False))


@dataclass
class TelegramSyncConfig:
    enabled: bool = True
    api_id: int = 0
    api_hash: str = ""
    monitored_folders: list[str] = field(default_factory=list)
    exclude_chats: list[int] = field(default_factory=list)
    schedule: str = "*/5 * * * *"
    processor: str = "agent"
    batch_size: int = 50
    prompt_hint: str = ""
    model: str = ""
    condense: bool = False

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> TelegramSyncConfig:
        return cls(
            enabled=d.get("enabled", True),
            api_id=d.get("api_id", 0),
            api_hash=d.get("api_hash", ""),
            monitored_folders=d.get("monitored_folders", []),
            exclude_chats=d.get("exclude_chats", []),
            schedule=d.get("schedule", "*/5 * * * *"),
            processor=d.get("processor", "agent"),
            batch_size=d.get("batch_size", 50),
            prompt_hint=d.get("prompt_hint", ""),
            model=d.get("model", ""),
            condense=d.get("condense", False),
        )


@dataclass
class GmailSyncConfig:
    enabled: bool = True
    accounts: list[str] = field(default_factory=list)
    schedule: str = "*/15 * * * *"
    keyring_password: str = ""
    processor: str = "agent"
    batch_size: int = 20  # Lower default — each message needs a separate get call
    prompt_hint: str = ""
    model: str = ""
    condense: bool = False
    condense_prompt: str = ""  # Custom prompt for LLM condensation (overrides default)

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> GmailSyncConfig:
        return cls(
            enabled=d.get("enabled", True),
            accounts=d.get("accounts", []),
            schedule=d.get("schedule", "*/15 * * * *"),
            keyring_password=d.get("keyring_password", ""),
            processor=d.get("processor", "agent"),
            batch_size=d.get("batch_size", 20),
            prompt_hint=d.get("prompt_hint", ""),
            model=d.get("model", ""),
            condense=d.get("condense", False),
            condense_prompt=d.get("condense_prompt", ""),
        )


@dataclass
class ImapMatchConfig:
    """Which IMAP messages are singled out for the optional image pass.

    Both lists are case-insensitive substrings and both default to empty, so
    an unconfigured source never singles anything out and stays a plain
    mailbox reader.
    """

    # Matched against the decoded From: header.
    sender_contains: list[str] = field(default_factory=list)
    # Matched against an inline image's Content-ID / filename. A hit also
    # picks that image over the merely largest one.
    attachment_contains: list[str] = field(default_factory=list)
    # Drop everything that did not match, turning the mailbox into a
    # single-purpose notifier instead of a second inbox.
    only_matched: bool = False

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> ImapMatchConfig:
        return cls(
            sender_contains=d.get("sender_contains", []),
            attachment_contains=d.get("attachment_contains", []),
            only_matched=d.get("only_matched", False),
        )


@dataclass
class ImapVisionConfig:
    """Multimodal pass over an inline image in matched messages.

    For mail whose payload is only legible in an image — a scan, a photo, a
    rendered document — the model reads it at ingest time so downstream
    consumers get plain text.

    ``prompt`` and ``answer_key`` are a matched pair: the prompt tells the
    model which label to emit, and the parser reads the line after exactly
    that label. Changing one without the other silently yields
    ``unknown_answer`` every time, so they live together here. Leave
    ``answer_key`` empty to take the first non-empty line of the answer.

    Wording templates accept ``{label} {answer} {vision} {subject} {sender}
    {date} {body}``; ``{answer}`` is the parsed line and ``{vision}`` the full
    model reply.
    """

    enabled: bool = False
    # Defaults to memory.fast_model when left empty.
    model: str = ""
    prompt: str = ""
    answer_key: str = ""
    unknown_answer: str = "unreadable"
    summary: str = "[{label}] {answer}"
    summary_unknown: str = "[{label}] {subject}"
    content: str = (
        "{vision}\n\n"
        "Subject: {subject}\n"
        "From: {sender}\n"
        "Date: {date}"
    )
    content_unknown: str = (
        "The image could not be read (missing or unreadable).\n\n"
        "Subject: {subject}\n"
        "From: {sender}\n"
        "Date: {date}"
    )

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> ImapVisionConfig:
        base = cls()
        return cls(
            enabled=d.get("enabled", base.enabled),
            model=str(d.get("model", base.model)),
            prompt=str(d.get("prompt", base.prompt)),
            answer_key=str(d.get("answer_key", base.answer_key)),
            unknown_answer=str(d.get("unknown_answer", base.unknown_answer)),
            summary=str(d.get("summary", base.summary)),
            summary_unknown=str(d.get("summary_unknown", base.summary_unknown)),
            content=str(d.get("content", base.content)),
            content_unknown=str(d.get("content_unknown", base.content_unknown)),
        )


@dataclass
class ImapAccountConfig:
    """One IMAP mailbox. The password lives in config.local.yaml under
    ``sync.imap.passwords[<username>]``, never here."""
    host: str
    username: str
    label: str
    port: int = 993
    mailbox: str = "INBOX"

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> ImapAccountConfig:
        # No key is required here: a half-written account entry must not stop
        # the daemon from starting. The registry skips an account whose host
        # or username is empty, the same way it skips one with no password.
        username = str(d.get("username", ""))
        return cls(
            host=str(d.get("host", "")),
            username=username,
            label=str(d.get("label") or username.split("@")[0]),
            port=d.get("port", 993),
            mailbox=str(d.get("mailbox", "INBOX")),
        )


@dataclass
class ImapSyncConfig:
    enabled: bool = False
    accounts: list[ImapAccountConfig] = field(default_factory=list)
    passwords: dict[str, str] = field(default_factory=dict)
    schedule: str = "*/30 * * * *"
    batch_size: int = 20
    initial_lookback_days: int = 1
    condense: bool = False
    condense_prompt: str = ""
    match: ImapMatchConfig = field(default_factory=ImapMatchConfig)
    vision: ImapVisionConfig = field(default_factory=ImapVisionConfig)

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> ImapSyncConfig:
        return cls(
            enabled=d.get("enabled", False),
            accounts=[ImapAccountConfig.from_dict(a) for a in d.get("accounts", [])],
            passwords=dict(d.get("passwords", {})),
            schedule=str(d.get("schedule", "*/30 * * * *")),
            batch_size=d.get("batch_size", 20),
            initial_lookback_days=d.get("initial_lookback_days", 1),
            condense=d.get("condense", False),
            condense_prompt=str(d.get("condense_prompt", "")),
            match=ImapMatchConfig.from_dict(d.get("match", {})),
            vision=ImapVisionConfig.from_dict(d.get("vision", {})),
        )


# How GitHub notifications reach the inbox: this process polls GitHub with the
# gh CLI, or a shared channel gateway polls it and streams the records here.
GITHUB_SYNC_MODES: tuple[str, ...] = ("poll", "hosted")

# Which notification threads the GitHub source lists: those the account takes
# part in, or its whole GitHub inbox (see GitHubSyncConfig.inbox).
GITHUB_INBOX_MODES: tuple[str, ...] = ("participating", "all")


@dataclass
class GitHubSyncConfig:
    enabled: bool = True
    schedule: str = "*/15 * * * *"
    processor: str = "agent"
    batch_size: int = 30
    prompt_hint: str = ""
    model: str = ""
    condense: bool = False
    # Inbox guardrails — limit which repos reach the inbox (matched on the
    # notification's repo full_name, e.g. "ClickHouse/nerve"). Both support
    # case-insensitive globs. allow_repos is an allowlist (empty = all repos
    # pass); deny_repos is a denylist and takes precedence over allow_repos.
    allow_repos: list[str] = field(default_factory=list)
    deny_repos: list[str] = field(default_factory=list)
    # Actor guardrails — limit which GitHub logins can land a notification in
    # the inbox, matched on the "actors" metadata key (every login involved in
    # the notification: issue/PR author, assignees, comment & review authors).
    # Same semantics as allow_repos/deny_repos — case-insensitive globs, deny
    # wins, and a non-empty allow_actors is fail-closed (a notification with no
    # matching actor is dropped before it reaches the inbox). Empty = all pass.
    allow_actors: list[str] = field(default_factory=list)
    deny_actors: list[str] = field(default_factory=list)
    # Reason guardrails — limit which GitHub notification "reason" values reach
    # the inbox, matched on the "reason" metadata key (GitHub's own reason:
    # mention, author, review_requested, assign, team_mention, comment,
    # subscribed, ci_activity, state_change, ...). Same semantics — case-
    # insensitive globs, deny wins, non-empty allow is fail-closed. Denying
    # "comment"/"subscribed" drops follow-up churn on threads you merely
    # commented on or watch, while keeping mentions, review requests and
    # activity on your own PRs/issues. Empty = all reasons pass.
    allow_reasons: list[str] = field(default_factory=list)
    deny_reasons: list[str] = field(default_factory=list)
    # CI guardrail — drop workflow-run notifications for branches that aren't
    # yours, matched on the "ci_branch" metadata key (the branch parsed out of
    # a CheckSuite title; "" for every other notification). Denying
    # "main"/"master" keeps CI failures on your own PR branches while dropping
    # upstream-sync and scheduled runs on the default branch. deny only — an
    # allow list is fail-closed and would drop every non-CI notification, since
    # their ci_branch is empty.
    deny_ci_branches: list[str] = field(default_factory=list)
    # Command run when the guardrail drops records — an argv list, never a
    # shell string (a bare string is one program path). Entries are passed as
    # they are: nothing is stripped or dropped, so argument positions hold. It
    # gets one JSON object per dropped record on stdin, so an operator can act
    # on a drop the agent never sees: log it, or acknowledge the person whose
    # message was dropped. Best effort; empty = off. See
    # SourceRunner._run_drop_hook.
    drop_hook: list[str] = field(default_factory=list)
    # "poll": this process fetches notifications with the gh CLI.
    # "hosted": a shared channel gateway polls GitHub, applies the guardrails
    # above before it stores anything, and streams the records over the
    # hosted channel streams (see HostedChannelsConfig). Restart-only.
    mode: str = "poll"
    # Hosted mode only: ask the gateway to also watch the agent's own open
    # pull requests and deliver a record when one changes (state, head
    # commit, review, CI, or a comment).
    pr_watch: bool = True
    # Hosted mode only: tell the gateway that Nerve takes one record for each
    # comment, review and description of a thread (github_thread_item), where
    # the gateway offers them. false keeps the one record per thread. Follows
    # a reload.
    thread_items: bool = True
    # Which notification threads are listed, in both modes.
    # "participating": only the threads the account takes part in (GitHub's
    # participating=true), such as mentions, assignments and review requests.
    # "all": the account's whole GitHub inbox as its watch settings produce
    # it, adding "subscribed" threads of watched repositories (new issues and
    # PRs) and "ci_activity" for its own workflow runs; pick within it with
    # the reason guardrails above. An unknown value
    # refuses to load. Follows a reload.
    inbox: str = "participating"

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> GitHubSyncConfig:
        mode = str(d.get("mode") or "poll").strip().lower()
        if mode not in GITHUB_SYNC_MODES:
            logger.warning(
                "sync.github.mode %r is not one of %s; falling back to 'poll'",
                mode, GITHUB_SYNC_MODES,
            )
            mode = "poll"
        inbox = _setting_str(d.get("inbox"), "participating").lower()
        if inbox not in GITHUB_INBOX_MODES:
            raise ValueError(
                f"sync.github.inbox must be one of {GITHUB_INBOX_MODES}, got {inbox!r}"
            )
        return cls(
            mode=mode,
            pr_watch=d.get("pr_watch", True),
            thread_items=d.get("thread_items", True),
            inbox=inbox,
            enabled=d.get("enabled", True),
            schedule=d.get("schedule", "*/15 * * * *"),
            processor=d.get("processor", "agent"),
            batch_size=d.get("batch_size", 30),
            prompt_hint=d.get("prompt_hint", ""),
            model=d.get("model", ""),
            condense=d.get("condense", False),
            allow_repos=d.get("allow_repos", []),
            deny_repos=d.get("deny_repos", []),
            allow_actors=d.get("allow_actors", []),
            deny_actors=d.get("deny_actors", []),
            allow_reasons=d.get("allow_reasons", []),
            deny_reasons=d.get("deny_reasons", []),
            deny_ci_branches=d.get("deny_ci_branches", []),
            drop_hook=_str_list(d.get("drop_hook") or []),
        )


@dataclass
class GitHubEventsSyncConfig:
    """Config for GitHub Events source (user's own activity feed)."""
    enabled: bool = False
    schedule: str = "*/15 * * * *"
    repos: list[str] = field(default_factory=list)  # empty = all repos
    username: str = ""  # auto-detect from gh auth if empty
    batch_size: int = 50
    condense: bool = False
    processor: str = "agent"
    prompt_hint: str = ""
    model: str = ""

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> GitHubEventsSyncConfig:
        return cls(
            enabled=d.get("enabled", False),
            schedule=d.get("schedule", "*/15 * * * *"),
            repos=d.get("repos", []),
            username=d.get("username", ""),
            batch_size=d.get("batch_size", 50),
            condense=d.get("condense", False),
            processor=d.get("processor", "agent"),
            prompt_hint=d.get("prompt_hint", ""),
            model=d.get("model", ""),
        )


# What the GitHub Repos source can report from a repository (see
# GitHubReposSyncConfig.types), and what it reports when nothing is said.
GITHUB_REPOS_TYPES: tuple[str, ...] = ("pull_request", "issue", "release", "commit")
GITHUB_REPOS_DEFAULT_TYPES: tuple[str, ...] = ("pull_request", "issue")
# The most repositories the source follows; the channel gateway's bound too.
GITHUB_REPOS_MAX_REPOS = 50
# The most branches of one repository whose commits the source follows, and
# the most bytes that a repository's name and a branch's name have together
# (the id of a commit record names both). The channel gateway's bounds too.
GITHUB_REPOS_MAX_BRANCHES = 8
GITHUB_REPOS_MAX_BRANCH_KEY_BYTES = 194
# A branch whose commits the source can follow: a letter or a digit, then up
# to 120 letters, digits, "_", ".", "/" and "-". It is the branch's name and
# not a ref, so it does not start with "refs/": the source asks GitHub for
# refs/heads/<branch>. The channel gateway checks the same.
_GITHUB_BRANCH_NAME_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_./-]{0,120}")
_GITHUB_REF_PREFIX = "refs/"
# A repository as GitHub names it: an owner of 1 to 39 letters, digits and
# hyphens that starts with a letter or a digit, then a name of 1 to 100
# letters, digits, ".", "_" and "-". The channel gateway checks the same.
_GITHUB_REPO_NAME_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9-]{0,38}/[A-Za-z0-9_.-]{1,100}")


def github_repos_branch_ok(repo: str, branch: str) -> bool:
    """Whether the GitHub Repos source can follow the commits of *branch* of *repo*.

    The name has the shape of :data:`_GITHUB_BRANCH_NAME_RE`, no ``..`` and no
    ``.lock`` at its end, and with the repository's name it stays within
    :data:`GITHUB_REPOS_MAX_BRANCH_KEY_BYTES`. A name that starts with
    ``refs/`` is refused: a branch is named without its ref prefix, so that
    ``main`` and ``refs/heads/main`` cannot both be followed.
    """
    return (
        _GITHUB_BRANCH_NAME_RE.fullmatch(branch) is not None
        and ".." not in branch
        and not branch.endswith(".lock")
        and not branch.startswith(_GITHUB_REF_PREFIX)
        and len(repo.encode()) + len(branch.encode()) <= GITHUB_REPOS_MAX_BRANCH_KEY_BYTES
    )


def _switched_on(value: object) -> bool:
    """An ``enabled`` value as the scalar coercion reads it, without its warning."""
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    return isinstance(value, str) and value.strip().lower() in TRUTHY


def _github_repos_names(value: object, *, enabled: bool) -> list[str]:
    """``sync.github_repos.repos``: ``owner/repo`` names, each once.

    Entries are stripped and blank ones dropped. A single value is one entry,
    as for any list setting. While the watch is on (*enabled*), a name that
    GitHub would not take ("." and ".." included), the same repository twice
    (GitHub's names ignore case), or more than :data:`GITHUB_REPOS_MAX_REPOS`
    repositories refuses to load. While it is off, those are logged in one
    warning and the entries are kept as written: the earlier source took any
    value, and a watch that is off must not stop a config that held one from
    loading. Switching it on then refuses the config until they are fixed.
    """
    if value is None:
        return []
    names: list[str] = []
    seen: set[str] = set()
    unnamed: list[str] = []
    twice: list[str] = []
    for entry in value if isinstance(value, (list, tuple)) else [value]:
        name = "" if entry is None else str(entry).strip()
        if not name:
            continue
        if (
            not _GITHUB_REPO_NAME_RE.fullmatch(name)
            or name.split("/", 1)[1] in (".", "..")
        ):
            if enabled:
                raise ValueError(
                    "sync.github_repos.repos entries must be owner/repo names as GitHub "
                    f"writes them, got {name!r}"
                )
            unnamed.append(name)
        elif name.lower() in seen:
            if enabled:
                raise ValueError(f"sync.github_repos.repos names {name!r} twice")
            twice.append(name)
        seen.add(name.lower())
        names.append(name)
    too_many = len(names) > GITHUB_REPOS_MAX_REPOS
    if too_many and enabled:
        raise ValueError(
            f"sync.github_repos.repos must name at most {GITHUB_REPOS_MAX_REPOS} "
            f"repositories, got {len(names)}"
        )
    problems = [
        *([f"not owner/repo names: {', '.join(map(repr, unnamed))}"] if unnamed else []),
        *([f"named twice: {', '.join(map(repr, twice))}"] if twice else []),
        *([f"more than {GITHUB_REPOS_MAX_REPOS} repositories ({len(names)})"] if too_many else []),
    ]
    if problems:
        logger.warning(
            "sync.github_repos is switched off, and its repos would refuse to load once it "
            "is switched on: %s", "; ".join(problems),
        )
    return names


def _github_repos_types(value: object) -> list[str]:
    """``sync.github_repos.types``, checked against :data:`GITHUB_REPOS_TYPES`.

    Unset (missing, null or blank) is the default. Case does not matter, a
    type named twice counts once, and they are kept in the order of
    :data:`GITHUB_REPOS_TYPES`. An unknown type, or an empty list, refuses to
    load.
    """
    if value is None or (isinstance(value, str) and not value.strip()):
        return list(GITHUB_REPOS_DEFAULT_TYPES)
    chosen: list[str] = []
    for entry in value if isinstance(value, (list, tuple)) else [value]:
        name = str(entry or "").strip().lower()
        if name not in GITHUB_REPOS_TYPES:
            raise ValueError(
                f"sync.github_repos.types must be one or more of {GITHUB_REPOS_TYPES}, "
                f"got {name!r}"
            )
        chosen.append(name)
    if not chosen:
        raise ValueError(
            f"sync.github_repos.types must be one or more of {GITHUB_REPOS_TYPES}, got none"
        )
    return [kind for kind in GITHUB_REPOS_TYPES if kind in chosen]


def _github_repos_branches(
    value: object, repos: list[str], *, enabled: bool, commits: bool,
) -> dict[str, list[str]]:
    """``sync.github_repos.branches``: the branches to follow, by repository.

    The setting is read only with the ``commit`` type (*commits*). Without
    it, a value that names something is ignored, with one warning.

    A mapping of a repository of ``repos`` (GitHub's names ignore case) to one
    branch or a list of branches, each a string; a blank one is left out, and
    a repository without a value names none. It is returned under the names
    that *repos* spells. While the watch is on (*enabled*), anything else
    refuses to load: a value that is no mapping, a repository that ``repos``
    does not list or that the mapping names twice, a branch that is not a
    string, that :func:`github_repos_branch_ok` refuses, or that is named
    twice, and more than :data:`GITHUB_REPOS_MAX_BRANCHES` branches. A branch
    that is not a string is one that YAML read as something else, and the
    message says to quote it: an unquoted ``1.10`` is the number ``1.1``, and
    ``no``, ``off`` and ``0`` are values that are no names. While the watch is
    off, those are logged in one warning and left out.
    """
    if value is None or value == "":
        return {}
    if not commits:
        if value:
            logger.warning(
                "sync.github_repos.branches is set, and sync.github_repos.types does not name "
                "commit: the branches are not read",
            )
        return {}
    problems: list[str] = []

    def refuse(problem: str) -> None:
        if enabled:
            raise ValueError(f"sync.github_repos.branches {problem}")
        problems.append(problem)

    branches: dict[str, list[str]] = {}
    if not isinstance(value, dict):
        refuse(f"must map owner/repo names to their branches, got {str(value)!r}")
        value = {}
    watched = {name.lower(): name for name in repos}
    for key, entry in value.items():
        repo = watched.get(str(key or "").strip().lower())
        if repo is None:
            refuse(f"names {str(key)!r}, which sync.github_repos.repos does not list")
            continue
        if repo in branches:
            refuse(f"names {repo!r} twice")
            continue
        # A repository without a value names no branch, as an empty list does.
        items = (
            list(entry) if isinstance(entry, (list, tuple)) else [] if entry is None else [entry]
        )
        unquoted = [item for item in items if not isinstance(item, str)]
        if unquoted:
            refuse(
                f"of {repo!r} must name each branch as a string, got {unquoted[0]!r}: put the "
                "name in quotes, since YAML reads an unquoted 1.10 as the number 1.1, and an "
                "unquoted no, off or 0 as a value that is no name"
            )
            continue
        names = [name for name in (item.strip() for item in items) if name]
        bad = [name for name in names if not github_repos_branch_ok(repo, name)]
        if bad:
            refuse(
                f"of {repo!r} must be branch names of letters, digits, '_', '.', '/' and '-' "
                "that start with a letter or a digit, without '..', not starting with 'refs/' "
                f"and not ending in '.lock', at most {GITHUB_REPOS_MAX_BRANCH_KEY_BYTES} bytes "
                f"together with the repository's name, got {bad[0]!r}"
            )
        elif len(set(names)) < len(names):
            refuse(f"of {repo!r} name a branch twice")
        elif len(names) > GITHUB_REPOS_MAX_BRANCHES:
            refuse(
                f"of {repo!r} must name at most {GITHUB_REPOS_MAX_BRANCHES} branches, "
                f"got {len(names)}"
            )
        else:
            branches[repo] = names
    if problems:
        logger.warning(
            "sync.github_repos is switched off, and its branches would refuse to load once "
            "it is switched on: sync.github_repos.branches %s", "; ".join(problems),
        )
    return {repo: names for repo, names in branches.items() if names}


@dataclass
class GitHubReposSyncConfig:
    """Config for the GitHub Repos source: repositories the agent follows.

    Unlike ``github`` (notifications) and ``github_events`` (your own
    activity), this source watches an explicit set of repositories that the
    account need not take part in, and reports new pull requests, issues and
    releases there, and the new commits of its branches (``types``,
    ``branches``). ``repos`` is required: an empty list makes the
    source a no-op. With ``sync.github.mode: hosted`` the channel gateway
    polls the repositories for the agent, as it polls the notifications;
    otherwise this process polls them with the gh CLI. All of it follows a
    reload. See docs/sources.md "GitHub Repos".
    """
    enabled: bool = False
    schedule: str = "*/15 * * * *"
    # owner/repo names, each once, at most GITHUB_REPOS_MAX_REPOS; while the
    # watch is on, anything else refuses to load (while it is off, a
    # warning). Required; empty = no-op.
    repos: list[str] = field(default_factory=list)
    # What is reported: pull_request, issue, release, commit
    # (GITHUB_REPOS_TYPES). An unknown type or an empty list refuses to load.
    types: list[str] = field(default_factory=lambda: list(GITHUB_REPOS_DEFAULT_TYPES))
    # With the commit type: the branches whose new commits are reported, by
    # repository (a name of repos; case does not matter). A repository
    # without an entry reports its default branch. At most
    # GITHUB_REPOS_MAX_BRANCHES each; while the watch is on, a name that is
    # not a string or that github_repos_branch_ok refuses, or a repository
    # that repos does not list, refuses to load. Without the commit type the
    # setting is not read, and a value there is ignored with a warning.
    branches: dict[str, list[str]] = field(default_factory=dict)
    # Also report the pull requests and issues that a GitHub App or a "[bot]"
    # account opened. A release is reported whoever published it.
    include_bots: bool = False
    # Report a draft pull request when it is opened. false: report it when it
    # is marked ready for review (event "ready") instead.
    include_drafts: bool = True
    # Also report a new head commit, ready for review, merge, close and
    # reopening of the pull requests already reported.
    updates: bool = False
    # Case-insensitive globs on the author's login; the guardrail rules
    # (deny wins). Dropped before anything is stored.
    deny_authors: list[str] = field(default_factory=list)
    batch_size: int = 50
    condense: bool = False
    processor: str = "agent"
    prompt_hint: str = ""
    model: str = ""

    def branches_of(self, repo: str) -> list[str]:
        """The branches of *repo* that ``branches`` names; none: its default branch."""
        wanted = repo.strip().lower()
        for name, names in (self.branches or {}).items():
            if str(name).strip().lower() == wanted:
                return [str(branch) for branch in names or ()]
        return []

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> GitHubReposSyncConfig:
        enabled = _switched_on(d.get("enabled", False))
        repos = _github_repos_names(d.get("repos"), enabled=enabled)
        types = _github_repos_types(d.get("types"))
        return cls(
            enabled=d.get("enabled", False),
            schedule=d.get("schedule", "*/15 * * * *"),
            repos=repos,
            types=types,
            branches=_github_repos_branches(
                d.get("branches"), repos, enabled=enabled, commits="commit" in types,
            ),
            include_bots=d.get("include_bots", False),
            include_drafts=d.get("include_drafts", True),
            updates=d.get("updates", False),
            deny_authors=_str_list(d.get("deny_authors") or [], clean=True),
            batch_size=d.get("batch_size", 50),
            condense=d.get("condense", False),
            processor=d.get("processor", "agent"),
            prompt_hint=d.get("prompt_hint", ""),
            model=d.get("model", ""),
        )


# How Linear issue events reach the inbox: the channel gateway polls Linear
# with the agent's Linear connector and streams the records here. "poll", a
# Linear source that this process runs, does not exist.
LINEAR_SYNC_MODES: tuple[str, ...] = ("hosted",)
LINEAR_POLL_MODE = "poll"
# The Linear issue events that the channel gateway reports
# (LinearSyncConfig.events): the names of the records' data.event.
LINEAR_EVENTS: tuple[str, ...] = (
    "issue_created", "assigned", "unassigned", "delegated", "state_changed",
    "priority_changed", "moved_in", "commented", "mentioned",
)
# The rules of a generic hosted source (LinearSyncConfig.rules): at most this
# many rules, each with at most this many patterns of at most this many
# UTF-8 bytes. The channel gateway's bounds too.
SOURCE_RULES_MAX = 16
SOURCE_RULE_PATTERNS_MAX = 64
SOURCE_RULE_PATTERN_MAX_BYTES = 256
_SOURCE_RULE_KEYS = frozenset({"path", "allow", "deny"})


@dataclass
class SourceRuleConfig:
    """One rule of a generic hosted source (``sync.linear.rules``).

    ``path`` is a JSON Pointer into the record's data, such as
    ``/actor/kind``, and exactly one of ``allow`` and ``deny`` holds glob
    patterns; the other is empty. :func:`_source_rules` builds them from the
    config and refuses a rule that the channel gateway would refuse, so this
    has no ``from_dict`` of its own.
    """
    path: str = ""
    allow: list[str] = field(default_factory=list)
    deny: list[str] = field(default_factory=list)


def _linear_mode(value: object) -> str:
    """``sync.linear.mode``: ``hosted``, also when unset; anything else refuses to load."""
    mode = _setting_str(value, "hosted").lower()
    if mode == LINEAR_POLL_MODE:
        raise ValueError(
            "sync.linear.mode 'poll' is not available: Linear records come only from the "
            "hosted channel gateway, so the mode is 'hosted'"
        )
    if mode not in LINEAR_SYNC_MODES:
        raise ValueError(f"sync.linear.mode must be one of {LINEAR_SYNC_MODES}, got {mode!r}")
    return mode


def _linear_events(value: object) -> list[str]:
    """``sync.linear.events``, checked against :data:`LINEAR_EVENTS`.

    Unset (missing, null or blank) is every event. Case does not matter, an
    event named twice counts once, and they are kept in the order of
    :data:`LINEAR_EVENTS`. An unknown event, or an empty list, refuses to
    load: switch the source off with ``enabled: false`` instead.
    """
    if value is None or (isinstance(value, str) and not value.strip()):
        return list(LINEAR_EVENTS)
    chosen: set[str] = set()
    for entry in value if isinstance(value, (list, tuple)) else [value]:
        name = str(entry or "").strip().lower()
        if name not in LINEAR_EVENTS:
            raise ValueError(f"sync.linear.events must be one or more of {LINEAR_EVENTS}, got {name!r}")
        chosen.add(name)
    if not chosen:
        raise ValueError(f"sync.linear.events must be one or more of {LINEAR_EVENTS}, got none")
    return [event for event in LINEAR_EVENTS if event in chosen]


def _source_rules(value: object, setting: str) -> list[SourceRuleConfig]:
    """The rules of a generic hosted source, such as ``sync.linear.rules``.

    Each rule is a mapping with a ``path``, a JSON Pointer into the record's
    data such as ``/actor/kind``, and exactly one non-empty ``allow`` or
    ``deny`` list of glob patterns. Patterns are stripped and blank ones
    dropped; a single value is a list of one. A rule that the channel gateway
    would refuse refuses to load, so the gateway never closes the stream over
    one.
    """
    if value is None:
        return []
    if not isinstance(value, list):
        raise ValueError(f"{setting} must be a list of rules, each with a path and an allow or deny list")
    if len(value) > SOURCE_RULES_MAX:
        raise ValueError(f"{setting} must have at most {SOURCE_RULES_MAX} rules, got {len(value)}")
    rules: list[SourceRuleConfig] = []
    for index, entry in enumerate(value):
        where = f"{setting}[{index}]"
        if not isinstance(entry, dict):
            raise ValueError(f"{where} must be a mapping with a path and an allow or deny list")
        unknown = sorted(str(key) for key in set(entry) - _SOURCE_RULE_KEYS)
        if unknown:
            raise ValueError(f"{where} has unknown keys {unknown}; a rule has path, and allow or deny")
        path = entry.get("path")
        if not isinstance(path, str) or pointer_tokens(path) is None:
            raise ValueError(
                f"{where}.path must be a JSON Pointer into the record data, such as /actor/kind "
                "(it starts with '/', has 1 to 8 parts and at most 256 bytes without control "
                f"characters, and writes '~' as '~0' and '/' as '~1'), got {path!r}"
            )
        lists: dict[str, list[str]] = {}
        for key in ("allow", "deny"):
            patterns = _source_rule_patterns(entry.get(key), f"{where}.{key}")
            if patterns:
                lists[key] = patterns
        if len(lists) != 1:
            raise ValueError(f"{where} needs exactly one non-empty list: allow or deny")
        rules.append(SourceRuleConfig(path=path, **lists))
    return rules


def _source_rule_patterns(value: object, where: str) -> list[str]:
    """The patterns of one rule list, stripped, without the blank ones (none when unset)."""
    if value is None:
        return []
    entries = value if isinstance(value, (list, tuple)) else [value]
    patterns = [text for text in (str(entry).strip() for entry in entries if entry is not None) if text]
    if len(patterns) > SOURCE_RULE_PATTERNS_MAX:
        raise ValueError(f"{where} must have at most {SOURCE_RULE_PATTERNS_MAX} patterns, got {len(patterns)}")
    for pattern in patterns:
        if (
            len(pattern.encode("utf-8", "replace")) > SOURCE_RULE_PATTERN_MAX_BYTES
            or any(unicodedata.category(character) in ("Cc", "Cs") for character in pattern)
        ):
            raise ValueError(
                f"{where} patterns must have at most {SOURCE_RULE_PATTERN_MAX_BYTES} bytes and no "
                f"control characters, got {pattern[:40]!r}"
            )
    return patterns


@dataclass
class LinearSyncConfig:
    """Config for the Linear source: issue events of the agent's Linear connector.

    The channel gateway polls Linear for the agent with the credential of the
    agent's Linear connector in the MCP catalog, and only within the
    connector's project scope, then streams the records to Nerve (``mode:
    hosted``, the only mode). Each record names the catalog server, whose
    Linear tools act on it. The settings below go to the gateway as the
    provider settings of the subscription; the rules go too, and the inbox
    guardrail applies them again. All of it follows a reload, but switching
    the source on needs a restart. See docs/sources.md "Linear".
    """
    enabled: bool = False
    # "hosted" only, also when unset. "poll" and any other value refuse to
    # load. Restart-only.
    mode: str = "hosted"
    # The events to report (LINEAR_EVENTS); every one by default. An unknown
    # event or an empty list refuses to load.
    events: list[str] = field(default_factory=lambda: list(LINEAR_EVENTS))
    # Also report the mentions of the credential's Linear user, which the
    # gateway reads from its Linear inbox (event mentioned, via inbox). Only a
    # credential of the agent's own (an agent API key, the agent's sign-in)
    # has an inbox; a credential of the tenant ignores it. Assignments,
    # comments and the other changes come from the issues of the scope.
    inbox: bool = True
    # The events of actors outside the workspace: bots, integrations, people
    # outside the workspace, and changes without an actor. Unset (None), the
    # Linear server in the MCP catalog decides; false leaves them out; true
    # adds none that the server leaves out.
    include_bots: bool | None = None
    # Drop the events of the credential's own Linear user. A tenant API key
    # belongs to a person, so its events are kept and marked
    # (actor.credential_user) whatever this says.
    drop_own_actions: bool = True
    # Allow/deny glob lists on JSON Pointer paths into the record data, such
    # as {"path": "/issue/team/key", "allow": ["ENG*"]}. At most
    # SOURCE_RULES_MAX rules; a rule the gateway would refuse refuses to load.
    rules: list[SourceRuleConfig] = field(default_factory=list)
    schedule: str = "*/15 * * * *"
    condense: bool = False
    batch_size: int = 50

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> LinearSyncConfig:
        return cls(
            enabled=d.get("enabled", False),
            mode=_linear_mode(d.get("mode")),
            events=_linear_events(d.get("events")),
            inbox=d.get("inbox", True),
            include_bots=d.get("include_bots"),
            drop_own_actions=d.get("drop_own_actions", True),
            rules=_source_rules(d.get("rules"), "sync.linear.rules"),
            schedule=d.get("schedule", "*/15 * * * *"),
            condense=d.get("condense", False),
            batch_size=d.get("batch_size", 50),
        )


# Generic hosted sources (sync.hosted_sources): at most this many entries,
# each with at most this many record schemas and settings whose canonical
# JSON form has at most this many bytes. The bounds of the schemas and of
# the settings are the channel contract's for a subscription.
HOSTED_SOURCES_MAX = 8
HOSTED_SOURCE_SCHEMAS_MAX = 16
HOSTED_SOURCE_SETTINGS_MAX_BYTES = 8 * 1024


@dataclass
class HostedSourceConfig:
    """One entry of ``sync.hosted_sources``: a generic source of the channel gateway.

    The entry's name is the provider's name on the deployment's channel
    gateway, which polls the provider for the agent and streams its records.
    ``schemas`` are the record schemas that the agent reads, ``settings`` the
    provider's own settings, which go to the gateway as they are (the runtime
    gives their members no meaning), and ``rules`` keep or drop records by
    their data, at the gateway and again in the inbox guardrail. Switching an
    entry on needs a restart; switching it off follows a reload. See
    docs/sources.md "Generic hosted sources".
    """
    enabled: bool = False
    schemas: list[str] = field(default_factory=list)
    # A JSON object, or None for no settings in the subscription.
    settings: dict[str, Any] | None = None
    rules: list[SourceRuleConfig] = field(default_factory=list)
    schedule: str = "*/15 * * * *"
    condense: bool = False
    batch_size: int = 50

    @classmethod
    @_coerced
    def from_dict(cls, provider: str, d: dict) -> HostedSourceConfig:
        """Read the entry of *provider*.

        While the entry is on, a value that the gateway would refuse refuses
        to load. While it is off, such a value is left out (the schemas are
        kept as written) and named in one warning, as for the repository
        watch.
        """
        where = f"sync.hosted_sources.{provider}"
        if d is None:
            d = {}
        if not isinstance(d, dict):
            raise ValueError(f"{where} must be a mapping, got {str(d)!r}")
        enabled = _switched_on(d.get("enabled", False))
        problems: list[str] = []

        def refuse(problem: str) -> None:
            if enabled:
                raise ValueError(f"{where}.{problem}")
            problems.append(problem)

        schemas = _hosted_source_schemas(provider, d.get("schemas"), refuse, enabled=enabled)
        settings = _hosted_source_settings(d.get("settings"), refuse)
        try:
            rules = _source_rules(d.get("rules"), f"{where}.rules")
        except ValueError as error:
            if enabled:
                raise
            problems.append(str(error).removeprefix(f"{where}."))
            rules = []
        if problems:
            logger.warning(
                "%s is off, and parts of it are not valid (left out): %s", where, "; ".join(problems),
            )
        return cls(
            enabled=d.get("enabled", False),
            schemas=schemas,
            settings=settings,
            rules=rules,
            schedule=d.get("schedule", "*/15 * * * *"),
            condense=d.get("condense", False),
            batch_size=d.get("batch_size", 50),
        )


def _hosted_source_schemas(provider: str, value: object, refuse, *, enabled: bool) -> list[str]:
    """``schemas`` of a hosted source entry: 1 to :data:`HOSTED_SOURCE_SCHEMAS_MAX`
    schemas of *provider* (``<provider>.<name>/<major>``), each once, in the
    order given. A single value is a list of one; blank entries are dropped."""
    from nerve.channels.hosted.contract import Rejected
    from nerve.channels.hosted.contract.model import schema_record_type

    if value is None or (isinstance(value, str) and not value.strip()):
        value = []
    entries = value if isinstance(value, (list, tuple)) else [value]
    schemas = [text for text in (str(entry).strip() for entry in entries if entry is not None) if text]
    accepted = (
        f"a record schema of {provider} such as {provider}.note/1 (the provider, a dot, a name of "
        "lowercase letters, digits and '_', a slash, and a major version without a leading zero)"
    )
    if not schemas and enabled:
        refuse(f"schemas must name at least one schema, each {accepted}")
    if len(schemas) > HOSTED_SOURCE_SCHEMAS_MAX:
        refuse(f"schemas must name at most {HOSTED_SOURCE_SCHEMAS_MAX} schemas, got {len(schemas)}")
    for schema in schemas:
        try:
            schema_record_type(provider, schema)
        except Rejected:
            refuse(f"schemas must each be {accepted}, got {schema[:80]!r}")
    if len(set(schemas)) < len(schemas):
        refuse("schemas name a schema twice")
    return schemas


def _hosted_source_settings(value: object, refuse) -> dict[str, Any] | None:
    """``settings`` of a hosted source entry: a JSON object within the gateway's
    bounds (:data:`HOSTED_SOURCE_SETTINGS_MAX_BYTES` in its canonical form, at
    most 8 levels), or ``None`` when absent. A refused value is ``None``."""
    if value is None:
        return None
    if not isinstance(value, dict):
        refuse(f"settings must be a mapping of the provider's settings, got {str(value)[:80]!r}")
        return None
    try:
        check_source_json_object(value, HOSTED_SOURCE_SETTINGS_MAX_BYTES)
        # A plain JSON object: lists for tuples, and nothing that JSON cannot hold.
        return json.loads(json.dumps(value, allow_nan=False))
    except (SourceJSONError, ValueError, TypeError) as error:
        limit = f" (at most {HOSTED_SOURCE_SETTINGS_MAX_BYTES} bytes as canonical JSON and 8 levels)"
        refuse(f"settings must be a JSON object that the gateway takes{limit}: it {error}")
        return None


def _hosted_source_name_problem(name: object) -> str | None:
    """Why *name* cannot be an entry of ``sync.hosted_sources``, or ``None``.

    It must be a provider name of the channel contract, and not one of a
    closed provider of the contract, of Linear (which has its own block), of
    a hosted chat provider (which the contract would count as generic, and
    which is never subscribed as a source), or of one of the runtime's own
    sources, whose stored messages, runner and cursors it would share.
    """
    from nerve.channels.hosted.contract.model import CLOSED_PROVIDERS, no_wake_of, valid_provider
    from nerve.channels.hosted.providers import HOSTED_CHAT_PROVIDERS
    from nerve.channels.hosted.sources import LINEAR
    from nerve.sources.registry import RUNTIME_SOURCE_NAMES

    if not isinstance(name, str) or not valid_provider(name):
        return (
            "is not a provider name: lowercase letters, digits, '_', '-' and '.', "
            "at most 64 bytes, such as example"
        )
    if name in CLOSED_PROVIDERS:
        return "is a closed provider of the channel contract, which has a block of its own or no records"
    if no_wake_of(name) is not None:
        return "ends in _no_wake, which names the entry that says a source's records need no wake, not a source"
    if name == LINEAR:
        return "is the Linear source, which has its own block: use sync.linear"
    if name in {provider.name for provider in HOSTED_CHAT_PROVIDERS}:
        return "is a hosted chat provider, which is never subscribed as a source"
    if name in RUNTIME_SOURCE_NAMES:
        return "is the name of one of Nerve's own sources, whose messages and cursors it would share"
    return None


def _hosted_sources(value: object) -> dict[str, HostedSourceConfig]:
    """``sync.hosted_sources``: at most :data:`HOSTED_SOURCES_MAX` entries by
    provider name. A name that :func:`_hosted_source_name_problem` refuses
    refuses to load, also for an entry that is off."""
    if value is None or value == "":
        return {}
    if not isinstance(value, dict):
        raise ValueError(f"sync.hosted_sources must map provider names to their entries, got {str(value)!r}")
    if len(value) > HOSTED_SOURCES_MAX:
        raise ValueError(f"sync.hosted_sources must have at most {HOSTED_SOURCES_MAX} entries, got {len(value)}")
    entries: dict[str, HostedSourceConfig] = {}
    for name, entry in value.items():
        problem = _hosted_source_name_problem(name)
        if problem:
            raise ValueError(f"sync.hosted_sources: {str(name)!r} {problem}")
        entries[name] = HostedSourceConfig.from_dict(name, entry)
    return entries


@dataclass
class CodexOriginConfig:
    """A single Codex thread sync origin.

    Origins represent the transport over which we receive Codex thread
    items — a local rollout directory, a remote app-server, or the
    OpenAI cloud Codex API.
    """

    id: str = "local"
    type: str = "local_rollout"           # local_rollout | app_server | cloud
    enabled: bool = True
    # local_rollout fields
    path: str = "~/.codex/sessions"
    archive_path: str = "~/.codex/archived_sessions"
    poll_interval_seconds: float = 2.0    # How often to scan for new content
    # app_server fields
    transport: dict = field(default_factory=dict)

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> CodexOriginConfig:
        return cls(
            id=d.get("id", "local"),
            type=d.get("type", "local_rollout"),
            enabled=d.get("enabled", True),
            path=_setting_str(d.get("path"), "~/.codex/sessions"),
            archive_path=_setting_str(
                d.get("archive_path"), "~/.codex/archived_sessions"
            ),
            poll_interval_seconds=d.get("poll_interval_seconds", 2.0),
            transport=d.get("transport", {}),
        )


@dataclass
class CodexWorkspaceFilterConfig:
    """Decides which Codex threads to sync based on ``session_meta.cwd``.

    ``mode``:
      * ``nerve_workspace`` (default) — only threads whose cwd matches
        Nerve's configured workspace.
      * ``explicit`` — only threads whose cwd matches one of
        ``explicit_paths``.
      * ``any`` — sync every thread, regardless of cwd. Not recommended
        unless you really want every Codex session on the box.
    """

    mode: str = "nerve_workspace"
    explicit_paths: list[str] = field(default_factory=list)

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> CodexWorkspaceFilterConfig:
        return cls(
            mode=str(d.get("mode", "nerve_workspace")),
            explicit_paths=_str_list(d.get("explicit_paths")),
        )


@dataclass
class CodexSyncConfig:
    """Sync configuration for Codex threads.

    Disabled by default — flip ``enabled=true`` in config.local.yaml once
    the workspace filter is verified to behave as expected on your box.
    """

    enabled: bool = False
    workspace_filter: CodexWorkspaceFilterConfig = field(
        default_factory=CodexWorkspaceFilterConfig,
    )
    origins: list[CodexOriginConfig] = field(default_factory=list)
    store_encrypted_reasoning: bool = True

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> CodexSyncConfig:
        raw_origins = d.get("origins", [])
        origins = [
            CodexOriginConfig.from_dict(o)
            for o in raw_origins
            if isinstance(o, dict)
        ]
        return cls(
            enabled=d.get("enabled", False),
            workspace_filter=CodexWorkspaceFilterConfig.from_dict(
                d.get("workspace_filter", {}),
            ),
            origins=origins,
            store_encrypted_reasoning=d.get("store_encrypted_reasoning", True),
        )


@dataclass
class SyncConfig:
    telegram: TelegramSyncConfig = field(default_factory=TelegramSyncConfig)
    gmail: GmailSyncConfig = field(default_factory=GmailSyncConfig)
    imap: ImapSyncConfig = field(default_factory=ImapSyncConfig)
    github: GitHubSyncConfig = field(default_factory=GitHubSyncConfig)
    github_events: GitHubEventsSyncConfig = field(default_factory=GitHubEventsSyncConfig)
    github_repos: GitHubReposSyncConfig = field(default_factory=GitHubReposSyncConfig)
    linear: LinearSyncConfig = field(default_factory=LinearSyncConfig)
    # Generic sources of the channel gateway, by provider name.
    hosted_sources: dict[str, HostedSourceConfig] = field(default_factory=dict)
    codex: CodexSyncConfig = field(default_factory=CodexSyncConfig)
    message_ttl_days: int = 7           # How long to keep source messages in the inbox
    consumer_cursor_ttl_days: int = 2   # Consumer cursors expire after N days of inactivity

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> SyncConfig:
        return cls(
            telegram=TelegramSyncConfig.from_dict(d.get("telegram", {})),
            gmail=GmailSyncConfig.from_dict(d.get("gmail", {})),
            imap=ImapSyncConfig.from_dict(d.get("imap", {})),
            github=GitHubSyncConfig.from_dict(d.get("github", {})),
            github_events=GitHubEventsSyncConfig.from_dict(d.get("github_events", {})),
            github_repos=GitHubReposSyncConfig.from_dict(d.get("github_repos", {})),
            linear=LinearSyncConfig.from_dict(d.get("linear", {})),
            hosted_sources=_hosted_sources(d.get("hosted_sources")),
            codex=CodexSyncConfig.from_dict(d.get("codex", {})),
            message_ttl_days=d.get("message_ttl_days", 7),
            consumer_cursor_ttl_days=d.get("consumer_cursor_ttl_days", 2),
        )


@dataclass
class MemoryCategoryConfig:
    name: str
    description: str

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> MemoryCategoryConfig:
        return cls(name=d["name"], description=d.get("description", ""))


# The backends ``memory.backend`` accepts: ``memu`` runs memU inside the
# process; ``loom`` keeps memory in a Loom service that agents reach as the
# ``loom`` server of the MCP gateway's catalog (``mcp_gateway_url``).
MEMORY_BACKENDS: tuple[str, ...] = ("memu", "loom")
DEFAULT_MEMORY_BACKEND = "memu"

# Where memU's vectors come from (``memory.embedder``): ``local`` runs a
# fastembed model inside the process, so no memory text leaves the machine;
# ``openai`` calls the OpenAI-compatible embeddings endpoint
# (``memory.embed_base_url``, else OpenAI) with the embeddings key
# (``memory.embed_api_key``, else ``openai_api_key``); ``none`` has no
# vectors, and recall falls back to LLM ranking. Empty keeps the old rule:
# ``openai`` when an embeddings key is set, else none.
MEMORY_EMBEDDERS: tuple[str, ...] = ("", "none", "openai", "local")


def _fastembed_installed() -> bool:
    """Whether ``memory.embedder: local`` can run: fastembed is an optional
    extra (``local-embeddings``)."""
    import importlib.util
    import sys

    if "fastembed" in sys.modules:
        return True
    try:
        return importlib.util.find_spec("fastembed") is not None
    except (ImportError, ValueError):
        return False

# The fastembed models ``memory.local_model`` names: alias -> (model id, the
# width of its vectors). The same aliases as Loom's local embedder.
LOCAL_EMBED_MODELS: dict[str, tuple[str, int]] = {
    "bge-small": ("BAAI/bge-small-en-v1.5", 384),
    "bge-base": ("BAAI/bge-base-en-v1.5", 768),
    "minilm": ("sentence-transformers/all-MiniLM-L6-v2", 384),
}
DEFAULT_LOCAL_EMBED_MODEL = "bge-small"

# The semantic dedup threshold with a local model when
# ``memory.semantic_dedup_threshold`` is not set. The 0.85 default suits
# OpenAI's vectors; bge-small rates related-but-different facts higher (on
# 5.8K real memories the median nearest neighbour is 0.854), so at 0.85 half
# of all new facts would merge into an old one. Pairs at 0.96 and above
# were restatements, and dedup also refuses pairs whose numbers or dates
# differ.
LOCAL_SEMANTIC_DEDUP_THRESHOLD = 0.96

# How memU turns what it is given into memories (``memory.extraction``):
# ``llm`` is memU's pipeline, a model extracting facts from conversations and
# files and rewriting category summaries; ``none`` calls no model at all — a
# memorized fact is stored as written, and conversations and files are stored
# as embedded chunks, which needs an embedder.
MEMORY_EXTRACTIONS: tuple[str, ...] = ("llm", "none")

# The APIs ``memory.chat_api`` accepts for memU's chat profiles (recall,
# memorize, fast): ``chat_completions`` keeps memU's own OpenAI client on the
# Anthropic endpoint's OpenAI-compatible ``/chat/completions``;
# ``messages`` uses the Anthropic Messages API. Bedrock always uses Messages.
MEMORY_CHAT_APIS: tuple[str, ...] = ("chat_completions", "messages")
DEFAULT_MEMORY_CHAT_API = "chat_completions"


# Loom's names: a namespace is lowercase letters, digits and hyphens, starting
# with a letter or digit, at most 128 characters; an org name is checked as
# loosely, without whitespace or a slash.
_LOOM_NAMESPACE_RE = re.compile(r"[a-z0-9][a-z0-9-]{0,127}")
_LOOM_ORG_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:@-]{0,127}")


@dataclass
class LoomMemoryConfig:
    """Optional settings of the Loom memory backend (``memory.backend: loom``).

    Nerve reaches Loom through the MCP gateway (``mcp_gateway_url``) as the
    agent the gateway serves, so none of these is needed. ``org`` and
    ``namespace`` name the Loom workspace Nerve's own calls address, when it
    should not be the one Loom resolves for the agent's credential;
    ``dashboard_url`` is where people open Loom's dashboard (no link without
    it). ``defer_extraction`` queues conversation extraction in Loom instead
    of waiting for it: Loom then gives up on a batch after three tries within
    about a minute, and Nerve cannot see that. ``code_index_notice`` names
    the code indexes the agent may read in a new session's context, which
    costs one more call to Loom when a session starts.
    """

    org: str = ""
    namespace: str = ""
    dashboard_url: str = ""
    defer_extraction: bool = False
    code_index_notice: bool = True

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> LoomMemoryConfig:
        return cls(
            org=str(d.get("org") or "").strip(),
            namespace=str(d.get("namespace") or "").strip(),
            dashboard_url=str(d.get("dashboard_url") or "").strip(),
            defer_extraction=d.get("defer_extraction", False),
            code_index_notice=d.get("code_index_notice", True),
        )


def _checked_embed_base_url(value: Any) -> str:
    """``memory.embed_base_url``, checked and normalized like ``codex.base_url``."""
    return _checked_http_url(value, "memory.embed_base_url")


@dataclass
class MemoryConfig:
    # Which backend keeps the agent's memory: "memu" or "loom".
    backend: str = DEFAULT_MEMORY_BACKEND
    recall_model: str = DEFAULT_RECALL_MODEL  # Recall routing
    memorize_model: str = DEFAULT_MEMORIZE_MODEL  # Extraction & preprocessing
    fast_model: str = DEFAULT_FAST_MODEL  # Category summaries, date resolution
    # The API of the chat profiles above: one of MEMORY_CHAT_APIS.
    chat_api: str = DEFAULT_MEMORY_CHAT_API
    embed_model: str = ""
    # Where vectors come from: "", "none", "openai" or "local" (MEMORY_EMBEDDERS).
    embedder: str = ""
    # The fastembed model of embedder "local" (LOCAL_EMBED_MODELS).
    local_model: str = DEFAULT_LOCAL_EMBED_MODEL
    # "llm" (memU's extraction pipeline) or "none" (no model; MEMORY_EXTRACTIONS).
    extraction: str = "llm"
    # Session-id globs whose conversations are never indexed ("cron:nightly-report*").
    skip_sessions: list[str] = field(default_factory=list)
    # OpenAI-compatible embeddings endpoint (with the version path) and its
    # key. Empty: https://api.openai.com/v1 and the top-level openai_api_key.
    embed_base_url: str = ""
    embed_api_key: str = ""
    sqlite_dsn: str = ""
    semantic_dedup_threshold: float = 0.85  # Cosine similarity threshold for semantic dedup
    knowledge_filter: bool = False  # Post-extraction LLM filter for generic knowledge (extra API call)
    # The size MEMORY.md should keep to, in bytes. Every session loads the
    # file whole; when it is larger, the system prompt says so after the
    # file, `nerve doctor` warns, and the built-in memory-maintenance job
    # trims it. Nothing is cut from what a session loads. 0: no budget.
    hot_budget_bytes: int = 16384
    categories: list[MemoryCategoryConfig] = field(default_factory=list)
    loom: LoomMemoryConfig = field(default_factory=LoomMemoryConfig)

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> MemoryConfig:
        default_dsn = f"sqlite:///{paths.memu_sqlite()}"
        raw_cats = d.get("categories", [])
        categories = [MemoryCategoryConfig.from_dict(c) for c in raw_cats]
        raw_loom = d.get("loom")
        if raw_loom is not None and not isinstance(raw_loom, dict):
            logger.warning(
                "memory.loom must be a mapping of settings, got %s; using the defaults",
                type(raw_loom).__name__,
            )
            raw_loom = None
        config = cls(
            backend=str(d.get("backend") or DEFAULT_MEMORY_BACKEND).strip().lower(),
            recall_model=d.get("recall_model", DEFAULT_RECALL_MODEL),
            memorize_model=d.get("memorize_model", DEFAULT_MEMORIZE_MODEL),
            fast_model=d.get("fast_model", DEFAULT_FAST_MODEL),
            chat_api=str(d.get("chat_api") or DEFAULT_MEMORY_CHAT_API).strip().lower(),
            embed_model=d.get("embed_model", ""),
            embedder=str(d.get("embedder") or "").strip().lower(),
            local_model=str(d.get("local_model") or DEFAULT_LOCAL_EMBED_MODEL).strip().lower(),
            extraction=str(d.get("extraction") or "llm").strip().lower(),
            skip_sessions=_str_list(d.get("skip_sessions") or [], clean=True),
            embed_base_url=_checked_embed_base_url(d.get("embed_base_url")),
            embed_api_key=str(d.get("embed_api_key") or ""),
            sqlite_dsn=d.get("sqlite_dsn", default_dsn),
            semantic_dedup_threshold=d.get("semantic_dedup_threshold", 0.85),
            knowledge_filter=d.get("knowledge_filter", False),
            hot_budget_bytes=d.get("hot_budget_bytes", 16384),
            categories=categories,
            loom=LoomMemoryConfig.from_dict(raw_loom or {}),
        )
        # Whether the threshold was configured, else the embedder's default
        # applies (dedup_threshold). An attribute, not a field: every field
        # is a config key, and this is not one.
        config._dedup_threshold_set = d.get("semantic_dedup_threshold") is not None
        return config

    def dedup_threshold(self, embedder_kind: str) -> float:
        """The semantic dedup threshold in force: the configured one, else
        LOCAL_SEMANTIC_DEDUP_THRESHOLD with a local model, else 0.85."""
        if embedder_kind == "local" and not getattr(self, "_dedup_threshold_set", False):
            return LOCAL_SEMANTIC_DEDUP_THRESHOLD
        return self.semantic_dedup_threshold

    def embedder_kind(self, embedding_api_key: str) -> str:
        """Where vectors come from: ``"local"``, ``"openai"`` or ``"none"``.

        ``embedding_api_key`` is ``NerveConfig.embedding_api_key``. An unset
        ``embedder`` keeps the rule from before it existed: ``openai`` when
        an embeddings key is set, else none.
        """
        if self.embedder in ("local", "openai", "none"):
            return self.embedder
        return "openai" if embedding_api_key else "none"

    @property
    def local_model_id(self) -> str:
        """The fastembed model id of ``local_model`` (the default for an
        unknown alias, which config validation refuses first)."""
        model = LOCAL_EMBED_MODELS.get(self.local_model) or LOCAL_EMBED_MODELS[DEFAULT_LOCAL_EMBED_MODEL]
        return model[0]


def _cron_dir_has_jobs(d: Path) -> bool:
    """True if a cron dir actually holds job definitions (jobs.yaml or system.yaml)."""
    return _path_exists(d / "jobs.yaml") or _path_exists(d / "system.yaml")


def _resolve_cron_dir(workspace: Path | None, locked: bool = False) -> Path:
    """Effective directory holding cron config (jobs/system/gates).

    Prefers the git-syncable ``workspace/config/cron`` so cron definitions live
    in the shared workspace. Resolution is **file-aware**: an empty
    ``workspace/config/cron`` (e.g. a git checkout with only a ``gates/``
    placeholder, or a partially-initialized workspace) must NOT silently shadow
    a legacy ``~/.nerve/cron`` that still holds real jobs. So:

      * If the workspace location has job files → use it.
      * Else, if the legacy location has job files → use it (un-migrated install).
      * Else → the workspace location (new install; may be about to be populated).

    Under ``locked`` (lockdown), the legacy ``~/.nerve/cron`` fallback is disabled
    entirely — cron config comes only from the workspace.
    """
    legacy = paths.cron_dir()
    if workspace is None:
        return legacy
    ws_cron = workspace_config_dir(workspace) / "cron"
    if locked:
        return ws_cron
    if _cron_dir_has_jobs(ws_cron):
        return ws_cron
    if _cron_dir_has_jobs(legacy):
        return legacy
    return ws_cron


def _locked_cron_path(configured: Path, default: Path, root: Path, key: str) -> Path:
    """Keep one locked cron path inside the tracked config subtree.

    A locked instance runs only what the reviewed workspace repo carries, and
    these three keys decide which files it reads — including, for
    ``gate_plugins_dir``, which ``.py`` files it imports and *executes* at
    start-up and on every cron reload. A tracked ``settings.yaml`` that pointed
    any of them elsewhere would hand the box job definitions and code that never
    went through review, using nothing but a YAML edit. So a path that escapes is
    dropped in favour of the in-workspace default and reported.

    Called only when locked. An unmigrated install is entitled to point cron at
    the legacy ``~/.nerve/cron``, and that is the whole reason the machine-local
    layers exist.

    The default is verified too, and the instance refuses to load when it also
    escapes. That is not a defensive afterthought — it is the case with no YAML
    key in it at all. ``<workspace>/config/cron/gates`` is a name a config repo
    can carry as a *symlink*, and git tracks symlinks, so a reviewed and merged
    bundle can point the default itself anywhere. Substituting the default there
    would hand back the exact path just rejected, log a warning that contradicts
    itself, and import whatever was on the other end.
    """
    if _is_within(configured, root):
        return configured
    if _is_within(default, root):
        logger.warning(
            "cron.%s (%s) resolves outside %s — ignoring it and using %s "
            "instead, because a locked instance takes its cron config, and its "
            "gate plugins, only from the tracked workspace",
            key, configured, root, default,
        )
        return default
    also_default = "" if configured == default else f" — as does the default {default}"
    raise ConfigError(
        f"lockdown: cron.{key} resolves outside the tracked config subtree "
        f"{root}: {configured} points at {_resolved(configured)}{also_default}. "
        f"A locked instance reads its cron config, and imports its gate plugins, "
        f"only from the reviewed workspace, and there is no contained path left "
        f"to fall back to."
    )


DEFAULT_DELIVERY_DEBOUNCE_SECONDS = 60
# The longest wait the cron service applies; a larger value is used as this,
# and `nerve config validate` says so.
MAX_DELIVERY_DEBOUNCE_SECONDS = 600


# How long after the start of a job's last run a hosted delivery leaves its
# records to a scheduled run of the job that comes within that time.
DEFAULT_DELIVERY_MIN_INTERVAL_SECONDS = 1800
# The longest interval the cron service applies; a larger value is used as
# this, and `nerve config validate` says so. It is shorter than the time a
# consumer's cursor has left after a run of the job (half of
# sync.consumer_cursor_ttl_days or more), so a record that waits for a
# scheduled run is still unread when that run comes.
MAX_DELIVERY_MIN_INTERVAL_SECONDS = 21600


def _seconds_from_zero(value: object, default: int, label: str) -> int:
    """Coerce a whole number of seconds, holding it at or above 0."""
    seconds = _lenient_int(value, default, label=label)
    if seconds >= 0:
        return seconds
    logger.warning("%s is %r, below 0; using 0", label, value)
    return 0


def _delivery_debounce(value: object) -> int:
    """Coerce ``cron.delivery_debounce_seconds``, holding it at or above 0."""
    return _seconds_from_zero(
        value, DEFAULT_DELIVERY_DEBOUNCE_SECONDS, "cron.delivery_debounce_seconds",
    )


def _delivery_min_interval(value: object) -> int:
    """Coerce ``cron.delivery_min_interval_seconds``, holding it at or above 0."""
    return _seconds_from_zero(
        value, DEFAULT_DELIVERY_MIN_INTERVAL_SECONDS, "cron.delivery_min_interval_seconds",
    )


@dataclass
class CronConfig:
    # Bare defaults (no workspace context) point at the legacy machine-local
    # location; from_dict resolves the workspace-aware location when it can.
    jobs_file: Path = field(default_factory=lambda: paths.cron_dir() / "jobs.yaml")
    system_file: Path = field(default_factory=lambda: paths.cron_dir() / "system.yaml")
    # Directory scanned at startup for drop-in custom gate plugins (.py files
    # defining CronGate subclasses). See nerve/cron/gate_plugins.py.
    gate_plugins_dir: Path = field(default_factory=lambda: paths.cron_dir() / "gates")
    # When a hosted source delivers records, the jobs gated on that source run
    # this many seconds after the first delivery of a burst, so a burst is one
    # run. 0 runs them as soon as the records are in the inbox; at most
    # MAX_DELIVERY_DEBOUNCE_SECONDS applies. Read per delivery.
    delivery_debounce_seconds: int = DEFAULT_DELIVERY_DEBOUNCE_SECONDS
    # A delivery starts no run of a job whose last run, however it was
    # started, started less than this many seconds ago and whose schedule is
    # forecast to run it again before that time is over. The records wait in
    # the inbox for that scheduled run, so a steady stream of deliveries does
    # not become a run for each burst. 0 runs the jobs for every burst; at
    # most MAX_DELIVERY_MIN_INTERVAL_SECONDS applies. Read per delivery.
    delivery_min_interval_seconds: int = DEFAULT_DELIVERY_MIN_INTERVAL_SECONDS

    @classmethod
    @_coerced
    def from_dict(cls, d: dict, workspace: Path | None = None, locked: bool = False) -> CronConfig:
        base = _resolve_cron_dir(workspace, locked=locked)
        jobs_file = _expand_path(d.get("jobs_file")) or base / "jobs.yaml"
        system_file = _expand_path(d.get("system_file")) or base / "system.yaml"
        gate_plugins_dir = _expand_path(d.get("gate_plugins_dir")) or base / "gates"
        if locked and workspace is not None:
            root = workspace_config_dir(workspace)
            if not _is_within(base, root):
                # The subtree itself leaves the workspace — a symlinked
                # config/cron, say. No substitution fixes that, since every
                # default is derived from it, so refuse to run rather than read
                # cron config from a directory outside the reviewed tree.
                raise ConfigError(
                    f"lockdown: the cron directory {base} resolves outside the "
                    f"tracked config subtree {root}. A locked instance must read "
                    f"its cron config, and import its gate plugins, only from the "
                    f"reviewed workspace."
                )
            jobs_file = _locked_cron_path(jobs_file, base / "jobs.yaml", root, "jobs_file")
            system_file = _locked_cron_path(system_file, base / "system.yaml", root, "system_file")
            gate_plugins_dir = _locked_cron_path(
                gate_plugins_dir, base / "gates", root, "gate_plugins_dir",
            )
        return cls(
            jobs_file=jobs_file,
            system_file=system_file,
            gate_plugins_dir=gate_plugins_dir,
            delivery_debounce_seconds=_delivery_debounce(d.get("delivery_debounce_seconds")),
            delivery_min_interval_seconds=_delivery_min_interval(
                d.get("delivery_min_interval_seconds"),
            ),
        )


@dataclass
class WorkspaceSyncConfig:
    """Git-backed sync of the workspace from a remote (the config repo).

    Opt-in. When enabled, the daemon periodically ``git pull --ff-only``s the
    workspace so config changes reviewed & merged via PR on the remote land on
    the instance and hot-reload. The remote/branch come from git itself; only the
    cadence and enablement live here.
    """

    enabled: bool = False
    branch: str = ""               # empty → git's default (current tracking branch)
    # How often the daemon pulls. This is also the upper bound on how long a
    # merged config change takes to reach the instance, since the pull is what
    # applies it, so it is deliberately short; a fetch that finds nothing new is
    # one round trip. Raise it for a large fleet pointed at one repo.
    interval_minutes: int = 1
    validate: bool = True          # validate the pulled bundle before applying
    # Treat an unset required ${VAR} in the pulled bundle as invalid. On by
    # default: the daemon refuses to load such a config, so merging it only
    # defers the failure to the next restart. Configurable because a shared repo
    # can introduce a ${VAR} that this particular box legitimately does not set,
    # and the alternative is a machine whose every sync fails until someone
    # notices.
    strict_env: bool = True

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> WorkspaceSyncConfig:
        return cls(
            enabled=d.get("enabled", False),
            branch=str(d.get("branch", "") or ""),
            interval_minutes=d.get("interval_minutes", 1),
            validate=d.get("validate", True),
            strict_env=d.get("strict_env", True),
        )


@dataclass
class BackupConfig:
    """Scheduled backup of Nerve state to a local directory.

    Opt-in: set ``target_dir`` to an external mount or a synced directory
    (the off-box copy is what protects against a disk failure) and flip
    ``enabled`` on. A bundle is a single ``nerve-backup-<host>-<ts>.tar.zst``
    file produced by :mod:`nerve.backup`. The scheduled task notifies on
    failure (silent backups that fail are worse than none).
    """

    enabled: bool = False            # opt-in; set target_dir first
    target_dir: str = ""             # e.g. /mnt/backup/nerve or a synced dir
    interval_hours: int = 24
    retention_count: int = 7
    include_workspace: bool = True
    workspace_excludes: list[str] = field(default_factory=list)  # extra globs
    notify_on_failure: bool = True   # high-priority notify
    notify_on_success: bool = False  # low-priority digest line

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> BackupConfig:
        return cls(
            enabled=d.get("enabled", False),
            target_dir=_setting_str(d.get("target_dir")),
            interval_hours=d.get("interval_hours", 24),
            retention_count=d.get("retention_count", 7),
            include_workspace=d.get("include_workspace", True),
            workspace_excludes=_str_list(d.get("workspace_excludes")),
            notify_on_failure=d.get("notify_on_failure", True),
            notify_on_success=d.get("notify_on_success", False),
        )


DEFAULT_PLATFORM_ACTIVITY_SOCKET = "/run/nerve/guestd.sock"


@dataclass
class PlatformConfig:
    """Reporting this instance's activity to the platform that runs it.

    A platform that parks idle machines, and wakes them for scheduled work,
    can offer a local activity socket: HTTP on a Unix socket, through which
    Nerve says how many turns run, how many clients are connected, when the
    next scheduled task is due, and which background work must keep the
    machine awake. Reporting is on only when ``activity_socket`` exists when
    the gateway starts; ``""`` switches it off. Read once at startup. The
    reporter holds the interval to 5-300 s and the lease lifetime to
    10-3600 s. See docs/platform-activity.md.
    """

    # Resolved when the config is built, not when the class is defined, so a
    # test suite can keep every instance it builds away from a real socket.
    activity_socket: str = field(default_factory=lambda: DEFAULT_PLATFORM_ACTIVITY_SOCKET)
    activity_interval_seconds: int = 30
    lease_ttl_seconds: int = 120

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> PlatformConfig:
        # Blank (or null) is the documented way to switch reporting off, so it
        # stays blank instead of falling back to the default path.
        socket = str(d.get("activity_socket", DEFAULT_PLATFORM_ACTIVITY_SOCKET) or "").strip()
        return cls(
            activity_socket=os.path.expanduser(socket) if socket else "",
            activity_interval_seconds=d.get("activity_interval_seconds", 30),
            lease_ttl_seconds=d.get("lease_ttl_seconds", 120),
        )


@dataclass
class ReviewLoopLegConfig:
    """Engine/model/effort defaults for one review-loop role."""

    engine: str = "claude-workflow"
    model: str = ""    # "" = backend default (agent.model / codex.model / antigravity.model)
    effort: str = ""   # "" = source default

    @classmethod
    @_coerced
    def from_dict(cls, d: dict, default_engine: str) -> ReviewLoopLegConfig:
        engine = str(d.get("engine", default_engine))
        if engine not in ("claude-workflow", "codex-ultracode", "antigravity-agent"):
            raise ValueError(
                "review_loop leg engine must be 'claude-workflow', "
                f"'codex-ultracode' or 'antigravity-agent', got {engine!r}"
            )
        return cls(
            engine=engine,
            model=d.get("model", ""),
            effort=d.get("effort", ""),
        )


@dataclass
class ReviewLoopConfig:
    """Deterministic implement→verify loops composed of workflow runs.

    An implementer leg works toward a Goal prompt; a verifier leg judges
    the workspace against Verifier criteria and returns a structured
    verdict; the server-side controller iterates until pass or caps
    (iterations, dollars, no-progress). See docs/review-loops.md.
    """

    enabled: bool = True
    implementer: ReviewLoopLegConfig = field(
        default_factory=lambda: ReviewLoopLegConfig(engine="claude-workflow"),
    )
    # Cross-vendor verification by default: a different model family has
    # decorrelated blind spots and no self-preference toward the
    # implementer's work. Falls back to claude/claude when codex is not
    # configured (checked at loop creation, not here).
    verifier: ReviewLoopLegConfig = field(
        default_factory=lambda: ReviewLoopLegConfig(engine="codex-ultracode"),
    )
    max_iterations: int = 3            # per-loop default; hard code ceiling 8
    default_budget_usd: float = 10.0
    min_leg_budget_usd: float = 0.5    # never start a leg with less than this
    verifier_reserve_fraction: float = 0.15  # held back so the last attempt is always verified
    criteria_adoption: str = "no"      # no | ask | auto (verifier-proposed criteria)
    max_new_criteria_per_iteration: int = 3
    max_discovered_criteria: int = 12
    discovery_grace_rounds: int = 2
    auto_reissue_implementer: bool = False  # restart recovery: re-issue interrupted implementer legs
    escalation_reproposals: int = 2    # re-file expired/dismissed decision cards this many times
    verifier_sandbox: str = "workspace-write"  # codex verifier legs (isolation vs test-writes)
    reconcile_interval_seconds: int = 600

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> ReviewLoopConfig:
        adoption = d.get("criteria_adoption", "no")
        if adoption is False:
            adoption = "no"  # YAML parses an unquoted `no` as boolean False
        # Normalized, not coerced: this one is a closed set, so the value is
        # lowered and checked here rather than left to the scalar coercer.
        adoption = str(adoption).lower()
        if adoption not in ("no", "ask", "auto"):
            raise ValueError(
                "review_loop.criteria_adoption must be 'no', 'ask' or "
                f"'auto', got {adoption!r}"
            )
        return cls(
            enabled=d.get("enabled", True),
            implementer=ReviewLoopLegConfig.from_dict(
                d.get("implementer", {}) or {}, "claude-workflow",
            ),
            verifier=ReviewLoopLegConfig.from_dict(
                d.get("verifier", {}) or {}, "codex-ultracode",
            ),
            max_iterations=d.get("max_iterations", 3),
            default_budget_usd=d.get("default_budget_usd", 10.0),
            min_leg_budget_usd=d.get("min_leg_budget_usd", 0.5),
            verifier_reserve_fraction=d.get("verifier_reserve_fraction", 0.15),
            criteria_adoption=adoption,
            max_new_criteria_per_iteration=d.get("max_new_criteria_per_iteration", 3),
            max_discovered_criteria=d.get("max_discovered_criteria", 12),
            discovery_grace_rounds=d.get("discovery_grace_rounds", 2),
            auto_reissue_implementer=d.get("auto_reissue_implementer", False),
            escalation_reproposals=d.get("escalation_reproposals", 2),
            verifier_sandbox=d.get("verifier_sandbox", "workspace-write"),
            reconcile_interval_seconds=d.get("reconcile_interval_seconds", 600),
        )


@dataclass
class WorkflowRunsConfig:
    """Budget-capped multi-agent workflow runs.

    A workflow run wraps a dedicated agent session (Claude harness
    Workflow tool, Codex Ultracode, or one Antigravity agent) in a
    dollar budget enforced from Nerve's own usage metering, with
    run-scoped kill and a durable journal directory under ``runs_dir``.
    """

    enabled: bool = True
    # Root for per-run journal dirs: <runs_dir>/<run-id>/{run.json,events.ndjson,result.md}
    runs_dir: Path = field(default_factory=lambda: paths.nerve_path("workflow-runs"))
    # Budget monitor cadence. Spend is re-metered (recorded turn costs +
    # live in-flight estimate) every interval.
    poll_interval_seconds: int = 60
    # Fraction of budget_usd at which a one-time warning notification fires.
    warn_fraction: float = 0.8
    # After a graceful stop request at 100% budget, how long to wait before
    # force-discarding the session's client (which kills its subprocess).
    kill_grace_seconds: int = 30
    # Runs dispatched concurrently; excess queues in status 'pending'.
    # Each running workflow occupies one agent.max_concurrent slot for the
    # duration of its turn — keep this well below that limit.
    max_concurrent_runs: int = 2
    # Whether workflow_run_start may launch runs without a budget. Budget
    # enforcement is the point of this surface, so default is False.
    allow_unbudgeted: bool = False
    # Review loops (implement→verify cycles) — nested feature config.
    review_loop: ReviewLoopConfig = field(default_factory=ReviewLoopConfig)

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> WorkflowRunsConfig:
        # Raw values through: an eager cast here happens before interpolated
        # strings are converted, and `bool("false")` is already True. That
        # matters most for allow_unbudgeted, whose whole job is to refuse
        # runs that would spend without a cap.
        return cls(
            enabled=d.get("enabled", True),
            runs_dir=_expand_path(d.get("runs_dir")) or paths.nerve_path("workflow-runs"),
            poll_interval_seconds=d.get("poll_interval_seconds", 60),
            warn_fraction=d.get("warn_fraction", 0.8),
            kill_grace_seconds=d.get("kill_grace_seconds", 30),
            max_concurrent_runs=d.get("max_concurrent_runs", 2),
            allow_unbudgeted=d.get("allow_unbudgeted", False),
            review_loop=ReviewLoopConfig.from_dict(d.get("review_loop", {}) or {}),
        )


@dataclass
class HouseOfAgentsConfig:
    """Deprecated — houseofagents was retired in favor of workflow runs.

    Kept only so existing ``config.yaml`` files with a ``houseofagents:``
    block keep parsing, and so ``enabled`` can gate visibility of the
    ``hoa_*`` deprecation stub tools (``nerve/agent/tools/handlers/hoa.py``).
    Every other legacy key (default_mode, default_agents, use_cli, ...) is
    ignored. Use ``workflows:`` / the ``workflow_run_*`` tools instead —
    see ``docs/workflow-runs.md``.
    """

    enabled: bool = False

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> HouseOfAgentsConfig:
        return cls(enabled=d.get("enabled", False))


@dataclass
class SessionSpawnConfig:
    """Limits of the sessions that the agent starts with ``session_create``
    (see docs/agent-sessions.md). Read live: a reload takes effect at the
    next tool call.

    Budgets are dollars of recorded spend. The engine records the cost of a
    turn when the turn ends, so the budgets are checked when a turn is
    admitted, and one turn can spend past them; the turn time limit bounds
    one turn.
    """

    enabled: bool = True
    # How deep spawned sessions nest: 1 means that a spawned session cannot
    # start sessions of its own.
    max_depth: int = 1
    # Spawned sessions of one caller that run a turn at the same time.
    max_running_per_caller: int = 4
    # Spawned sessions of the instance that run a turn at the same time.
    max_running: int = 8
    # Sessions that one caller can start in 24 hours.
    max_created_per_caller_per_day: int = 50
    # Turns (the first message and each session_send) of one spawned session.
    max_turns_per_session: int = 20
    # Wall-clock limit of one turn, from when it starts to run.
    default_turn_timeout_seconds: int = 2700
    max_turn_timeout_seconds: int = 7200
    # A turn that has not started this long after its message is cancelled.
    max_queue_seconds: int = 900
    # The longest wait of one session_wait call. It is also kept 60 s below
    # the runtime's limit for one tool call (about an hour by default); to
    # wait longer, the agent calls again.
    max_wait_seconds: int = 3600
    # The budget of a spawned session when the caller gives none, and the
    # most that a caller can give.
    default_budget_usd: float = 10.0
    max_budget_usd: float = 500.0
    # The recorded spend of all the sessions that one caller started, plus
    # what their running turns may still spend, is kept at or below this.
    max_caller_budget_usd: float = 500.0
    # The same for all spawned sessions of the agent: what they spent in the
    # last 24 hours, plus what their running turns may still spend.
    max_daily_budget_usd: float = 1000.0

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> SessionSpawnConfig:
        def _int(key: str, default: int, floor: int) -> int:
            value = _lenient_int(d.get(key), default, label=f"sessions.spawn.{key}")
            return max(floor, value)

        def _usd(key: str, default: float) -> float:
            value = _lenient_float(d.get(key), default, label=f"sessions.spawn.{key}")
            # NaN, infinity and values <= 0 give the default.
            return value if math.isfinite(value) and value > 0 else default

        return cls(
            enabled=d.get("enabled", True),
            max_depth=_int("max_depth", 1, 0),
            max_running_per_caller=_int("max_running_per_caller", 4, 1),
            max_running=_int("max_running", 8, 1),
            max_created_per_caller_per_day=_int("max_created_per_caller_per_day", 50, 1),
            max_turns_per_session=_int("max_turns_per_session", 20, 1),
            default_turn_timeout_seconds=_int("default_turn_timeout_seconds", 2700, 60),
            max_turn_timeout_seconds=_int("max_turn_timeout_seconds", 7200, 60),
            max_queue_seconds=_int("max_queue_seconds", 900, 10),
            max_wait_seconds=_int("max_wait_seconds", 3600, 0),
            default_budget_usd=_usd("default_budget_usd", 10.0),
            max_budget_usd=_usd("max_budget_usd", 500.0),
            max_caller_budget_usd=_usd("max_caller_budget_usd", 500.0),
            max_daily_budget_usd=_usd("max_daily_budget_usd", 1000.0),
        )


@dataclass
class SessionsConfig:
    archive_after_days: int = 30
    interactive_archive_after_hours: int = 0  # Interactive (web/telegram/…) sessions auto-close after this many idle hours (0 = disabled; opt in via config). Starred sessions are exempt and never auto-close.
    max_sessions: int = 500
    cron_session_mode: str = "per_run"  # "per_run" or "reuse"
    memorize_interval_minutes: int = 30  # Background memorization sweep interval
    sticky_period_minutes: int = 120  # Reuse session if active within this window
    client_idle_timeout_minutes: int = 60  # Auto-disconnect clients idle longer than this (0 = disabled)
    star_project_hook: bool = False  # opt-in; fire an internal agent turn on star/unstar transition
    # Rows per sidebar request; caps the conversation feed and sizes one lazy Archived/System page (0 = unlimited, starred exempt).
    sidebar_page_size: int = 50
    # Days a pending plan puts its session in the sidebar's "Needs you" group, counted from the proposal (0 = no limit). The Plans page still lists older plans.
    plan_attention_days: int = 7
    # The sessions that the agent starts with session_create.
    spawn: SessionSpawnConfig = field(default_factory=SessionSpawnConfig)

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> SessionsConfig:
        return cls(
            archive_after_days=d.get("archive_after_days", 30),
            interactive_archive_after_hours=d.get("interactive_archive_after_hours", 0),
            max_sessions=d.get("max_sessions", 500),
            cron_session_mode=d.get("cron_session_mode", "per_run"),
            memorize_interval_minutes=d.get("memorize_interval_minutes", 30),
            sticky_period_minutes=d.get("sticky_period_minutes", 120),
            client_idle_timeout_minutes=d.get("client_idle_timeout_minutes", 60),
            star_project_hook=d.get("star_project_hook", False),
            sidebar_page_size=max(0, _lenient_int(d.get("sidebar_page_size"), 50)),
            plan_attention_days=max(0, _lenient_int(d.get("plan_attention_days"), 7)),
            spawn=SessionSpawnConfig.from_dict(d.get("spawn") or {}),
        )


@dataclass
class RetentionConfig:
    """Opt-in nerve.db retention: message compaction + telemetry pruning.

    Disabled by default so an upstream merge mutates no existing user's data;
    the operator opts in locally. When enabled, a background pass every
    ``interval_hours`` drops the verbose ``blocks``/``thinking`` JSON of old,
    already-memorized, non-starred, non-active messages (keeping ``content``),
    prunes append-only telemetry + file snapshots older than
    ``retention_days``, and checkpoints the WAL. The file is only shrunk by the
    explicit ``nerve db vacuum`` command (VACUUM takes a write lock).

    ``retention_full_days`` is the message-compaction window (default 30);
    ``retention_days`` is the telemetry/snapshot window (default 90). Both
    ints are clamped ``>= 1``.
    """

    enabled: bool = False
    retention_days: int = 90
    retention_full_days: int = 30
    interval_hours: int = 24

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> RetentionConfig:
        return cls(
            enabled=d.get("enabled", False),
            retention_days=max(1, _lenient_int(d.get("retention_days"), 90)),
            retention_full_days=max(1, _lenient_int(d.get("retention_full_days"), 30)),
            interval_hours=max(1, _lenient_int(d.get("interval_hours"), 24)),
        )


@dataclass
class DatabaseConfig:
    """How the daemon reaches ``nerve.db``. Both values are read at start.

    ``read_connections``: lists, statistics and scans run on this many
    read-only connections instead of the main one, so a long read holds up
    neither the other statements nor a write. ``0`` runs every read on the
    main connection. More than two rarely helps: reads that are busy building
    rows take turns on the interpreter lock.

    ``slow_statement_seconds``: a statement or a transaction that keeps a
    connection busy this long is logged with its text (never its parameters).
    ``0`` switches the log off.
    """

    read_connections: int = 2
    slow_statement_seconds: float = 3.0

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> DatabaseConfig:
        return cls(
            read_connections=max(0, _lenient_int(d.get("read_connections"), 2)),
            slow_statement_seconds=max(
                0.0, _lenient_float(d.get("slow_statement_seconds"), 3.0),
            ),
        )


EXTERNAL_VERIFICATION_REQUIRE = "require"
EXTERNAL_VERIFICATION_LOG = "log"
EXTERNAL_VERIFICATION_MODES = (EXTERNAL_VERIFICATION_REQUIRE, EXTERNAL_VERIFICATION_LOG)


@dataclass
class ExternalAuthConfig:
    """The check of the gateway's actor context in external mode.

    With ``gateway_jwks_file`` set, Nerve accepts an ``X-Nerve-Actor-Context``
    header only with a signature from a key in that local JWK Set file, and
    with claims for exactly ``tenant_id``, ``agent_id`` and the request (see
    :mod:`nerve.gateway.actor_context`). ``verification: log`` logs a failed
    check and uses the header anyway, for a first rollout. Without
    ``gateway_jwks_file``, Nerve reads the header without a check. The mode
    itself comes only from ``NERVE_AUTH_MODE``.
    """

    gateway_jwks_file: Path | None = None
    tenant_id: str = ""
    agent_id: str = ""
    verification: str = EXTERNAL_VERIFICATION_REQUIRE

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> ExternalAuthConfig:
        return cls(
            gateway_jwks_file=_expand_path(d.get("gateway_jwks_file")),
            tenant_id=str(d.get("tenant_id") or "").strip(),
            agent_id=str(d.get("agent_id") or "").strip(),
            verification=str(
                d.get("verification") or EXTERNAL_VERIFICATION_REQUIRE,
            ).strip().lower(),
        )

    def problems(self) -> list[str]:
        """Why these settings cannot check the actor context. Empty when they
        can, and when ``gateway_jwks_file`` is unset (no check).

        The key file itself is read by the verifier and by ``nerve doctor``.
        """
        if self.gateway_jwks_file is None:
            return []
        found: list[str] = []
        if not self.gateway_jwks_file.is_absolute():
            # The daemon and `nerve doctor` can start in different directories.
            found.append("auth.external.gateway_jwks_file must be an absolute path")
        for key in ("tenant_id", "agent_id"):
            value = getattr(self, key)
            try:
                canonical = str(uuid.UUID(value)) == value
            except ValueError:
                canonical = False
            if not canonical:
                found.append(f"auth.external.{key} must be a lowercase UUID")
        if self.verification not in EXTERNAL_VERIFICATION_MODES:
            found.append("auth.external.verification must be require or log")
        return found


@dataclass
class AuthConfig:
    password_hash: str = ""
    # Session-token signing secret. When unset, one is generated into nerve.db
    # on first start (nerve.migrate.ensure_jwt_secret). Read the value in force
    # through nerve.gateway.auth.effective_jwt_secret(), not this field.
    jwt_secret: str = ""
    # Web-session lifetime. This is an *idle* timeout, not a cap on a working
    # session: the gateway slides the token forward on every authenticated
    # request (see gateway/auth.py), so an actively-used browser tab is never
    # logged out mid-work. Only a tab left untouched for the whole window
    # comes back to a password prompt.
    jwt_expiry_hours: int = 720  # 30 days
    external: ExternalAuthConfig = field(default_factory=ExternalAuthConfig)

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> AuthConfig:
        return cls(
            password_hash=d.get("password_hash", ""),
            jwt_secret=d.get("jwt_secret", ""),
            jwt_expiry_hours=max(1, _lenient_int(d.get("jwt_expiry_hours"), 720)),
            external=ExternalAuthConfig.from_dict(d.get("external") or {}),
        )


@dataclass
class SetupConfig:
    """What the browser setup page may do on this instance.

    ``local_secrets``: whether the page may store a credential it is given —
    an API key, a bot token, a Telegram sign-in — in the files on this
    machine. ``False`` on an instance whose connections the operator provides
    (a model credential in the service environment, Slack through a channel
    gateway): the steps whose only purpose is to store one read "not
    available", their writes are refused, and the Model step accepts Bedrock
    or the credential from the environment. Read on every request, so a
    reload applies it. ``NERVE_SETUP_LOCAL_SECRETS=0`` in the service
    environment forces it off (one-way, like the lockdown anchor).
    """

    local_secrets: bool = True

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> SetupConfig:
        # Parsed strictly rather than left to @_coerced, which would read a
        # value it cannot parse as the default — "store credentials here".
        # See :func:`_as_local_secrets`. An absent key is the default.
        if "local_secrets" not in d:
            return cls()
        return cls(local_secrets=_as_local_secrets(d["local_secrets"]))


#: ``notifications.levels`` values: a channel gets every item, or only the
#: important ones (questions, approvals, and ``high`` or ``urgent`` items).
NOTIFY_LEVEL_ALL = "all"
NOTIFY_LEVEL_IMPORTANT = "important"
NOTIFY_LEVELS = (NOTIFY_LEVEL_ALL, NOTIFY_LEVEL_IMPORTANT)
_IMPORTANT_PRIORITIES = frozenset({"high", "urgent"})
#: The channel that gets every item whatever its level: the panel is the record.
NOTIFY_RECORD_CHANNEL = "web"
#: The names ``notifications.channels`` can list (the channels the fan-out delivers to).
NOTIFY_CHANNELS = (NOTIFY_RECORD_CHANNEL, "telegram", "slack")


def level_wants(level: str, notif_type: str, priority: str) -> bool:
    """Whether a channel at ``level`` gets an item of this type and priority:
    ``important`` gets questions, approvals, and ``high`` or ``urgent`` items."""
    if level != NOTIFY_LEVEL_IMPORTANT:
        return True
    return notif_type in ("question", "approval") or priority in _IMPORTANT_PRIORITIES


def _notification_levels(raw: Any) -> dict[str, str]:
    """``notifications.levels`` as ``{channel: level}``. An unknown level is
    logged and read as ``all``, so a typo holds nothing back."""
    if not isinstance(raw, dict):
        if raw:
            logger.warning("notifications.levels is not a mapping; every channel gets every item")
        return {}
    levels: dict[str, str] = {}
    for channel, level in raw.items():
        value = str(level or "").strip().lower()
        if value not in NOTIFY_LEVELS:
            logger.warning(
                "notifications.levels.%s: unknown level %r, using %r", channel, level, NOTIFY_LEVEL_ALL,
            )
            value = NOTIFY_LEVEL_ALL
        levels[str(channel)] = value
    return levels


@dataclass
class NotificationsConfig:
    """Async notification delivery settings."""
    channels: list[str] = field(
        default_factory=lambda: ["web", "telegram", "slack"],
    )
    # Per channel, ``all`` (the default) or ``important``: see :meth:`wants`.
    levels: dict[str, str] = field(default_factory=dict)
    telegram_chat_id: int | None = None       # Target chat; falls back to first allowed_user
    # Opt-in, default off = backward compatible. When true AND telegram_chat_id
    # is a non-private group/supergroup, that chat is DELIVERY-ONLY: notifications
    # are still sent there, but inbound messages never start an agent turn. Leave
    # false to preserve the historical behaviour where a group set as the sink
    # still responds to messages.
    delivery_only_sink: bool = False
    slack_channel_id: str = ""                # Target conversation; falls back to a literal id in slack.allow_channels
    default_expiry_hours: int = 48            # Auto-expire unanswered questions
    max_redeliveries: int = 3                 # Per-row cap on snooze/re-delivery cycles
    priority_prefixes: dict[str, str] = field(default_factory=lambda: {
        "high": "⚠️ ",
        "urgent": "🚨 ",
    })
    # Output language for <YYYY-MM-DD> / <dow:> placeholders rendered into
    # notification text: "en" (default), "ru", "de". Placeholder *parsing*
    # stays multilingual regardless, since the source a weekday was copied
    # from may be in any language. Unknown values fall back to English.
    date_locale: str = "en"

    def delivery_channels(self) -> list[str]:
        """``channels`` with the panel first when the list leaves it out. The
        panel is the record and the place to answer, so a list written
        without ``web`` (for example ``[telegram]``) still delivers there."""
        channels = list(self.channels)
        return channels if NOTIFY_RECORD_CHANNEL in channels else [NOTIFY_RECORD_CHANNEL, *channels]

    def wants(self, channel: str, notif_type: str, priority: str) -> bool:
        """Whether ``channel`` gets an item of this type and priority.

        A channel at ``important`` gets questions, approvals, and ``high`` or
        ``urgent`` items. The panel gets every item.
        """
        if channel == NOTIFY_RECORD_CHANNEL:
            return True
        return level_wants(self.levels.get(channel, NOTIFY_LEVEL_ALL), notif_type, priority)

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> NotificationsConfig:
        return cls(
            channels=d.get("channels", ["web", "telegram", "slack"]),
            levels=_notification_levels(d.get("levels")),
            telegram_chat_id=d.get("telegram_chat_id"),
            delivery_only_sink=d.get("delivery_only_sink", False),
            slack_channel_id=str(d.get("slack_channel_id") or ""),
            default_expiry_hours=d.get("default_expiry_hours", 48),
            max_redeliveries=d.get("max_redeliveries", 3),
            priority_prefixes=d.get("priority_prefixes", {
                "high": "⚠️ ",
                "urgent": "🚨 ",
            }),
            date_locale=str(d.get("date_locale", "en")),
        )


HOSTED_CHANNEL_ISSUER = "nerve-gateway"
HOSTED_CHANNEL_AUDIENCE = "nerve-channel"
_HOSTED_MAX_STREAMS = 64


@dataclass
class HostedChannelsConfig:
    """Streams from a shared channel gateway, for providers in hosted mode.

    In hosted mode (``slack.mode: hosted``) Nerve holds no provider tokens.
    Gateway replicas open streams to ``/_internal/channel/v1/stream`` on the
    gateway port, and Nerve accepts a stream only with a token that the
    gateway signs: a key from the local JWK Set file ``gateway_jwks_file``,
    ``issuer`` and ``audience``, and exactly ``tenant_id`` and ``agent_id``.
    ``max_streams`` bounds the streams open at one time; a gateway normally
    holds one per replica.
    """

    gateway_jwks_file: Path | None = None
    issuer: str = HOSTED_CHANNEL_ISSUER
    audience: str = HOSTED_CHANNEL_AUDIENCE
    tenant_id: str = ""
    agent_id: str = ""
    max_streams: int = 8

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> HostedChannelsConfig:
        return cls(
            gateway_jwks_file=_expand_path(d.get("gateway_jwks_file")),
            issuer=str(d.get("issuer") or HOSTED_CHANNEL_ISSUER).strip(),
            audience=str(d.get("audience") or HOSTED_CHANNEL_AUDIENCE).strip(),
            tenant_id=str(d.get("tenant_id") or "").strip(),
            agent_id=str(d.get("agent_id") or "").strip(),
            max_streams=d.get("max_streams", 8),
        )

    def problems(self) -> list[str]:
        """Why these settings cannot authenticate a stream. Empty when they can.

        The key file itself is read by the stream verifier and by ``nerve doctor``.
        """
        found: list[str] = []
        if self.gateway_jwks_file is None:
            found.append("channels.hosted.gateway_jwks_file must name the gateway's public key file")
        elif not self.gateway_jwks_file.is_absolute():
            # The daemon and `nerve doctor` can start in different directories.
            found.append("channels.hosted.gateway_jwks_file must be an absolute path")
        if not self.issuer:
            found.append("channels.hosted.issuer must not be empty")
        if not self.audience:
            found.append("channels.hosted.audience must not be empty")
        for key in ("tenant_id", "agent_id"):
            value = getattr(self, key)
            try:
                canonical = str(uuid.UUID(value)) == value
            except ValueError:
                canonical = False
            if not canonical:
                found.append(f"channels.hosted.{key} must be a lowercase UUID")
        if not 1 <= self.max_streams <= _HOSTED_MAX_STREAMS:
            found.append(
                f"channels.hosted.max_streams must be from 1 to {_HOSTED_MAX_STREAMS}",
            )
        return found


@dataclass
class ChannelsConfig:
    """Global channel settings."""

    hosted: HostedChannelsConfig = field(default_factory=HostedChannelsConfig)

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> ChannelsConfig:
        return cls(hosted=HostedChannelsConfig.from_dict(d.get("hosted") or {}))


@dataclass
class DockerConfig:
    """Docker deployment settings."""

    extra_mounts: list[str] = field(default_factory=list)  # e.g. ["~/code:/code"]

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> DockerConfig:
        return cls(
            extra_mounts=d.get("extra_mounts", []),
        )


@dataclass
class ProxyConfig:
    """CLIProxyAPI — optional local proxy for routing API calls through Claude Code OAuth."""

    enabled: bool = False
    port: int = 8317
    host: str = "127.0.0.1"
    binary_path: Path = field(default_factory=lambda: paths.nerve_path("bin", "cli-proxy-api"))
    auth_dir: Path = field(default_factory=lambda: paths.nerve_path("cli-proxy-auth"))
    api_key: str = "sk-nerve-local-proxy"   # local-only auth between Nerve and the proxy
    log_file: Path = field(default_factory=lambda: paths.nerve_path("proxy.log"))

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> ProxyConfig:
        return cls(
            enabled=d.get("enabled", False),
            port=d.get("port", 8317),
            host=d.get("host", "127.0.0.1"),
            binary_path=_expand_path(d.get("binary_path")) or paths.nerve_path("bin", "cli-proxy-api"),
            auth_dir=_expand_path(d.get("auth_dir")) or paths.nerve_path("cli-proxy-auth"),
            api_key=d.get("api_key", "sk-nerve-local-proxy"),
            log_file=_expand_path(d.get("log_file")) or paths.nerve_path("proxy.log"),
        )


@dataclass
class OllamaConfig:
    """Local Ollama server — exposes its models as selectable chat models.

    Ollama speaks an OpenAI-compatible API (``/v1``), not the Anthropic
    Messages API the Claude Agent SDK uses. So Ollama models are routed
    through the bundled CLIProxyAPI, which translates Anthropic ↔ OpenAI
    and is registered with Ollama as an ``openai-compatibility`` upstream.

    Requirement: this only takes effect when the proxy is also enabled
    (``proxy.enabled: true``) — the proxy is the translation layer. When
    ``enabled`` is true but the proxy is off, Ollama models are not offered
    (a warning is logged at startup).

    Models are auto-discovered at runtime from Ollama's native
    ``GET /api/tags`` endpoint, so whatever you have pulled locally shows
    up in the model picker with no extra config.
    """

    enabled: bool = False
    host: str = "127.0.0.1"
    port: int = 11434

    @property
    def base_url(self) -> str:
        """Native Ollama base URL (used for ``/api/tags`` discovery)."""
        return f"http://{self.host}:{self.port}"

    @property
    def openai_base_url(self) -> str:
        """OpenAI-compatible base URL (registered as a proxy upstream)."""
        return f"http://{self.host}:{self.port}/v1"

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> OllamaConfig:
        return cls(
            enabled=d.get("enabled", False),
            host=d.get("host", "127.0.0.1"),
            port=d.get("port", 11434),
        )


@dataclass
class McpEndpointConfig:
    """Nerve's own MCP server endpoint (Nerve-as-MCP-server).

    Exposes the Nerve tool registry to external MCP clients (Codex,
    Claude Code, Cursor) over Streamable HTTP, mounted at ``path`` inside
    the gateway. Off by default; flip ``enabled=true`` in config.local.yaml
    to advertise the endpoint. Authenticates with the existing JWT
    (``config.auth.jwt_secret``) — same token mechanism as the web UI.

    Not to be confused with :class:`McpServerConfig`, which configures
    *external* MCP servers that Nerve connects to as a client.
    """

    enabled: bool = False
    path: str = "/mcp/v1"
    include_hoa: bool = False   # Expose the deprecated hoa_* stub tools to external clients

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> McpEndpointConfig:
        return cls(
            enabled=d.get("enabled", False),
            path=str(d.get("path", "/mcp/v1")),
            include_hoa=d.get("include_hoa", False),
        )


@dataclass
class McpAppsConfig:
    """MCP Apps host (MCP extension ``io.modelcontextprotocol/ui``).

    With ``enabled`` on, the web chat shows the interactive view that a tool
    of a third-party MCP server links to, inside the message, and draws the
    ```widget blocks of an answer. Both run in a frame whose document the
    gateway serves from its own address with a policy that takes the
    document's origin away, so that it shares none with the web UI (see
    nerve/gateway/mcp_apps_sandbox.py). Views: Claude backend only. Off by
    default; see docs/mcp-apps.md.

    Not to be confused with :class:`McpServerConfig` (the servers themselves)
    or :class:`McpEndpointConfig` (Nerve as an MCP server).
    """

    enabled: bool = False

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> McpAppsConfig:
        return cls(enabled=d.get("enabled", False))


#: The refused viewer origins that this process logged already: a config is
#: built again at every reload.
_refused_viewer_origins: set[str] = set()


def _viewer_origin(value: Any) -> str:
    """``value`` as the origin of the artifact viewer, in lower case, or
    ``""`` when it is not one.

    An origin is ``http://`` or ``https://``, a host and an optional port,
    with the rules of ``gateway.public_url`` (a ``/`` at the end is
    dropped). A refused value gives ``""`` and one warning: then the web chat
    shows each published artifact as a link, and nothing stops. A value that
    still holds a ``${VAR}`` reference gives ``""`` without a warning.
    """
    origin = "" if value is None else str(value).strip()
    if not origin or "${" in origin:
        return ""
    address = origin.rstrip("/")
    match = _PUBLIC_URL_RE.fullmatch(address)
    if match and (match["port"] is None or 0 < int(match["port"]) <= 65535):
        return address.lower()
    if origin not in _refused_viewer_origins:
        _refused_viewer_origins.add(origin)
        logger.warning(
            "artifacts.viewer_origin must be an origin: http:// or https://, a "
            "host name or an IP address, an optional port, and nothing after "
            "it; the web chat shows published artifacts as links",
        )
    return ""


def upload_origin(value: str) -> tuple[str, str, int] | None:
    """The origin of an absolute ``http`` or ``https`` address as
    ``(scheme, host, port)``, or None.

    The rules, for an entry of ``artifacts.upload_origins`` and for an upload
    link alike: the address is parsed with :func:`urllib.parse.urlsplit`; it
    has no user information; the scheme and the host are in lower case; one
    dot at the end of the host is dropped; the host is ASCII; the port is the
    one of the address, else 443 for ``https`` and 80 for ``http``.
    """
    from urllib.parse import urlsplit

    if not isinstance(value, str) or any(c.isspace() for c in value):
        return None
    try:
        parts = urlsplit(value)
        port = parts.port
    except ValueError:
        return None
    scheme = parts.scheme.lower()
    host = (parts.hostname or "").rstrip(".") if parts.hostname and not parts.hostname.endswith("..") else ""
    if scheme not in ("https", "http") or not host or "@" in parts.netloc or not host.isascii():
        return None
    return scheme, host.lower(), port if port is not None else (443 if scheme == "https" else 80)


def _upload_origins(value: Any) -> tuple[str, ...]:
    """``artifacts.upload_origins``: a list, or one text with the origins
    separated by commas (the ``${VAR}`` form). Each entry is an ``https`` or
    an ``http`` origin and nothing more, for any host. The platform sets the
    list, and its upload service can be on a private address that the
    machine reaches in plain ``http``. Any other entry stops the start with
    :class:`ConfigError`."""
    if value is None or value == "":
        return ()
    items = value.split(",") if isinstance(value, str) else value
    if not isinstance(items, (list, tuple)):
        raise ConfigError("artifacts.upload_origins must be a list of origins")
    origins: list[str] = []
    for item in items:
        text = str(item).strip().rstrip("/") if item is not None else ""
        if not text:
            continue
        origin = upload_origin(text)
        if origin is None or text.count("/") != 2 or "?" in text or "#" in text:
            raise ConfigError(
                f"artifacts.upload_origins: {text!r} is not an origin "
                "(https://host[:port] or http://host[:port], nothing after it)",
            )
        scheme, host, port = origin
        origins.append(f"{scheme}://{f'[{host}]' if ':' in host else host}:{port}")
    return tuple(dict.fromkeys(origins))


@dataclass
class ArtifactsConfig:
    """Artifacts: static bundles of workspace files that a person sees.

    With ``preview`` on, the web chat has a Preview tab in its side panel. It
    shows an HTML page, a folder with an ``index.html``, an image, a Markdown
    file or a CSV file of the workspace, in the sandbox frame that widgets
    use, with no network; a file of these kinds that the agent sends with
    ``send_file`` shows the same page under its card, and the system prompt
    tells the model so. The
    gateway serves the sandbox document for it, in local mode and in external
    mode. MCP App views and widgets keep their own switch (``mcp_apps``).
    Off by default; see docs/web-ui.md.

    With ``publish`` on, in external mode only, the agent has the tool
    ``publish_artifact`` and the Preview tab has a Publish button: both send
    a bundle to the platform through the artifacts MCP server
    (``nerve/artifacts/publish.py``). ``viewer_origin`` is the scheme and
    host of the viewer of the platform: the web chat shows a published
    artifact in a frame only when its address has exactly this origin.
    ``upload_origins`` is the list of origins of the object
    store: the runtime sends file bytes only to an upload link of one of
    them, and publishes nothing while the list is empty.
    """

    preview: bool = False
    publish: bool = False
    viewer_origin: str = ""
    # The origins of the object store to which the runtime may send file
    # bytes, each as ``scheme://host:port`` (``upload_origin``).
    upload_origins: tuple[str, ...] = ()

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> ArtifactsConfig:
        return cls(
            preview=d.get("preview", False),
            publish=d.get("publish", False),
            viewer_origin=_viewer_origin(d.get("viewer_origin")),
            upload_origins=_upload_origins(d.get("upload_origins")),
        )


@dataclass
class ExternalAgentTargetConfig:
    """One configured external agent (Codex, Claude Code, ...).

    Populated by the bootstrap wizard's ``_step_external_agents`` step
    and read by :class:`nerve.external_agents.sync_service.SyncService`
    every interval to keep the agent's memory files in sync with the
    workspace identity files.

    Bearer credentials are deliberately not persisted here. A legacy
    ``token`` field is accepted on read for compatibility, discarded, and
    omitted from every subsequent write.
    """

    name: str                                  # registry key: "codex" | "claude-code" | ...
    enabled: bool = True
    token: str = ""                            # deprecated; never persisted

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> ExternalAgentTargetConfig:
        return cls(
            name=str(d.get("name", "")),
            enabled=d.get("enabled", True),
            token="",
        )

    def to_dict(self) -> dict:
        return {"name": self.name, "enabled": self.enabled}


@dataclass
class ExternalAgentsConfig:
    """Configuration for the external-agents bootstrap + sync subsystem.

    The bootstrap wizard writes one :class:`ExternalAgentTargetConfig`
    per agent selected, plus the global conflict policy chosen for
    pre-existing files. The sync service iterates ``targets`` every
    ``sync_interval_minutes`` and re-renders that agent's memory
    bundle when any source file changes.

    ``conflict_policy`` controls how :class:`nerve.external_agents.writer.ConfigWriter`
    handles paths that already exist when the wizard's apply step runs:
    ``backup`` (default) saves a ``.nerve-backup-<ts>`` copy then
    overwrites; ``skip`` leaves the existing file alone; ``merge`` is
    only meaningful for JSON files (used by Claude Code's settings.json).
    """

    enabled: bool = True
    sync_interval_minutes: int = 15
    conflict_policy: str = "backup"            # "backup" | "skip" | "merge"
    targets: list[ExternalAgentTargetConfig] = field(default_factory=list)

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> ExternalAgentsConfig:
        raw_targets = d.get("targets", [])
        targets: list[ExternalAgentTargetConfig] = []
        if isinstance(raw_targets, list):
            for raw in raw_targets:
                if isinstance(raw, dict) and raw.get("name"):
                    targets.append(ExternalAgentTargetConfig.from_dict(raw))
        return cls(
            enabled=d.get("enabled", True),
            sync_interval_minutes=d.get("sync_interval_minutes", 15),
            conflict_policy=str(d.get("conflict_policy", "backup")),
            targets=targets,
        )


_CODEX_APPROVAL_POLICIES = ("never", "on-request", "untrusted")
_CODEX_SANDBOX_MODES = ("read-only", "workspace-write", "danger-full-access")

# $/1M tokens; cached input bills at the discounted rate. Config values
# under codex.pricing REPLACE entries per model key (dict deep-merge).
# The long-context tier (requests above 272K input tokens bill 2x input /
# 1.5x output) is not modelled: the app-server reports usage per turn,
# not per request, so the threshold cannot be attributed.
_DEFAULT_CODEX_PRICING: dict[str, dict[str, float]] = {
    "gpt-6.3-astra":  {"input": 8.0,  "cached_input": 0.4,  "output": 40.0},
    "gpt-6.2-astra":  {"input": 8.0,  "cached_input": 0.4,  "output": 40.0},
    "gpt-6.2-sol":    {"input": 2.0,  "cached_input": 0.1,  "output": 10.0},
    "gpt-6.1-terra":  {"input": 1.0,  "cached_input": 0.05, "output": 5.0},
    "gpt-6-luna":     {"input": 0.1,  "cached_input": 0.01, "output": 0.5},
    "gpt-6-astra":    {"input": 10.0, "cached_input": 1.0,  "output": 50.0},
    "gpt-5.6-sol":    {"input": 5.0,  "cached_input": 0.5,  "output": 30.0},
    "gpt-5.6-terra":  {"input": 2.5,  "cached_input": 0.25, "output": 15.0},
    "gpt-5.6-luna":   {"input": 1.0,  "cached_input": 0.1,  "output": 6.0},
    # Daybreak Blue and Daybreak Red through an inference gateway that serves
    # Amazon Bedrock (Global Standard rates). Bedrock also bills cache writes, at
    # 1.25x input; the cost does not include them.
    "gpt-daybreak-blue-6-sol":    {"input": 2.0,  "cached_input": 0.2,  "output": 10.0},
    "gpt-daybreak-blue-6-luna":   {"input": 0.1,  "cached_input": 0.01, "output": 0.5},
    "gpt-daybreak-blue-5.6-sol":  {"input": 4.0,  "cached_input": 0.4,  "output": 20.0},
    "gpt-daybreak-red-5.6-cyber": {"input": 12.5, "cached_input": 1.25, "output": 75.0},
}

# The OpenAI models of the composer's model menu when ``codex.models`` is
# unset: the newest model of each tier, largest first. Update it when a tier
# gets a new model. A model shows only when the account's catalog serves it,
# hidden entries included. The catalog serves GPT-6.2 only to codex-cli
# 0.166.0 or newer, and the catalog of codex-cli 0.155.1 has none of these
# models, so its menu shows only ``codex.model``. Codex bundles GPT-6.3 Astra
# from codex-cli 0.177.3; in endpoint mode, Nerve adds its catalog entry for
# an older CLI. See ``TESTED_CLI_VERSION`` in
# nerve/agent/backends/codex/backend.py. After them, the newest Daybreak
# Blue model of each tier, then Daybreak Red: only an inference endpoint
# (``codex.base_url``) serves them, and Nerve adds their catalog entries in
# endpoint mode (nerve/agent/backends/codex/gateway_models.py).
_DEFAULT_CODEX_MODELS: tuple[str, ...] = (
    "gpt-6.3-astra",
    "gpt-6.2-sol",
    "gpt-6.1-terra",
    "gpt-6-luna",
    "gpt-daybreak-blue-6-sol",
    "gpt-daybreak-blue-6-luna",
    "gpt-daybreak-red-5.6-cyber",
)


def _codex_models(raw: Any) -> list[str]:
    """``codex.models``: unset → built-in list; ``[]`` → only ``codex.model``."""
    if raw is None:
        return list(_DEFAULT_CODEX_MODELS)
    if isinstance(raw, str):
        raw = [raw]
    if not isinstance(raw, (list, tuple)):
        return list(_DEFAULT_CODEX_MODELS)
    out: list[str] = []
    for item in raw:
        name = str(item or "").strip()
        if name and name not in out:
            out.append(name)
    return out


@dataclass
class UltracodeConfig:
    """Managed Ultracode plugin inside Nerve's isolated Codex home."""

    enabled: bool = False
    auto_install: bool = True
    repository: str = "https://github.com/just-every/plugin-ultracode.git"
    # Reviewed upstream revision. Upgrades are explicit config/code changes;
    # the plugin's own daily marketplace refresh is always disabled.
    revision: str = "9dde0086e983413016bf62ab96ba6bb17b599fae"
    version: str = "0.3.0+codex.20260601143116"
    # Expose completed and in-flight journals through Nerve's authenticated,
    # read-only dashboard.  This is deliberately separate from ``ui`` below:
    # upstream's detached Node server has unauthenticated mutation endpoints.
    dashboard: bool = False
    ui: bool = False
    default_transport: str = "exec"
    max_concurrency: int = 2
    default_token_budget: int = 250_000
    max_agents: int = 8

    @classmethod
    @_coerced
    def from_dict(cls, raw: dict | None) -> "UltracodeConfig":
        d = raw or {}
        return cls(
            enabled=d.get("enabled", False),
            auto_install=d.get("auto_install", True),
            repository=str(d.get("repository") or cls.repository),
            revision=str(d.get("revision") or cls.revision),
            version=str(d.get("version") or cls.version),
            dashboard=d.get("dashboard", False),
            ui=d.get("ui", False),
            default_transport=str(d.get("default_transport") or "exec"),
            max_concurrency=_lenient_int(d.get("max_concurrency"), 2),
            default_token_budget=_lenient_int(
                d.get("default_token_budget"), 250_000,
            ),
            max_agents=_lenient_int(d.get("max_agents"), 8),
        )

    def validate(self) -> list[str]:
        problems: list[str] = []
        if not re.fullmatch(r"[0-9a-f]{40}", self.revision):
            problems.append("codex.ultracode.revision must be a pinned 40-char git SHA")
        if self.default_transport not in ("exec", "app-server"):
            problems.append(
                "codex.ultracode.default_transport must be 'exec' or 'app-server'"
            )
        if not 1 <= self.max_concurrency <= 16:
            problems.append("codex.ultracode.max_concurrency must be in [1, 16]")
        if self.default_token_budget < 1:
            problems.append("codex.ultracode.default_token_budget must be positive")
        if not 1 <= self.max_agents <= 1000:
            problems.append("codex.ultracode.max_agents must be in [1, 1000]")
        return problems


@dataclass
class CodexConfig:
    """OpenAI Codex backend (``codex app-server``) settings.

    Active only when ``agent.backend`` / ``agent.cron_backend`` is
    "codex" (or a session was created on it). See
    docs/plans/codex-backend.md.
    """

    bin_path: str = "codex"                 # PATH-resolved codex binary
    min_version: str = "0.153.1"            # inclusive tested protocol range
    max_version: str = "0.178.0"            # exclusive
    home_dir: str = field(default_factory=lambda: str(paths.nerve_path("codex")))  # isolated CODEX_HOME (auth/config/sessions)
    model: str = "gpt-5.6-sol"
    cron_model: str = ""                    # empty → model
    # OpenAI models in the web composer's model menu, in this order. Each
    # shows only when the live catalog serves it (hidden entries included).
    # ``model`` above is put first when the list does not name it. Any model
    # named here is also always accepted as a session model: the app-server
    # stays the authority on whether a turn on it succeeds.
    models: list[str] = field(default_factory=lambda: list(_DEFAULT_CODEX_MODELS))
    auth: str = "chatgpt"                   # chatgpt | api_key
    api_key: str = ""                       # literal key (config.local.yaml)
    api_key_env: str = "OPENAI_API_KEY"     # env fallback when auth=api_key
    # OpenAI-compatible endpoint that serves the Responses API, with the
    # version path (http://127.0.0.1:4000/v1). Empty: Codex's own provider.
    base_url: str = ""
    sandbox: str = "danger-full-access"     # read-only | workspace-write | danger-full-access
    approval_policy: str = "never"          # never | on-request | untrusted
    # nerve effort vocabulary -> codex reasoning effort string
    effort_map: dict[str, str] = field(default_factory=lambda: {
        "max": "ultra", "ultra": "ultra", "xhigh": "xhigh", "high": "high",
        "medium": "medium", "low": "low",
    })
    web_search: bool = True
    tool_timeout_sec: int = 3600            # nerve MCP calls may block on ask_user
    # Per-notification hang detection; 0/empty → agent.cli_idle_timeout_seconds
    turn_idle_timeout_seconds: int = 0
    pricing: dict[str, dict[str, float]] = field(
        default_factory=lambda: {k: dict(v) for k, v in _DEFAULT_CODEX_PRICING.items()},
    )
    # Arbitrary codex config-override passthrough (-c key=value at spawn)
    extra_config: dict[str, Any] = field(default_factory=dict)
    ultracode: UltracodeConfig = field(default_factory=UltracodeConfig)

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> "CodexConfig":
        pricing = {k: dict(v) for k, v in _DEFAULT_CODEX_PRICING.items()}
        raw_pricing = d.get("pricing") or {}
        if isinstance(raw_pricing, dict):
            for model_key, prices in raw_pricing.items():
                if not isinstance(prices, dict):
                    continue
                try:
                    pricing[str(model_key)] = {
                        str(k): float(v) for k, v in prices.items()
                    }
                except (TypeError, ValueError):
                    # Lenient here so a malformed INACTIVE codex section
                    # can't brick startup; the entry is dropped (cost
                    # records None) and flagged.
                    logger.warning(
                        "Ignoring malformed codex.pricing entry %r", model_key,
                    )
        effort_map = {
            "max": "ultra", "ultra": "ultra", "xhigh": "xhigh", "high": "high",
            "medium": "medium", "low": "low",
        }
        raw_effort = d.get("effort_map") or {}
        if isinstance(raw_effort, dict):
            effort_map.update({str(k): str(v) for k, v in raw_effort.items()})
        # Checked at load also while codex is not a selected backend:
        # workflow runs and review-loop legs can start Codex sessions.
        base_url = str(d.get("base_url") or "").strip()
        _checked_http_url(base_url, "codex.base_url")
        base_url = base_url.removesuffix("/")
        # With codex.base_url, Ultracode workers get the same endpoint
        # provider as the parent (see CodexClient's worker config).
        ultracode = UltracodeConfig.from_dict(d.get("ultracode"))
        return cls(
            bin_path=str(d.get("bin_path", "codex")),
            min_version=str(d.get("min_version", "0.153.1")),
            max_version=str(d.get("max_version", "0.178.0")),
            home_dir=_setting_str(
                d.get("home_dir"), str(paths.nerve_path("codex"))
            ),
            model=str(d.get("model", "gpt-5.6-sol")),
            cron_model=str(d.get("cron_model") or ""),
            models=_codex_models(d.get("models")),
            auth=str(d.get("auth", "chatgpt")).strip().lower(),
            api_key=str(d.get("api_key") or ""),
            api_key_env=str(d.get("api_key_env", "OPENAI_API_KEY")),
            base_url=base_url,
            sandbox=str(d.get("sandbox", "danger-full-access")),
            approval_policy=str(d.get("approval_policy", "never")),
            effort_map=effort_map,
            web_search=d.get("web_search", True),
            tool_timeout_sec=_lenient_int(d.get("tool_timeout_sec"), 3600),
            turn_idle_timeout_seconds=_lenient_int(
                d.get("turn_idle_timeout_seconds"), 0,
            ),
            pricing=pricing,
            extra_config=dict(d.get("extra_config") or {}),
            ultracode=ultracode,
        )

    def validate(self) -> list[str]:
        """Config-load-time validation; returns human-readable problems."""
        problems: list[str] = []
        if self.auth not in ("chatgpt", "api_key"):
            problems.append(
                f"codex.auth must be 'chatgpt' or 'api_key', got {self.auth!r}"
            )
        if self.approval_policy not in _CODEX_APPROVAL_POLICIES:
            problems.append(
                f"codex.approval_policy must be one of "
                f"{_CODEX_APPROVAL_POLICIES}, got {self.approval_policy!r} "
                "(note: 'on-failure' is not accepted by the app-server v2 API)"
            )
        if self.sandbox not in _CODEX_SANDBOX_MODES:
            problems.append(
                f"codex.sandbox must be one of {_CODEX_SANDBOX_MODES}, "
                f"got {self.sandbox!r}"
            )
        problems.extend(self.ultracode.validate())
        return problems


# $/1M tokens on the Gemini API standard tier (2026-12-11). Cached input is the
# context-cache read rate; output includes thinking tokens. Config values under
# antigravity.pricing REPLACE entries per model key. gemini-3.8-flash has the
# rates that start on 2027-01-01. Google Search grounding bills per request and
# is not in the table (the inference gateway refuses that tool).
_DEFAULT_ANTIGRAVITY_PRICING: dict[str, dict[str, float]] = {
    "gemini-4-carbon":   {"input": 4.0, "cached_input": 0.2,   "output": 20.0},
    "gemini-4-argon":    {"input": 4.0, "cached_input": 0.2,   "output": 20.0},
    "gemini-4-neon":     {"input": 3.0, "cached_input": 0.15,  "output": 15.0},
    "gemini-4-hydrogen": {"input": 1.5, "cached_input": 0.075, "output": 7.5},
    "gemini-3.8-flash":  {"input": 1.5, "cached_input": 0.15,  "output": 7.5},
}

# The Gemini models of the composer's model menu when ``antigravity.models``
# is unset, largest first. With ``antigravity.base_url``, a model shows only
# when the endpoint lists it.
_DEFAULT_ANTIGRAVITY_MODELS: tuple[str, ...] = (
    "gemini-4-carbon",
    "gemini-4-neon",
    "gemini-4-hydrogen",
    "gemini-3.8-flash",
)

# Nerve's effort levels -> the Gemini thinking level. The Gemini API (and the
# inference gateway in front of it) accepts minimal, low, medium and high.
_DEFAULT_ANTIGRAVITY_EFFORT_MAP: dict[str, str] = {
    "low": "low", "medium": "medium", "high": "high", "xhigh": "high", "max": "high",
}

# The thinking levels that the Antigravity SDK knows (ThinkingLevel).
_ANTIGRAVITY_THINKING_LEVELS = ("minimal", "low", "medium", "high", "xhigh")


def _model_list(raw: Any, default: tuple[str, ...]) -> list[str]:
    """A model menu setting: unset -> ``default``; ``[]`` -> empty (only the
    backend's ``model``); a string -> one model. Blank and repeated names are
    dropped."""
    if raw is None:
        return list(default)
    if isinstance(raw, str):
        raw = [raw]
    if not isinstance(raw, (list, tuple)):
        return list(default)
    out: list[str] = []
    for item in raw:
        name = str(item or "").strip()
        if name and name not in out:
            out.append(name)
    return out


@dataclass
class AntigravityConfig:
    """Google Antigravity backend (google-antigravity SDK, Gemini models).

    Active only when ``agent.backend`` / ``agent.cron_backend`` is
    "antigravity" (or a session was created on it). The SDK is the optional
    extra ``antigravity``. See docs/config.md, "Antigravity backend".

    Model calls go to ``base_url`` when it is set: the Gemini API surface of
    an inference gateway (``<gateway>/gemini``), which takes ``api_key`` (a
    gateway key) or no key when a proxy adds the credential. Without
    ``base_url`` they go to Google: the Gemini API with ``api_key`` (or the
    ``api_key_env`` variable), or Vertex AI with ``vertex`` and ``project`` /
    ``location``. There is no Google-account sign-in.
    """

    model: str = "gemini-4-neon"
    cron_model: str = ""                    # empty -> model
    # Gemini models in the web composer's model menu, in this order. ``model``
    # is put first when the list does not name it.
    models: list[str] = field(default_factory=lambda: list(_DEFAULT_ANTIGRAVITY_MODELS))
    # Gemini API base URL without the version path, for example
    # https://gateway.example.com/gemini. Empty: Google's endpoint.
    base_url: str = ""
    api_key: str = ""                       # literal key (config.local.yaml)
    api_key_env: str = "GEMINI_API_KEY"     # read when api_key is empty
    vertex: bool = False                    # Vertex AI instead of the Gemini API
    project: str = ""                       # Vertex AI project
    location: str = ""                      # Vertex AI location
    # Nerve effort level -> Gemini thinking level.
    effort_map: dict[str, str] = field(
        default_factory=lambda: dict(_DEFAULT_ANTIGRAVITY_EFFORT_MAP),
    )
    # Output token limit of each model request. 0: the SDK's default
    # (65,535), which a model with a lower limit refuses.
    max_output_tokens: int = 0
    # Nerve MCP calls can wait for a person (ask_user), so the stream of an
    # MCP call may stay open this long.
    tool_timeout_sec: int = 3600
    # Per-event hang detection; 0 -> agent.cli_idle_timeout_seconds.
    turn_idle_timeout_seconds: int = 0
    pricing: dict[str, dict[str, float]] = field(
        default_factory=lambda: {k: dict(v) for k, v in _DEFAULT_ANTIGRAVITY_PRICING.items()},
    )
    # The SDK's conversation store and app data (one directory per session).
    home_dir: str = field(default_factory=lambda: str(paths.nerve_path("antigravity")))

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> "AntigravityConfig":
        pricing = {k: dict(v) for k, v in _DEFAULT_ANTIGRAVITY_PRICING.items()}
        raw_pricing = d.get("pricing") or {}
        if isinstance(raw_pricing, dict):
            for model_key, prices in raw_pricing.items():
                if not isinstance(prices, dict):
                    continue
                try:
                    pricing[str(model_key)] = {
                        str(k): float(v) for k, v in prices.items()
                    }
                except (TypeError, ValueError):
                    logger.warning(
                        "Ignoring malformed antigravity.pricing entry %r", model_key,
                    )
        effort_map = dict(_DEFAULT_ANTIGRAVITY_EFFORT_MAP)
        raw_effort = d.get("effort_map") or {}
        if isinstance(raw_effort, dict):
            effort_map.update({str(k): str(v).strip().lower() for k, v in raw_effort.items()})
        base_url = _checked_http_url(d.get("base_url"), "antigravity.base_url")
        return cls(
            model=str(d.get("model") or "gemini-4-neon"),
            cron_model=str(d.get("cron_model") or ""),
            models=_model_list(d.get("models"), _DEFAULT_ANTIGRAVITY_MODELS),
            base_url=base_url.removesuffix("/"),
            api_key=str(d.get("api_key") or ""),
            api_key_env=str(d.get("api_key_env", "GEMINI_API_KEY") or ""),
            vertex=d.get("vertex", False),
            project=str(d.get("project") or ""),
            location=str(d.get("location") or ""),
            effort_map=effort_map,
            max_output_tokens=_lenient_int(d.get("max_output_tokens"), 0),
            tool_timeout_sec=_lenient_int(d.get("tool_timeout_sec"), 3600),
            turn_idle_timeout_seconds=_lenient_int(
                d.get("turn_idle_timeout_seconds"), 0,
            ),
            pricing=pricing,
            home_dir=_setting_str(
                d.get("home_dir"), str(paths.nerve_path("antigravity")),
            ),
        )

    def resolve_api_key(self) -> str:
        """The key of the model endpoint: ``api_key``, else the variable
        ``api_key_env`` names, else empty."""
        if self.api_key:
            return self.api_key
        if self.api_key_env:
            return os.environ.get(self.api_key_env, "")
        return ""

    def credentials_problem(self) -> str | None:
        """Why no model call can be sent with this section, or ``None``.

        With ``base_url`` a key is optional: a proxy in front of the endpoint
        can add the credential.
        """
        if self.base_url:
            return None
        if self.vertex:
            if self.resolve_api_key() or (self.project and self.location):
                return None
            return (
                "antigravity.vertex needs antigravity.project and "
                "antigravity.location, or an API key"
            )
        if self.resolve_api_key():
            return None
        return (
            "no model endpoint credential: set antigravity.base_url (an "
            "inference gateway), antigravity.api_key in config.local.yaml, "
            f"or the {self.api_key_env or 'GEMINI_API_KEY'} environment variable"
        )

    def validate(self) -> list[str]:
        """Config-load-time validation; returns human-readable problems."""
        problems: list[str] = []
        for level, thinking in sorted(self.effort_map.items()):
            if thinking not in _ANTIGRAVITY_THINKING_LEVELS:
                problems.append(
                    f"antigravity.effort_map.{level} must be one of "
                    f"{_ANTIGRAVITY_THINKING_LEVELS}, got {thinking!r}"
                )
        if self.max_output_tokens < 0:
            problems.append("antigravity.max_output_tokens must be 0 or more")
        if self.tool_timeout_sec <= 0:
            problems.append("antigravity.tool_timeout_sec must be positive")
        if self.vertex and self.api_key and (self.project or self.location):
            problems.append(
                "antigravity: set an API key (Vertex express mode) or "
                "project and location, not both"
            )
        return problems


@dataclass
class McpServerConfig:
    """External MCP server configuration.

    Supports stdio (command + args + env), SSE (url + headers),
    and HTTP (url + headers) transports.  Dict-based YAML format
    allows _deep_merge to correctly overlay secrets from config.local.yaml.
    """

    name: str
    type: str = "stdio"                                    # stdio | sse | http
    enabled: bool = True
    # stdio fields
    command: str = ""
    args: list[str] = field(default_factory=list)
    env: dict[str, str] = field(default_factory=dict)
    # sse / http fields
    url: str = ""
    headers: dict[str, str] = field(default_factory=dict)

    @classmethod
    @_coerced
    def from_dict(cls, name: str, d: dict) -> McpServerConfig:
        return cls(
            name=name,
            type=d.get("type", "stdio"),
            enabled=d.get("enabled", True),
            command=d.get("command", ""),
            args=d.get("args", []),
            env=d.get("env", {}),
            url=d.get("url", ""),
            headers=d.get("headers", {}),
        )

    def to_sdk_config(self) -> dict:
        """Convert to Claude Agent SDK McpServerConfig dict."""
        if self.type == "stdio":
            cfg: dict = {"command": self.command}
            if self.args:
                cfg["args"] = self.args
            if self.env:
                cfg["env"] = self.env
            return cfg
        elif self.type in ("sse", "http"):
            cfg = {"type": self.type, "url": self.url}
            if self.headers:
                cfg["headers"] = self.headers
            return cfg
        raise ValueError(f"Unknown MCP server type: {self.type}")


def _parse_mcp_servers(d: dict) -> list[McpServerConfig]:
    """Parse the mcp_servers dict from merged YAML config."""
    raw = d.get("mcp_servers", {})
    if not isinstance(raw, dict):
        return []
    return [McpServerConfig.from_dict(name, cfg) for name, cfg in raw.items()
            if isinstance(cfg, dict)]


def _normalize_mcp_gateway_url(value: Any) -> str:
    """Return ``mcp_gateway_url`` without a trailing ``/``.

    Empty means "no MCP gateway". Raises :class:`ConfigError` for a value that
    is not an http or https URL with a host, or that has credentials, a query,
    a fragment or whitespace. The URL goes into logs.
    """
    return _checked_http_url(value, "mcp_gateway_url")


def _checked_http_url(value: Any, key: str) -> str:
    """``value`` as an http or https URL without a trailing ``/``, for the
    setting ``key``; empty stays empty. Raises :class:`ConfigError` naming
    ``key`` for anything else (see :func:`_normalize_mcp_gateway_url`)."""
    url = "" if value is None else str(value).strip()
    if not url:
        return ""
    try:
        parts = urlsplit(url)
        valid = (
            parts.scheme in ("http", "https")
            and bool(parts.hostname)
            and parts.port != 0  # raises ValueError for a port that is not valid
            and parts.username is None
            and parts.password is None
            and not parts.query
            and not parts.fragment
            and not url.endswith(("?", "#"))
            and not any(ch.isspace() or ord(ch) < 0x20 for ch in url)
        )
    except ValueError:
        valid = False
    if not valid:
        raise ConfigError(
            f"{key} must be an http:// or https:// URL with a host "
            "and no credentials, query or fragment"
        )
    return url.rstrip("/")


def _get_enabled_claude_code_plugins(
    claude_dir: Path | None = None,
) -> list[tuple[str, Path]]:
    """Find enabled Claude Code plugin directories.

    Returns list of (plugin_key, plugin_dir) tuples for each enabled plugin
    that has a cached installation with .mcp.json.
    """
    if claude_dir is None:
        claude_dir = Path.home() / ".claude"

    settings_path = claude_dir / "settings.json"
    if not settings_path.exists():
        return []

    try:
        settings = json.loads(settings_path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError) as e:
        logger.debug("Could not read Claude Code settings: %s", e)
        return []

    enabled_plugins: dict = settings.get("enabledPlugins", {})
    if not isinstance(enabled_plugins, dict):
        return []

    plugins_dir = claude_dir / "plugins"
    result: list[tuple[str, Path]] = []

    for plugin_key, is_enabled in enabled_plugins.items():
        if not is_enabled:
            continue

        # Key format: "name@marketplace"
        parts = plugin_key.split("@", 1)
        if len(parts) != 2:
            logger.debug("Skipping malformed plugin key: %s", plugin_key)
            continue
        name, marketplace = parts

        plugin_dir = _find_plugin_dir(plugins_dir, marketplace, name)
        if plugin_dir is None:
            logger.debug("No plugin dir found for %s", plugin_key)
            continue

        result.append((plugin_key, plugin_dir))

    return result


def load_claude_code_plugins(
    claude_dir: Path | None = None,
) -> list[dict[str, str]]:
    """Return SDK-compatible plugin configs for enabled Claude Code plugins.

    Each entry is ``{"type": "local", "path": "<dir>"}`` suitable for
    ``ClaudeAgentOptions.plugins``.
    """
    plugins = _get_enabled_claude_code_plugins(claude_dir)
    result: list[dict[str, str]] = []
    for plugin_key, plugin_dir in plugins:
        logger.debug("Claude Code plugin %s → %s", plugin_key, plugin_dir)
        result.append({"type": "local", "path": str(plugin_dir)})
    return result


def _find_plugin_dir(
    plugins_dir: Path, marketplace: str, name: str,
) -> Path | None:
    """Locate the directory of a Claude Code plugin.

    Checks cache/ (installed plugins with versioned dirs) first,
    then falls back to marketplaces/ (external plugin definitions).
    """
    # Cache: ~/.claude/plugins/cache/<marketplace>/<name>/<version>/
    cache_dir = plugins_dir / "cache" / marketplace / name
    if cache_dir.is_dir():
        versions = sorted(
            (d for d in cache_dir.iterdir() if d.is_dir()),
            key=lambda d: d.name,
            reverse=True,
        )
        for v in versions:
            if (v / ".mcp.json").exists():
                return v

    # Marketplace: external_plugins/<name>/
    ext_dir = plugins_dir / "marketplaces" / marketplace / "external_plugins" / name
    if (ext_dir / ".mcp.json").exists():
        return ext_dir

    # Marketplace: plugins/<name>/
    plugin_dir = plugins_dir / "marketplaces" / marketplace / "plugins" / name
    if (plugin_dir / ".mcp.json").exists():
        return plugin_dir

    return None


_DEFAULT_LANGFUSE_REDACT_PATTERNS: tuple[str, ...] = (
    r"sk-ant-[A-Za-z0-9_\-]{20,}",
    r"pk-lf-[A-Za-z0-9_\-]{20,}",
    r"sk-lf-[A-Za-z0-9_\-]{20,}",
    r"\$2[aby]\$\d{2}\$[./A-Za-z0-9]{53}",
)


@dataclass
class LangfuseConfig:
    """Langfuse observability — optional. Activated by setting both keys.

    With ``public_key`` and ``secret_key`` configured Nerve traces the agent
    loop and direct Anthropic SDK calls into the Langfuse project pointed at
    by ``host``. Empty keys = no-op, zero overhead, no SDK calls.

    ``sessions`` picks what is sent: ``all`` (the default) traces every
    session; ``opt_in`` only the sessions whose tracing switch is on, and
    nothing else. Any other value counts as ``opt_in``
    (``nerve.observability.langfuse.resolve_session_mode``).
    """

    public_key: str = ""
    secret_key: str = ""
    host: str = "https://cloud.langfuse.com"
    redact_patterns: list[str] = field(
        default_factory=lambda: list(_DEFAULT_LANGFUSE_REDACT_PATTERNS),
    )
    sessions: str = "all"

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> "LangfuseConfig":
        # A bare ``redact_patterns:`` parses to None, which the shared list
        # handling reads as the empty list. That is the right answer for most
        # fields and the wrong one here, because it would turn secret redaction
        # off on a blank line. An explicit ``[]`` still means off. The default
        # is materialized as a ``list`` so the field arrives as its declared
        # type — handing the tuple through made ``coerce_scalars`` warn about
        # a "non-list config value" on every load of a config that never
        # mentions Langfuse.
        patterns = d.get("redact_patterns")
        if patterns is None:
            patterns = list(_DEFAULT_LANGFUSE_REDACT_PATTERNS)
        # A key that is present but blank stays blank, which the
        # observability module reads as ``opt_in``: a half-written line must
        # not trace every session.
        sessions = d.get("sessions", "all")
        return cls(
            public_key=d.get("public_key", ""),
            secret_key=d.get("secret_key", ""),
            host=d.get("host", "https://cloud.langfuse.com"),
            redact_patterns=_str_list(patterns),
            sessions="" if sessions is None else str(sessions),
        )


#: Always hidden from the Files page unless ``files.default_excludes`` is off:
#: version-control internals and build caches nobody browses.
DEFAULT_FILES_EXCLUDES: tuple[str, ...] = (
    ".git",
    "node_modules",
    "__pycache__",
    ".venv",
    "*.pyc",
    ".DS_Store",
)


@dataclass
class FilesConfig:
    """The Files page: a read-only view of the whole workspace.

    ``exclude`` holds gitignore-style patterns that are hidden from the
    listing and refused by the read route. A pattern without a ``/``
    (``tmp``, ``*.log``) matches a file or directory of that name at any
    depth. A pattern with a ``/`` (``repos/clickhouse-private``,
    ``drafts/*.tmp``) matches the path from the workspace root. A trailing
    ``/`` (``build/``) matches directories only. Matching is ``fnmatch``,
    case-sensitive. The patterns add to :data:`DEFAULT_FILES_EXCLUDES`
    unless ``default_excludes`` is false.

    Only the memory markdown files (``*.md`` at the root and under
    ``memory/``) stay editable; every other file opens read-only.
    """

    exclude: list[str] = field(default_factory=list)
    default_excludes: bool = True
    # Larger files list but don't open; download them instead.
    max_file_bytes: int = 1024 * 1024
    # Per directory: the rest is cut off and the listing says so.
    max_entries: int = 2000

    @property
    def patterns(self) -> list[str]:
        base = list(DEFAULT_FILES_EXCLUDES) if self.default_excludes else []
        return base + [p for p in self.exclude if p not in base]

    @classmethod
    @_coerced
    def from_dict(cls, d: Any) -> FilesConfig:
        if not isinstance(d, dict):
            return cls()
        raw = d.get("exclude") or []
        if isinstance(raw, str):
            raw = [raw]
        exclude = [str(p).strip() for p in raw if str(p).strip()]
        return cls(
            exclude=exclude,
            # Raw values: @_coerced turns "false" / "2000" into the declared types.
            default_excludes=d.get("default_excludes", True),
            max_file_bytes=d.get("max_file_bytes", 1024 * 1024),
            max_entries=d.get("max_entries", 2000),
        )


@dataclass
class XmemoryConfig:
    """xmemory.ai structured memory — optional, runs alongside memU.

    Activated only when both ``api_key`` (the bearer token) and
    ``instance_id`` are set. When active, the ``memorize`` tool dual-writes
    to xmemory (async) and ``memory_recall`` appends xmemory's synthesized
    answer to the memU results. The memorization sweep stays memU-only
    unless ``index_conversations`` is additionally set: then every message
    window the sweep indexes into memU is also mirrored to xmemory as a
    text-only transcript (role + content only — thinking and tool
    blocks/results are never sent).

    Empty keys = no-op, zero overhead, no SDK calls. The instance and its
    schema are created out of band (by the operator) on xmemory's side.
    """

    api_key: str = ""
    instance_id: str = ""
    api_url: str = "https://api.xmemory.ai"
    extraction_logic: str = "deep"  # "deep" (default) or "fast"
    read_mode: str = "single-answer"  # "single-answer" | "raw-tables" | "xresponse"
    timeout: float = 60.0
    # Opt-in: mirror the memorization sweep's session transcripts to xmemory.
    # Off by default — full transcripts leave the machine only when the
    # operator explicitly enables it.
    index_conversations: bool = False

    @property
    def enabled(self) -> bool:
        """True only when both the token and an instance are configured."""
        return bool(self.api_key and self.instance_id)

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> "XmemoryConfig":
        return cls(
            api_key=d.get("api_key", ""),
            instance_id=d.get("instance_id", ""),
            api_url=d.get("api_url", "https://api.xmemory.ai"),
            extraction_logic=d.get("extraction_logic", "deep"),
            read_mode=d.get("read_mode", "single-answer"),
            timeout=d.get("timeout", 60.0),
            index_conversations=d.get("index_conversations", False),
        )


#: The time zone when no settings layer names ``timezone`` and the
#: environment gives no usable one.
FALLBACK_TIMEZONE = "America/New_York"
#: The environment variable that sets the default time zone. A hosted
#: platform can set it for each agent.
TIMEZONE_ENV = "NERVE_TIMEZONE"
# The refused values of TIMEZONE_ENV that this process logged already: the
# default is resolved each time a config is built.
_refused_env_timezones: set[str] = set()


def _is_zone_name(name: str) -> bool:
    """Whether ``ZoneInfo`` loads ``name`` as a time zone name.

    ``localtime`` is refused: on many systems it is a link to the machine's
    own zone file, not the name of a zone.
    """
    if not name or name.lower() == "localtime":
        return False
    try:
        ZoneInfo(name)
    except (ZoneInfoNotFoundError, ValueError, OSError):
        return False
    return True


def default_timezone() -> str:
    """The time zone Nerve uses when no settings layer names ``timezone``.

    This is ``NERVE_TIMEZONE`` from the environment when ``ZoneInfo`` loads
    it as a time zone name (an IANA name such as ``Europe/Berlin``), else
    :data:`FALLBACK_TIMEZONE`. An unset or empty variable gives the fallback.
    Any other value that is not a time zone name (``Local``, a path, an
    unknown name) also gives the fallback, with one warning per value.
    """
    raw = os.environ.get(TIMEZONE_ENV, "")
    name = raw.strip()
    if not name:
        return FALLBACK_TIMEZONE
    if _is_zone_name(name):
        return name
    if raw not in _refused_env_timezones:
        _refused_env_timezones.add(raw)
        logger.warning(
            "%s=%r is not a time zone name; the default time zone is %s",
            TIMEZONE_ENV, raw, FALLBACK_TIMEZONE,
        )
    return FALLBACK_TIMEZONE


_MINUTES_PER_HOUR = 60


def _as_clock_time(value: Any) -> Any:
    """``quiet_start`` or ``quiet_end`` as ``HH:MM`` text.

    YAML 1.1 reads an unquoted time that does not start with ``0`` as a
    base-60 integer: ``22:00`` is 1320 (22 * 60 + 0), ``9:30`` is 570;
    ``08:00`` stays text. This gives such an integer as ``HH:MM`` text (1320
    is ``22:00``, 570 is ``09:30``). Any other value stays as it is.
    """
    if isinstance(value, int) and not isinstance(value, bool):
        hours, minutes = divmod(value, _MINUTES_PER_HOUR)
        return f"{hours:02d}:{minutes:02d}"
    return value


@dataclass
class NerveConfig:
    workspace: Path = field(default_factory=paths.default_workspace)
    timezone: str = field(default_factory=default_timezone)
    # Remote-only, read-only mode. When set (in workspace/config/settings.yaml —
    # the tracked file the remote controls), config comes ONLY from the workspace
    # + ${ENV_VAR}; machine config.yaml/config.local.yaml overrides and legacy
    # ~/.nerve/cron are ignored, and runtime edits to tracked config are blocked.
    lockdown: bool = False
    deployment: str = "server"            # "server" or "docker"
    quiet_start: str = "02:00"            # HH:MM — start of quiet period (local timezone)
    quiet_end: str = "08:00"              # HH:MM — end of quiet period (local timezone)
    provider: ProviderConfig = field(default_factory=ProviderConfig)
    gateway: GatewayConfig = field(default_factory=GatewayConfig)
    agent: AgentConfig = field(default_factory=AgentConfig)
    telegram: TelegramConfig = field(default_factory=TelegramConfig)
    slack: SlackConfig = field(default_factory=SlackConfig)
    email: EmailConfig = field(default_factory=EmailConfig)
    transcription: TranscriptionConfig = field(default_factory=TranscriptionConfig)
    sync: SyncConfig = field(default_factory=SyncConfig)
    memory: MemoryConfig = field(default_factory=MemoryConfig)
    cron: CronConfig = field(default_factory=CronConfig)
    workspace_sync: WorkspaceSyncConfig = field(default_factory=WorkspaceSyncConfig)
    backup: BackupConfig = field(default_factory=BackupConfig)
    platform: PlatformConfig = field(default_factory=PlatformConfig)
    sessions: SessionsConfig = field(default_factory=SessionsConfig)
    retention: RetentionConfig = field(default_factory=RetentionConfig)
    database: DatabaseConfig = field(default_factory=DatabaseConfig)
    auth: AuthConfig = field(default_factory=AuthConfig)
    setup: SetupConfig = field(default_factory=SetupConfig)
    channels: ChannelsConfig = field(default_factory=ChannelsConfig)
    notifications: NotificationsConfig = field(default_factory=NotificationsConfig)
    docker: DockerConfig = field(default_factory=DockerConfig)
    proxy: ProxyConfig = field(default_factory=ProxyConfig)
    ollama: OllamaConfig = field(default_factory=OllamaConfig)
    codex: CodexConfig = field(default_factory=CodexConfig)
    antigravity: AntigravityConfig = field(default_factory=AntigravityConfig)
    workflows: WorkflowRunsConfig = field(default_factory=WorkflowRunsConfig)
    houseofagents: HouseOfAgentsConfig = field(default_factory=HouseOfAgentsConfig)
    langfuse: LangfuseConfig = field(default_factory=LangfuseConfig)
    xmemory: XmemoryConfig = field(default_factory=XmemoryConfig)
    files: FilesConfig = field(default_factory=FilesConfig)
    mcp_endpoint: McpEndpointConfig = field(default_factory=McpEndpointConfig)
    mcp_apps: McpAppsConfig = field(default_factory=McpAppsConfig)
    artifacts: ArtifactsConfig = field(default_factory=ArtifactsConfig)
    mcp_servers: list[McpServerConfig] = field(default_factory=list)
    # Base URL of the MCP gateway, without a trailing "/". In external mode
    # Nerve takes its MCP servers only from the gateway's catalog and does not
    # use mcp_servers. It has no effect in local mode.
    mcp_gateway_url: str = ""
    external_agents: ExternalAgentsConfig = field(default_factory=ExternalAgentsConfig)

    # API keys (from config.local.yaml)
    anthropic_api_key: str = ""
    openai_api_key: str = ""
    brave_search_api_key: str = ""
    # A Claude subscription token (`claude setup-token`), exported to the
    # Claude CLI as CLAUDE_CODE_OAUTH_TOKEN when no API key is set. Not an
    # API key: background jobs that call the API directly (memory, titles)
    # still need one.
    claude_oauth_token: str = ""

    # Anthropic-compatible endpoint for every model request: the Claude CLI,
    # the direct SDK calls and memU. Empty means api.anthropic.com. Stored
    # without a trailing "/" or "/v1".
    anthropic_base_url: str = ""

    # Where this config was loaded from (set by load_config, not a YAML key).
    # Used by anything that needs to write back (e.g. Telegram pairing
    # persisting allowed_users to config.local.yaml).
    config_dir: Path = field(default_factory=Path.cwd)

    @property
    def anthropic_api_base_url(self) -> str:
        """Effective Anthropic API base URL, ending in ``/v1/``.

        The local proxy comes first, then ``anthropic_base_url``, then
        api.anthropic.com. Bedrock uses none.
        """
        if self.provider.is_bedrock:
            return ""  # Bedrock doesn't use Anthropic base URL
        if self.proxy.enabled:
            return f"http://{self.proxy.host}:{self.proxy.port}/v1/"
        if self.anthropic_base_url:
            return f"{self.anthropic_base_url}/v1/"
        return "https://api.anthropic.com/v1/"

    @property
    def embedding_api_key(self) -> str:
        """Key for memU embeddings: ``memory.embed_api_key``, else ``openai_api_key``."""
        return self.memory.embed_api_key or self.openai_api_key

    @property
    def embedding_base_url(self) -> str:
        """Endpoint for memU embeddings: ``memory.embed_base_url``, else OpenAI."""
        return self.memory.embed_base_url or "https://api.openai.com/v1"

    @property
    def effective_api_key(self) -> str:
        """Effective API key — proxy's local key or real Anthropic key."""
        if self.provider.is_bedrock:
            return ""  # Bedrock uses IAM, not API keys
        if self.proxy.enabled:
            return self.proxy.api_key
        return self.anthropic_api_key

    def credential_available(self) -> bool:
        """Whether the agent can talk to a model at all.

        One answer for the setup page, memU, title generation and the model
        catalogue, so an environment-provisioned instance (``ANTHROPIC_API_KEY``
        or ``CLAUDE_CODE_OAUTH_TOKEN`` in the gateway's environment, which the
        Claude CLI subprocess inherits) is not "done" in Setup and "no
        credential" in memory at the same time.
        """
        return bool(
            self.effective_api_key
            or self.provider.is_bedrock
            or self.proxy.enabled
            or self.claude_oauth_token
            or os.environ.get("ANTHROPIC_API_KEY")
            or os.environ.get("CLAUDE_CODE_OAUTH_TOKEN")
        )

    def resolve_anthropic_api_key(self) -> str:
        """The API key background jobs should use: config, else the environment.

        Empty for Bedrock and the proxy (they do not take one) and when only
        an OAuth token exists (it is not an API key).
        """
        if self.effective_api_key:
            return self.effective_api_key
        if self.provider.is_bedrock or self.proxy.enabled:
            return ""
        return os.environ.get("ANTHROPIC_API_KEY", "") or ""

    @property
    def ollama_routable(self) -> bool:
        """True when Ollama models can actually be served.

        Requires both Ollama enabled and the proxy running (the proxy is
        the Anthropic↔OpenAI translation layer Ollama is reached through).
        """
        return self.ollama.enabled and self.proxy.enabled

    @property
    def mcp_apps_active(self) -> bool:
        """True when MCP Apps is enabled in the configuration. Whether the
        gateway shows views is decided at its startup, in local mode only
        (:func:`nerve.gateway.mcp_apps_sandbox.serves_sandbox`)."""
        return bool(self.mcp_apps.enabled)

    @property
    def artifacts_preview_active(self) -> bool:
        """True when the Preview tab is enabled in the configuration. The
        gateway decides at its startup whether it serves the sandbox document
        for previews (:func:`nerve.gateway.mcp_apps_sandbox.serves_preview`)."""
        return bool(self.artifacts.preview)

    @property
    def outbound_channels(self) -> list[str]:
        """Transports an agent may post to unprompted.

        A channel that is not running has nothing to post through, and one
        without its own outbound switch refuses every target. Empty means
        ``send_channel_message`` can only refuse, which is what decides
        whether it is offered at all.
        """
        return ["slack"] if self.slack.enabled and self.slack.allow_outbound else []

    @property
    def slack_hosted(self) -> bool:
        """Slack runs through the channel gateway.

        Without usable ``channels.hosted`` settings the runtime builds no
        hosted channel, so Slack in hosted mode does not run.
        """
        return self.slack.enabled and self.slack.mode == "hosted" and not self.channels.hosted.problems()

    @property
    def listing_channels(self) -> list[str]:
        """Transports that can list the channels that the agent can name.

        Only hosted Slack can (:attr:`slack_hosted`): the channel gateway
        lists them. Empty means that ``list_channel_conversations`` has
        nothing to list, so it is not offered. The channel gateway also
        reads messages and files and removes the agent's own posts, so
        ``read_channel_messages``, ``read_channel_file`` and ``delete_channel_message``
        are offered with it.
        """
        return ["slack"] if self.slack_hosted else []

    def selectable_claude_models(
        self, discovered: list[str] | None = None,
    ) -> list[str]:
        """Selectable Claude chat models for the composer's model menu.

        The list comes from the first source that has anything to say:

        1. ``agent.models``: an explicit list always wins,
        2. *discovered*, only when ``agent.model_discovery`` is on: what the
           Anthropic Models API catalog advertises for the configured
           credentials (see :mod:`nerve.models_catalog`; catalog membership
           does not validate servability), minus any entry matching
           ``agent.model_discovery_excluded_models``,
        3. the built-in :data:`DEFAULT_CLAUDE_MODELS` list.

        The list keeps its order. The configured default (``agent.model``) is
        put first when the list does not name it, so it is always offered.

        Bedrock model IDs are region-prefixed, so neither discovery nor the
        bare built-ins apply there. Bedrock offers only configured models.

        Exclusions apply at pick time to the *discovered* branch only, so a
        hot-reloaded pattern re-filters the cached catalog with no refetch, and
        the configured default / an explicit ``agent.models`` list are never
        filtered. If every discovered entry is excluded the result is just the
        configured default. That is not a discovery failure, so it does not
        fall through to the built-in list and re-introduce an excluded ID.
        """
        if self.agent.models:
            extras = list(self.agent.models)
        elif discovered and self.agent.model_discovery:
            extras = [
                m for m in discovered
                if not self.agent.is_model_discovery_excluded(m)
            ]
        elif self.provider.is_bedrock:
            extras = []
        else:
            extras = list(DEFAULT_CLAUDE_MODELS)

        ordered: list[str] = []
        for m in extras:
            if m and m not in ordered:
                ordered.append(m)
        if self.agent.model and self.agent.model not in ordered:
            ordered.insert(0, self.agent.model)
        return ordered

    @property
    def claude_models(self) -> list[str]:
        """Config-only view of :meth:`selectable_claude_models` (no discovery)."""
        return self.selectable_claude_models()

    def bedrock_region(self) -> str:
        """The ``aws_region`` argument for Nerve's Bedrock SDK clients.

        ``provider.aws_region`` when it is set. Else ``""``, which lets the
        SDK find the region in ``AWS_REGION``, ``AWS_DEFAULT_REGION`` or the
        AWS profile. When none of them gives a region, ``us-east-1``: the SDK
        does not make a Bedrock client without a region.
        """
        if self.provider.aws_region:
            return self.provider.aws_region
        if os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION"):
            return ""
        try:
            import boto3

            profile = self.provider.aws_profile or None
            if boto3.Session(profile_name=profile).region_name:
                return ""
        except Exception:  # noqa: BLE001 - a profile that does not load gives no region
            pass
        return "us-east-1"

    def anthropic_sdk_models(self) -> list[tuple[str, str]]:
        """``(setting, model)`` for each model that Nerve's own calls use.

        These calls go through the Anthropic Python SDK: session titles and
        plan summaries, memory, source condensing, image description and the
        prompt rewrite. The agent runs in the Claude CLI, which has its own
        client, so ``agent.model`` is here only for the prompt rewrite.
        """
        models = [("agent.title_model", self.agent.title_model)]
        if self.memory.backend == "memu":
            models += [
                ("memory.recall_model", self.memory.recall_model),
                ("memory.memorize_model", self.memory.memorize_model),
            ]
        models.append(("memory.fast_model", self.memory.fast_model))
        rewrite = self.agent.prompt_rewrite
        if rewrite.enabled:
            models.append(
                ("agent.prompt_rewrite.model", rewrite.model) if rewrite.model
                else ("agent.model (prompt rewrite)", self.agent.model)
            )
        imap = self.sync.imap
        if imap.enabled and imap.vision.enabled and imap.vision.model:
            models.append(("sync.imap.vision.model", imap.vision.model))
        return models

    def _client_retry_kwargs(self, max_retries: int | None) -> dict[str, Any]:
        """The ``max_retries`` argument for an Anthropic client, if any.

        An explicit value wins. Otherwise proxy clients get
        ``PROXY_CLIENT_MAX_RETRIES`` and the others keep the SDK default.
        """
        if max_retries is not None:
            return {"max_retries": max_retries}
        if self.proxy.enabled and not self.provider.is_bedrock:
            return {"max_retries": PROXY_CLIENT_MAX_RETRIES}
        return {}

    @staticmethod
    def _client_header_kwargs(
        principal_id: str | None = None, *, api: bool = False,
    ) -> dict[str, Any]:
        """The ``default_headers`` argument for an Anthropic client, if any.

        In external mode, Nerve's own model calls name ``principal_id``, or
        the system actor of the server's database when it is ``None``, as the
        principal of the request, and never another principal from the
        environment (see :func:`nerve.inference_principal.direct_client_headers`).

        ``api`` is true for a client of the Anthropic API or the proxy (not
        Bedrock). Such a client sends the API key in ``Authorization``, and
        also the lines of ``ANTHROPIC_CUSTOM_HEADERS``. A line replaces a
        header of the same name. When the lines name ``X-Api-Key`` and not
        ``Authorization``, the client sends no ``Authorization``, so the
        request carries only the key of that line. When they name both, both
        lines go out, and the configured key does not.
        """
        headers = direct_client_headers(principal_id=principal_id)
        if (
            api and has_custom_header_line("X-Api-Key")
            and not has_custom_header_line("Authorization")
        ):
            from anthropic import omit

            headers["Authorization"] = omit
        return {"default_headers": headers} if headers else {}

    def create_anthropic_client(
        self, timeout: float = 60.0, *, max_retries: int | None = None,
        principal_id: str | None = None,
    ) -> Any:
        """Create an Anthropic client based on the configured provider.

        Returns AnthropicBedrock when provider is "bedrock", otherwise
        a standard Anthropic client using the effective API key and base URL.

        ``max_retries`` replaces the default retry budget (see
        :meth:`_client_retry_kwargs`). A caller with a hard time limit must
        set it: the proxy budget backs off for about 20 s.

        ``principal_id``: the actor that the requests name in external mode.
        ``None`` means the system actor of the server's database; a process
        that has not opened it (a CLI command) passes the ID it read.
        """
        import anthropic

        if self.provider.is_bedrock:
            from anthropic import AnthropicBedrock
            kwargs: dict[str, Any] = {
                "timeout": timeout, **ANTHROPIC_CLIENT_OPTIONS,
                **self._client_retry_kwargs(max_retries),
                **self._client_header_kwargs(principal_id),
            }
            if region := self.bedrock_region():
                kwargs["aws_region"] = region
            if self.provider.aws_profile:
                kwargs["aws_profile"] = self.provider.aws_profile
            if self.provider.aws_access_key_id:
                kwargs["aws_access_key"] = self.provider.aws_access_key_id
                kwargs["aws_secret_key"] = self.provider.aws_secret_access_key
            return AnthropicBedrock(**kwargs)

        # Default: direct Anthropic API (or proxy)
        base_url = self.anthropic_api_base_url.rstrip("/")
        if base_url.endswith("/v1"):
            base_url = base_url[:-3]
        kwargs = {
            **ANTHROPIC_CLIENT_OPTIONS,
            **self._client_retry_kwargs(max_retries),
            **self._client_header_kwargs(principal_id, api=True),
        }
        # The key the checks accept (config, else the environment). An explicit
        # ``api_key`` — ``""`` included — stops the SDK from reading the
        # environment itself, so the environment-only install the checks call
        # "configured" would otherwise send an empty key and get a 401.
        return anthropic.Anthropic(
            api_key=self.resolve_anthropic_api_key(),
            base_url=base_url,
            timeout=timeout,
            **kwargs,
        )

    def create_async_anthropic_client(
        self, timeout: float = 60.0, *, max_retries: int | None = None,
        principal_id: str | None = None,
    ) -> Any:
        """Create an async Anthropic client based on the configured provider.

        Returns AsyncAnthropicBedrock when provider is "bedrock", otherwise
        a standard AsyncAnthropic client. ``max_retries`` and
        ``principal_id`` as in :meth:`create_anthropic_client`.
        """
        import anthropic

        if self.provider.is_bedrock:
            from anthropic import AsyncAnthropicBedrock
            kwargs: dict[str, Any] = {
                "timeout": timeout, **ANTHROPIC_CLIENT_OPTIONS,
                **self._client_retry_kwargs(max_retries),
                **self._client_header_kwargs(principal_id),
            }
            if region := self.bedrock_region():
                kwargs["aws_region"] = region
            if self.provider.aws_profile:
                kwargs["aws_profile"] = self.provider.aws_profile
            if self.provider.aws_access_key_id:
                kwargs["aws_access_key"] = self.provider.aws_access_key_id
                kwargs["aws_secret_key"] = self.provider.aws_secret_access_key
            return AsyncAnthropicBedrock(**kwargs)

        base_url = self.anthropic_api_base_url.rstrip("/")
        if base_url.endswith("/v1"):
            base_url = base_url[:-3]
        kwargs = {
            **ANTHROPIC_CLIENT_OPTIONS,
            **self._client_retry_kwargs(max_retries),
            **self._client_header_kwargs(principal_id, api=True),
        }
        return anthropic.AsyncAnthropic(
            api_key=self.resolve_anthropic_api_key(),  # see create_anthropic_client
            base_url=base_url,
            timeout=timeout,
            **kwargs,
        )

    _KNOWN_BACKENDS = AGENT_BACKENDS

    def _validate_backend_config(self) -> None:
        """Fail fast on unusable backend settings (called from from_dict).

        Unknown backend names are hard errors — a typo here would
        otherwise surface as a confusing per-session failure. Codex
        sub-config problems are hard errors only when a codex backend is
        actually selected; otherwise the section is inert.
        """
        for label, name in (
            ("agent.backend", self.agent.backend),
            ("agent.cron_backend", self.agent.resolved_cron_backend),
        ):
            if name not in self._KNOWN_BACKENDS:
                raise ValueError(
                    f"{label} must be one of {self._KNOWN_BACKENDS}, got {name!r}"
                )
        codex_selected = "codex" in (
            self.agent.backend, self.agent.resolved_cron_backend,
        )
        problems = self.codex.validate()
        if problems:
            if codex_selected:
                raise ValueError("; ".join(problems))
            for p in problems:
                logger.warning("Inactive codex config problem: %s", p)
        if codex_selected:
            if self.codex.model not in {
                k for k in self.codex.pricing
            } and not any(
                key.lower() in self.codex.model.lower()
                for key in self.codex.pricing
            ):
                logger.warning(
                    "codex.model %r has no codex.pricing entry — turn costs "
                    "will be recorded as unknown (tokens still tracked)",
                    self.codex.model,
                )
            if self.ollama.enabled:
                logger.warning(
                    "agent.backend=codex with ollama.enabled: Ollama models "
                    "cannot be served by the codex backend; sessions "
                    "explicitly selecting an Ollama model will fail",
                )
        antigravity_selected = "antigravity" in (
            self.agent.backend, self.agent.resolved_cron_backend,
        )
        problems = self.antigravity.validate()
        if problems:
            if antigravity_selected:
                raise ValueError("; ".join(problems))
            for p in problems:
                logger.warning("Inactive antigravity config problem: %s", p)
        if antigravity_selected:
            model = self.antigravity.model.lower()
            if not any(key.lower() in model for key in self.antigravity.pricing):
                logger.warning(
                    "antigravity.model %r has no antigravity.pricing entry: "
                    "turn costs are recorded as unknown (tokens still tracked)",
                    self.antigravity.model,
                )
            problem = self.antigravity.credentials_problem()
            if problem:
                # A warning and not an error: the variable can be set before
                # the first session, and the preflight reports it.
                logger.warning("agent.backend=antigravity: %s", problem)

    @classmethod
    @_coerced
    def from_dict(cls, d: dict) -> NerveConfig:
        config = cls._build_from_dict(d)
        config._validate_backend_config()
        config._validate_anthropic_base_url()
        config._validate_memory_backend()
        return config

    def _validate_memory_backend(self) -> None:
        """Refuse an unknown ``memory.backend``, ``memory.embedder`` or
        ``memory.chat_api``, check ``memory.local_model`` and the embeddings
        key when memU's embedder needs them, and check ``memory.loom`` when
        Loom is the backend.

        A typo in the backend name is a hard error, as it is for
        ``agent.backend``: falling back to memU would boot an instance with
        an empty memory and nothing to say why. The ``memory.loom`` section
        is checked only while it is in use, so a stale value there cannot
        stop a memU instance from starting.
        """
        backend = self.memory.backend
        if backend not in MEMORY_BACKENDS:
            raise ValueError(
                f"memory.backend must be one of {MEMORY_BACKENDS}, got {backend!r}"
            )
        embedder = self.memory.embedder
        if embedder not in MEMORY_EMBEDDERS:
            raise ValueError(
                f"memory.embedder must be one of {MEMORY_EMBEDDERS[1:]}, got {embedder!r}"
            )
        if backend == "memu" and embedder == "local" and self.memory.local_model not in LOCAL_EMBED_MODELS:
            raise ValueError(
                f"memory.local_model must be one of {tuple(LOCAL_EMBED_MODELS)}, "
                f"got {self.memory.local_model!r}"
            )
        if backend == "memu" and embedder == "local" and not _fastembed_installed():
            raise ValueError(
                "memory.embedder: local needs fastembed, which is an extra: "
                "uv sync --extra local-embeddings (or pip install 'nerve[local-embeddings]')"
            )
        if backend == "memu" and embedder == "openai" and not self.embedding_api_key:
            raise ValueError(
                "memory.embedder: openai needs an embeddings key (memory.embed_api_key or openai_api_key)"
            )
        extraction = self.memory.extraction
        if extraction not in MEMORY_EXTRACTIONS:
            raise ValueError(
                f"memory.extraction must be one of {MEMORY_EXTRACTIONS}, got {extraction!r}"
            )
        if (
            backend == "memu" and extraction == "none"
            and self.memory.embedder_kind(self.embedding_api_key) == "none"
        ):
            raise ValueError(
                "memory.extraction: none needs an embedder (memory.embedder: local or openai): "
                "without a model, recall can only search vectors and keywords"
            )
        if self.memory.chat_api not in MEMORY_CHAT_APIS:
            raise ValueError(
                f"memory.chat_api must be one of {MEMORY_CHAT_APIS}, got {self.memory.chat_api!r}"
            )
        if backend == "loom":
            loom = self.memory.loom
            loom.dashboard_url = _checked_http_url(loom.dashboard_url, "memory.loom.dashboard_url")
            if loom.namespace and not _LOOM_NAMESPACE_RE.fullmatch(loom.namespace):
                raise ConfigError(
                    "memory.loom.namespace must be a Loom namespace name: lowercase "
                    "letters, digits and hyphens, starting with a letter or digit, "
                    "at most 128 characters"
                )
            if loom.org and not _LOOM_ORG_RE.fullmatch(loom.org):
                raise ConfigError(
                    "memory.loom.org must be a Loom org name: letters, digits and "
                    "'.', '_', ':', '@' or '-', starting with a letter or digit, "
                    "at most 128 characters"
                )

    def _validate_anthropic_base_url(self) -> None:
        """Refuse ``anthropic_base_url`` together with another endpoint setting.

        The proxy and Bedrock each decide the endpoint, so the key would be
        ignored without a word.
        """
        if not self.anthropic_base_url:
            return
        if self.proxy.enabled:
            raise ValueError(
                "anthropic_base_url cannot be set together with proxy.enabled"
            )
        if self.provider.is_bedrock:
            raise ValueError(
                "anthropic_base_url cannot be set together with provider.type: bedrock"
            )

    @classmethod
    def _build_from_dict(cls, d: dict) -> NerveConfig:
        # Resolve the workspace once so workspace-aware sub-configs (e.g. cron,
        # which now lives in workspace/config/cron) can be located relative to it.
        workspace = _expand_path(d.get("workspace")) or paths.default_workspace()
        # Parsed here rather than left to @_coerced, which would fall back to the
        # field's default — i.e. to "unlocked" — for a value it cannot read. It is
        # also needed *before* construction, because it changes how the cron paths
        # and the Telegram switch resolve. See :func:`_as_lockdown`.
        locked = _as_lockdown(d.get("lockdown"))
        return cls(
            workspace=workspace,
            timezone=d["timezone"] if "timezone" in d else default_timezone(),
            lockdown=locked,
            deployment=d.get("deployment", "server"),
            quiet_start=_as_clock_time(d.get("quiet_start", "02:00")),
            quiet_end=_as_clock_time(d.get("quiet_end", "08:00")),
            provider=ProviderConfig.from_dict(d.get("provider", {})),
            gateway=GatewayConfig.from_dict(d.get("gateway", {})),
            agent=AgentConfig.from_dict(d.get("agent", {})),
            telegram=TelegramConfig.from_dict(d.get("telegram", {}), locked=locked),
            slack=SlackConfig.from_dict(d.get("slack", {}), locked=locked),
            email=EmailConfig.from_dict(d.get("email") or {}),
            transcription=TranscriptionConfig.from_dict(d.get("transcription") or {}),
            sync=SyncConfig.from_dict(d.get("sync", {})),
            memory=MemoryConfig.from_dict(d.get("memory", {})),
            cron=CronConfig.from_dict(d.get("cron", {}), workspace=workspace, locked=locked),
            workspace_sync=WorkspaceSyncConfig.from_dict(d.get("workspace_sync", {})),
            backup=BackupConfig.from_dict(d.get("backup", {})),
            platform=PlatformConfig.from_dict(d.get("platform") or {}),
            sessions=SessionsConfig.from_dict(d.get("sessions", {})),
            retention=RetentionConfig.from_dict(d.get("retention", {})),
            database=DatabaseConfig.from_dict(d.get("database") or {}),
            auth=AuthConfig.from_dict(d.get("auth", {})),
            setup=SetupConfig.from_dict(d.get("setup") or {}),
            channels=ChannelsConfig.from_dict(d.get("channels", {})),
            notifications=NotificationsConfig.from_dict(d.get("notifications", {})),
            docker=DockerConfig.from_dict(d.get("docker", {})),
            proxy=ProxyConfig.from_dict(d.get("proxy", {})),
            ollama=OllamaConfig.from_dict(d.get("ollama", {})),
            codex=CodexConfig.from_dict(d.get("codex", {})),
            antigravity=AntigravityConfig.from_dict(d.get("antigravity", {})),
            workflows=WorkflowRunsConfig.from_dict(d.get("workflows", {})),
            houseofagents=HouseOfAgentsConfig.from_dict(d.get("houseofagents", {})),
            langfuse=LangfuseConfig.from_dict(d.get("langfuse", {})),
            xmemory=XmemoryConfig.from_dict(d.get("xmemory", {})),
            files=FilesConfig.from_dict(d.get("files", {})),
            mcp_endpoint=McpEndpointConfig.from_dict(d.get("mcp_endpoint", {})),
            mcp_apps=McpAppsConfig.from_dict(d.get("mcp_apps") or {}),
            artifacts=ArtifactsConfig.from_dict(d.get("artifacts") or {}),
            mcp_servers=_parse_mcp_servers(d),
            mcp_gateway_url=_normalize_mcp_gateway_url(d.get("mcp_gateway_url")),
            external_agents=ExternalAgentsConfig.from_dict(d.get("external_agents", {})),
            anthropic_api_key=d.get("anthropic_api_key", ""),
            openai_api_key=d.get("openai_api_key", ""),
            brave_search_api_key=d.get("brave_search_api_key", ""),
            claude_oauth_token=str(d.get("claude_oauth_token", "") or ""),
            anthropic_base_url=_normalize_anthropic_base_url(
                d.get("anthropic_base_url"),
            ),
        )


def load_mcp_servers(config_dir: Path | None = None) -> list[McpServerConfig]:
    """Re-read MCP server configs from YAML files.

    Called per session creation and on reload to pick up config changes
    without restarting Nerve.

    Note: Claude Code plugin MCPs are handled separately via the SDK
    ``plugins`` field (--plugin-dir), not through this function.
    """
    if config_dir is None:
        config_dir = Path.cwd()

    merged = _read_config_sources(config_dir)
    return _parse_mcp_servers(merged)


# --- Config directory resolution ---
#
# Nerve commands used to be CWD-sensitive: running `nerve start` from any
# directory other than the install dir silently loaded an empty config and
# reported "fresh install".  Resolution now follows a waterfall so commands
# work from anywhere:
#
#   1. Explicit --config-dir / -c flag
#   2. NERVE_CONFIG_DIR environment variable
#   3. Current directory, if it contains config.yaml or config.local.yaml
#      (preserves the dev workflow of running nerve from a checkout)
#   4. The pointer file ~/.nerve/config_dir (written by `nerve init` and on
#      daemon start), if it names a directory that still has config files
#   5. Current directory (fresh-install fallback)

def _has_config_files(directory: Path) -> bool:
    """True if the directory contains config.yaml or config.local.yaml."""
    try:
        return (directory / "config.yaml").exists() or (
            directory / "config.local.yaml"
        ).exists()
    except OSError:
        return False


def read_config_pointer() -> Path | None:
    """Read the persisted config directory pointer. None if absent/invalid."""
    try:
        raw = paths.config_pointer_file().read_text(encoding="utf-8").strip()
    except (FileNotFoundError, OSError):
        return None
    if not raw:
        return None
    p = Path(raw)
    return p if p.is_dir() else None


def write_config_pointer(config_dir: Path) -> None:
    """Persist the config directory so future commands find it from any CWD.

    Written by `nerve init` (after a successful apply) and on daemon start.
    Best-effort: failure to write must never break the caller.
    """
    pointer = paths.config_pointer_file()
    try:
        pointer.parent.mkdir(mode=0o700, parents=True, exist_ok=True)  # the state dir, owner-only
        pointer.write_text(str(Path(config_dir).expanduser().resolve()), encoding="utf-8")
    except OSError as e:
        logger.warning("Could not write config pointer %s: %s", pointer, e)


def resolve_config_dir(explicit: str | Path | None = None) -> tuple[Path, str]:
    """Resolve the effective config directory.

    Returns (directory, source) where source is one of:
    "flag", "env", "cwd", "pointer", "default".
    """
    if explicit is not None:
        return Path(explicit).expanduser(), "flag"

    env_dir = os.environ.get("NERVE_CONFIG_DIR", "").strip()
    if env_dir:
        return Path(env_dir).expanduser(), "env"

    cwd = Path.cwd()
    if _has_config_files(cwd):
        return cwd, "cwd"

    pointer = read_config_pointer()
    if pointer is not None and _has_config_files(pointer):
        return pointer, "pointer"

    return cwd, "default"


def load_config(config_dir: Path | None = None, *, workspace: Path | None = None) -> NerveConfig:
    """Load and type the effective configuration.

    Merges (lowest→highest precedence) ``workspace/config/settings.yaml``
    (shareable, git-tracked), ``config.yaml`` (machine base), and
    ``config.local.yaml`` (machine secrets/overrides), then resolves
    ``${ENV_VAR}`` references. The workspace location is taken from the
    machine-local config (or the default) before the tracked settings file is
    read — unless ``workspace`` names it explicitly (the host side of a Docker
    deployment, where ``config.yaml`` carries the container path).

    If config_dir is None, the directory is resolved via the waterfall in
    :func:`resolve_config_dir` (flag/env/cwd/pointer), so commands behave the
    same regardless of the caller's working directory.
    """
    if config_dir is None:
        config_dir, _source = resolve_config_dir()

    # Assemble config from workspace/config/settings.yaml + config.yaml +
    # config.local.yaml (lowest→highest precedence) and resolve ${ENV_VAR} refs.
    merged = _read_config_sources(config_dir, workspace=workspace)

    # Surface typos and stale keys instead of silently ignoring them.
    for warning in validate_config_keys(merged):
        logger.warning("config: %s", warning)

    config = NerveConfig.from_dict(merged)
    config.config_dir = Path(config_dir)
    problems = lockdown_workspace_problems(config.workspace) if config.lockdown else []
    for problem in problems:
        # Fail closed: don't boot a locked instance that would take its "tracked"
        # config from somewhere the config repo never saw.
        raise ConfigError(problem)
    for note in lockdown_machine_local_notes(
        merged, read_machine_layers(config_dir) if config.lockdown else None
    ):
        logger.warning("config: %s", note)
    return config


def lockdown_workspace_problems(workspace: Path) -> list[str]:
    """Ways a locked instance's reviewed subtrees aren't the trees they claim.

    Everything else here judges a path against ``<workspace>/config`` or
    ``<workspace>/skills``. That settles whether a path stays inside a subtree,
    and says nothing about whether the subtree is the one the config repo was
    reviewed in. If ``config`` is a symlink out of the workspace, every path
    under it is contained relative to itself, every containment check passes, and
    the whole tracked layer — settings.yaml, the cron files, the gate plugins the
    daemon imports — comes from an untracked directory somewhere else on the box,
    with lockdown itself read from there and reporting that all is well. A
    redirected ``skills`` is the same arrangement one directory over: whatever is
    there gets indexed as model-invocable skills on the next reload.

    So each subtree is judged against the workspace instead, once, and a locked
    instance that fails does not start. The workspace *path* may still be
    anything, including a symlink: where a machine keeps its workspace is a
    machine-local decision and the one thing lockdown never took away.

    Two more ways the same claim fails, checked here for the same reason. A
    subtree can stay inside the workspace and still not be the reviewed tree —
    ``config`` as a symlink to a sibling directory — and ``settings.yaml`` alone
    can leave it while everything around it stays put.

    One problem here is not about a subtree at all: whether the workspace has a
    git remote. It belongs with these because it is the same claim from the other
    side — the reviewed surface is only reviewed if reviewed changes can reach it.
    See :func:`_workspace_remote_problem`.

    Every problem found is reported rather than the first: an operator fixing a
    layout wants the whole list, and the caller that refuses to boot only needs
    one of them.
    """
    problems: list[str] = []
    config_root = workspace_config_dir(workspace)
    for reviewed in (Path(workspace) / name for name in REVIEWED_DIRS):
        if not _is_within(reviewed, workspace):
            problems.append(
                f"lockdown is enabled but the reviewed subtree {reviewed} resolves "
                f"to {_resolved(reviewed)}, outside the workspace "
                f"{_resolved(workspace)} — so nothing it holds is part of the "
                f"reviewed repo. A locked instance reads {reviewed.name}/ only "
                f"from the workspace itself."
            )
        elif reviewed.is_symlink():
            # Contained, and still not the reviewed tree. git does not descend
            # into a symlinked directory, so `git status -- <ws>/config` reports
            # nothing whatever is under there: sync calls the workspace clean
            # while the daemon reads settings.yaml, and imports cron/gates/*.py,
            # from a directory the config repo has never seen a single file of.
            # A redirected skills/ is the same arrangement, with the skill index
            # reading whatever the link points at.
            problems.append(
                f"lockdown is enabled but the reviewed subtree {reviewed} is a "
                f"symlink to {_resolved(reviewed)}. git does not track anything "
                f"through a symlinked directory, so no file under it is part of "
                f"the reviewed repo and a sync would report the workspace clean "
                f"regardless of what it holds. A locked instance's "
                f"{reviewed.name}/ must be a real directory."
            )

    # The subtree can be the reviewed tree and this one file still not be part of
    # it. settings.yaml carries the lockdown flag itself, the auth secret and
    # every cron path, so a symlink here is the whole tracked layer arriving from
    # somewhere the reviewer never looked — including from an ordinary workspace
    # file the agent may write, which is why "still inside the workspace" is not
    # good enough. The write guard refuses the name; this refuses the instance,
    # because a file that is already in place was never written through the guard.
    settings = workspace_settings_file(workspace)
    if not _is_within(settings, config_root):
        problems.append(
            f"lockdown is enabled but the tracked settings file {settings} resolves "
            f"to {_resolved(settings)}, outside the tracked config subtree "
            f"{_resolved(config_root)} — so the file that states lockdown, and "
            f"everything else this instance runs on, is not part of the reviewed "
            f"repo. A locked instance reads its settings only from the workspace's "
            f"own config/ directory."
        )

    remote = _workspace_remote_problem(Path(workspace))
    if remote:
        problems.append(remote)
    return problems


def _workspace_remote_problem(workspace: Path) -> str | None:
    """Why this locked workspace has nowhere to receive reviewed config from.

    Lockdown refuses every local change to the reviewed surface and its refusals
    say so, naming the PR flow as the way to change config. That flow ends in a
    git pull: sync is the only route left in. A locked workspace that is not a
    repository, or is one with no remote, has no route at all — every local
    change is refused and no remote change can arrive, so the instance keeps the
    configuration it happens to hold and nothing on the box says why. Nothing
    else reports it, because every other check here judges a tree that is present
    and this one is about a tree that can never change.

    Refused rather than ignored, for the reason the other two rules exist:
    ``lockdown`` in config.yaml/config.local.yaml is not read, and
    ``NERVE_LOCKDOWN`` can lock but never unlock, both so that a machine-local
    change cannot turn lockdown off. ``git remote remove origin`` is a
    machine-local change. Honoring the flag only when a remote happens to be
    configured would make it one more way to unlock the box.

    Any remote counts. Which one to fetch is sync's decision, not this one's:
    with ``workspace_sync.branch`` unset it follows the current branch's own
    upstream, which need not be named ``origin``, so demanding that name would
    refuse a workspace that syncs today. Whether the periodic loop is enabled is
    not asked either — ``nerve config sync`` and ``POST /api/config/sync`` are
    manual routes that work on a locked box with the loop off, so a remote is a
    route regardless.

    Git being unusable is treated as no remote. The answer decides whether a
    locked instance starts, and "could not tell" is not "yes"; a box that cannot
    run git cannot sync either.
    """
    # Imported inside the function because sync_service imports this module. Its
    # git runner is the one the sync route itself uses: captured, timed out and
    # incapable of raising, which is what a call on the config load path needs.
    from nerve.sync_service import _git, is_git_repo

    if not is_git_repo(workspace):
        found = f"the workspace {workspace} is not a git repository"
        remedy = "Clone the config repo as the workspace"
    else:
        listed = _git(["remote"], workspace)
        if listed.returncode == 0 and listed.stdout.strip():
            return None
        if listed.returncode == 0:
            found = f"the workspace repository {workspace} has no git remote"
            remedy = "Add the config repo as a remote (git remote add origin <url>)"
        else:
            found = (
                f"git could not list the remotes of the workspace repository "
                f"{workspace}: {listed.stderr.strip() or listed.stdout.strip()}"
            )
            remedy = "Fix the error git reports"
    return (
        f"lockdown is enabled but {found}, so reviewed config has no way to reach "
        f"this instance. A locked instance refuses every local change to its "
        f"reviewed surface and takes changes only as a merged commit that sync "
        f"pulls in, so it would keep the config it currently holds for good. "
        f"{remedy}, or drop lockdown from the tracked settings."
    )


def _has_dotted(data: dict[str, Any], dotted: str) -> bool:
    """Whether ``dotted`` names a key present in ``data``.

    Presence, not truthiness: ``enabled: false`` and ``accounts: []`` are stated
    values, and reporting them as unstated would be wrong.
    """
    node: Any = data
    for part in dotted.split("."):
        if not isinstance(node, dict) or part not in node:
            return False
        node = node[part]
    return True


def lockdown_machine_local_notes(
    merged: dict[str, Any], machine: dict[str, Any] | None = None
) -> list[str]:
    """Machine-local settings a locked bundle leaves for the defaults to decide.

    Lockdown reads only the tracked settings, so a key whose natural home is
    ``config.yaml`` has nowhere left to be said — and the declared default
    silently answers for it on every box in the fleet. That is invisible in the
    diff of the change that turned lockdown on, which is exactly when someone
    could still do something about it, so name it while the config is being
    loaded and while it is being validated.

    The per-box answer belongs in the tracked settings as an ``${ENV_VAR}``
    reference; that is the only channel a locked instance still has.

    ``machine`` is the dropped ``config.yaml``/``config.local.yaml`` overlay,
    which callers still hold at the point lockdown discards it. Without it this
    function can only report that a key is absent from the tracked settings, and
    most machine-local keys are legitimately absent with an acceptable default —
    so warning on all of them is noise. With it, the note fires only when a local
    file states something that lockdown is about to ignore.
    """
    if not _as_lockdown(merged.get("lockdown")):
        return []
    notes: list[str] = []

    if machine:
        # The list of machine-local paths lives next to the wizard split it
        # mirrors, and is guarded by tests in both directions. Imported inside the
        # function because nerve.migrate imports this module.
        from nerve.migrate import _is_machine_local, _leaf_paths

        # `workspace` is the one key lockdown keeps, so it is never dropped.
        dropped = sorted(
            path
            for path in _leaf_paths(machine)
            if path != "workspace" and not _has_dotted(merged, path)
        )
        shareable = [p for p in dropped if not _is_machine_local(p)]
        local_only = [p for p in dropped if _is_machine_local(p)]
        if shareable:
            notes.append(
                f"{', '.join(shareable)} are set in config.yaml/config.local.yaml"
                " and not in the tracked settings. Lockdown does not read those"
                " files, so this instance is using the declared defaults."
                " These values are shareable: move them to"
                " workspace/config/settings.yaml."
            )
        if local_only:
            notes.append(
                f"{', '.join(local_only)} are machine-local, so lockdown leaves"
                " them at their declared defaults. If a default is not the right"
                " answer for this box, state the key in the tracked settings as"
                " a ${VAR} reference."
            )

    telegram = merged.get("telegram")
    telegram = telegram if isinstance(telegram, dict) else {}
    if telegram.get("bot_token") and "enabled" not in telegram:
        notes.append(
            "workspace/config/settings.yaml sets telegram.bot_token but not "
            "telegram.enabled, and lockdown does not read config.yaml (where "
            "`nerve init` puts it) — so the Telegram bot stays OFF on this "
            "instance. Set telegram.enabled in the tracked settings, using "
            "${VAR} if the answer differs per machine."
        )
    return notes


# --- Unknown-key validation ---

# YAML keys that are intentionally not dataclass fields — keyed by dotted
# prefix ("" is the top level). github_token is read from config.local.yaml by
# the Docker entrypoint, not by NerveConfig (claude_oauth_token became a field:
# the Claude backend exports it to the CLI).
#
# The `<channel>.source` entries are the transport's own spelling of
# ChannelSourceConfig's `allow_conversations` / `deny_conversations`:
# `from_dict` reads `allow_{subject}`, so Slack writes `allow_channels` and
# Telegram `allow_chats`. The validator compares against dataclass field
# names, which inverts the answer without these — the two spellings that
# work would be reported as ignored, and `allow_conversations`, which no
# transport ever reads, would validate clean. Listing them here rather than
# teaching the walk about the remap keeps a real typo (`allow_channel`)
# reported, which making the subtree opaque would not.
_EXTRA_ALLOWED_KEYS: dict[str, set[str]] = {
    "": {"github_token"},
    "slack.source": {"allow_channels", "deny_channels"},
    "telegram.source": {"allow_chats", "deny_chats"},
}

# Subtrees we don't descend into: free-form mappings or lists of mappings
# whose schema isn't a nested dataclass.
_OPAQUE_PREFIXES = {
    "mcp_servers",
    "memory.categories",
    "external_agents.targets",
    "docker.extra_mounts",
    "langfuse.redact_patterns",
}


def validate_config_keys(merged: dict) -> list[str]:
    """Compare a merged config dict against the NerveConfig dataclass tree.

    Returns human-readable warnings for keys that no dataclass field will
    ever read (typos, removed options). Warning-only by design — unknown
    keys must not break startup (forward/backward compatibility).
    """
    import dataclasses

    warnings: list[str] = []

    def _walk(d: dict, cls: type, prefix: str) -> None:
        field_map = {f.name: f for f in dataclasses.fields(cls)}
        allowed_extra = _EXTRA_ALLOWED_KEYS.get(prefix, set())
        for key, value in d.items():
            dotted = f"{prefix}.{key}" if prefix else key
            if key not in field_map:
                if key in allowed_extra:
                    continue
                warnings.append(
                    f"unknown key '{dotted}' — it is ignored (typo or removed option?)"
                )
                continue
            if dotted in _OPAQUE_PREFIXES:
                continue
            # Descend into nested dataclasses only
            ftype = field_map[key].type
            nested = _resolve_dataclass(ftype)
            if nested is not None and isinstance(value, dict):
                _walk(value, nested, dotted)
            elif dotted == "sync.hosted_sources" and isinstance(value, dict):
                for name, entry in value.items():
                    if isinstance(entry, dict):
                        _walk(entry, HostedSourceConfig, f"{dotted}.{name}")

    def _resolve_dataclass(ftype: Any) -> type | None:
        """Map a (possibly string) field annotation to a dataclass type."""
        if isinstance(ftype, type) and dataclasses.is_dataclass(ftype):
            return ftype
        if isinstance(ftype, str):
            candidate = globals().get(ftype)
            if isinstance(candidate, type) and dataclasses.is_dataclass(candidate):
                return candidate
        return None

    _walk(merged, NerveConfig, "")
    return warnings


# --- Write-back helpers ---


def append_telegram_allowed_user(config_dir: Path, user_id: int) -> bool:
    """Append a Telegram user ID to telegram.allowed_users in config.local.yaml.

    Used by the pairing flow. Reads, merges, and rewrites the local config
    (config.local.yaml is generated — comment loss is acceptable there).
    Returns True if the file was updated (False if the ID was already present).

    Blocked under lockdown: config.local.yaml isn't even loaded when locked, and
    tracked config is remote-only — pair by updating the workspace repo instead.
    """
    ensure_not_locked("add a Telegram user")
    local_path = Path(config_dir) / "config.local.yaml"
    data: dict[str, Any] = {}
    if local_path.exists():
        try:
            data = yaml.safe_load(local_path.read_text(encoding="utf-8")) or {}
        except yaml.YAMLError as e:
            logger.error("Cannot parse %s to persist pairing: %s", local_path, e)
            return False

    telegram = data.setdefault("telegram", {})
    users = telegram.setdefault("allowed_users", [])
    if user_id in users:
        return False
    users.append(user_id)

    # The file holds the signing secret and the password hash, so it is written
    # owner-only. ``paths.InsecureFileError`` propagates: ``False`` already
    # means "the id was already there", so a failure must not return it.
    paths.write_private_text(
        local_path,
        "# Nerve — Secrets (gitignored)\n"
        "# API keys, tokens, and other sensitive configuration.\n\n"
        + yaml.safe_dump(data, default_flow_style=False, sort_keys=False),
    )
    logger.info("Persisted Telegram user %d to %s", user_id, local_path)
    return True


# Singleton config instance, loaded lazily
_config: NerveConfig | None = None


def get_config() -> NerveConfig:
    """Get the global config instance. Loads from CWD on first call."""
    global _config
    if _config is None:
        _config = load_config()
    return _config


def loaded_config() -> NerveConfig | None:
    """The global config if one is loaded, without loading it."""
    return _config


def set_config(config: NerveConfig) -> None:
    """Override the global config (for testing or CLI-driven loading)."""
    global _config
    _config = config


class LockdownError(RuntimeError):
    """Raised when a runtime edit to tracked config is attempted under lockdown."""


def is_locked() -> bool:
    """True if the *loaded* config puts this instance in lockdown.

    A statement about the process, not about the box: with no config loaded there
    is no lockdown state and this answers False. That is a fail-open, and it is
    reachable — the CLI hands ``config=None`` to the commands that exist to repair
    a config which failed to load, and never calls :func:`set_config` on that
    path. Left as it is deliberately, because every caller of the guards below is
    a server-side write path that runs with a loaded config, and making this read
    files would put I/O behind a predicate called on every skill toggle to protect
    a case none of them are in.

    What that does mean is that a guard cannot be *added* by calling this from a
    command on the ``config=None`` path and expecting it to hold. Such a caller
    has to be given the flag explicitly.
    """
    return _config is not None and bool(_config.lockdown)


def ensure_not_locked(action: str = "modify configuration") -> None:
    """Raise :class:`LockdownError` if locked. Call before any runtime edit to
    tracked config (skills, cron, pairing, ...)."""
    if is_locked():
        raise LockdownError(
            f"Cannot {action}: this instance is in lockdown (remote-only, "
            "read-only). Change config via a PR to the workspace repo instead."
        )


def ensure_path_not_tracked_config(path: Path, action: str = "write") -> None:
    """Refuse, under lockdown, to touch a path in the workspace's reviewed surface.

    The other guards sit in front of a specific operation — creating a skill,
    persisting a pairing — and know what they are about to change. This one is
    for the endpoints that take a caller-supplied path anywhere under the
    workspace: whether they are editing tracked config is a property of the
    argument, not of the endpoint. Left unguarded, ``<workspace>/config/`` is
    reachable through them, which means both ``settings.yaml`` (including the
    ``lockdown`` flag itself) and ``cron/gates/*.py``, which the daemon imports
    and runs. Either one turns lockdown off from inside the box it is meant to be
    protecting. ``skills/`` and the root instruction files are reachable the same
    way and decide what the agent does next, so they are judged the same.

    A path outside that surface is none of lockdown's business — the workspace is
    also the agent's working directory, and normal files there are the point.
    """
    reason = tracked_config_write_refusal(path)
    if reason:
        raise LockdownError(f"Cannot {action} {path}: {reason}")


def tracked_config_write_refusal(path: Path | str) -> str | None:
    """Why a locked instance refuses to write ``path``, or ``None`` to allow it.

    The same rule as :func:`ensure_path_not_tracked_config`, phrased as a value
    rather than an exception, because the agent backends express a refusal by
    returning one — a raise there aborts the turn instead of telling the model
    what to do differently. The wording is aimed at the model for that reason:
    it names the alternative, so a capable agent routes to the review flow rather
    than retrying the same write with a different tool.

    A relative path is taken as relative to the workspace, which is the agent's
    working directory. That can in principle over-refuse for an agent that has
    changed directory into a subtree of its own with a ``config/`` in it; erring
    that way costs a clear message and a retry, and erring the other way is the
    hole this exists to close.

    Every member of :func:`workspace_reviewed_paths` is judged, not ``config/``
    alone. ``skills/`` and the root instruction files are refused by the named
    operations already — ``create_skill`` and friends — and leaving them writable
    here left the whole point of those refusals reachable by the plainest tool
    the agent has: write ``skills/x/SKILL.md``, wait for the reload that indexes
    it, and no 403 was ever involved.

    Both views of the path are checked, because a symlink is the case where they
    disagree and each direction of the disagreement is a way through. Resolving
    catches a path that arrives from outside and lands in the surface — a link in
    the workspace pointing at ``config/``, a directory link, a ``..`` climb. The
    lexical name catches the reverse: a symlink sitting *at* a reviewed path
    resolves elsewhere, and a guard that only resolved would decide the write was
    outside the surface and allow it, while the daemon goes on loading that name
    as tracked config.
    """
    if not is_locked():
        return None
    workspace = get_config().workspace
    target = Path(path)
    if not target.is_absolute():
        target = workspace / target
    for reviewed in workspace_reviewed_paths(workspace):
        if _is_within(target, reviewed) or _is_lexically_within(target, reviewed):
            return (
                f"this instance is in lockdown (remote-only, read-only) and "
                f"{target} is part of {reviewed}, which only a reviewed, merged "
                f"change to the workspace repo may alter. Open a pull request "
                f"against that repo instead; the instance will pick the change up "
                f"when it syncs. Memory, task files and the rest of the workspace "
                f"are still writable."
            )
    return None

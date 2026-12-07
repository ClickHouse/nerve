"""Install faster-whisper and a model in an environment of its own.

Everything lives under ``<NERVE_HOME>/transcription/``:

    envs/<lock>-<id>/  virtual environments with faster-whisper, each built in
                       a directory of its own and stamped with its lock
                       (.nerve-requirements.sha256)
    env                names the one in use; switched atomically
    install.lock       held by one installation at a time (the bot, the CLI)
    update-failed.json the last failed update to a new lock, retried a day later
    venv/              where an environment lived before; used until replaced
    models/            the Hugging Face cache the models download into
    models/<name>.ready  written once a model downloaded completely
    model              the model installed for this host on its own
    install-failed.json  the last failed attempt, so it is not retried at once

Nobody is asked: :func:`ensure_installed` installs the model recommended for
the host when the Telegram bot starts, or skips when none fits.

Nerve's own environment is not touched: faster-whisper brings CTranslate2,
ONNX Runtime and PyAV, which Nerve does not otherwise need. The environment
is built with ``uv`` when it is on PATH, else with ``venv`` and ``pip``, from
``requirements.txt`` beside this file: every package of the tree at an exact
version with its hashes, installed with ``--require-hashes`` and wheels only,
so a host installs what was reviewed and nothing a package index serves that
day. ``requirements.in`` holds the direct pins; the header of
``requirements.txt`` has the command that compiles it.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import logging
import os
import shutil
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path
from typing import TYPE_CHECKING, Callable

from nerve import paths
from nerve.transcription.host import MODELS, detect_host, model_named, recommend

if TYPE_CHECKING:
    from nerve.config import TranscriptionConfig

logger = logging.getLogger(__name__)

FASTER_WHISPER_VERSION = "1.2.1"
# The locked tree (see the module docstring); a test checks that it pins
# FASTER_WHISPER_VERSION and that every requirement carries hashes.
REQUIREMENTS = Path(__file__).with_name("requirements.txt")

# Installing the package resolves and downloads a few hundred megabytes; a
# large model is over 3 GB.
_INSTALL_TIMEOUT = 30 * 60
_DOWNLOAD_TIMEOUT = 90 * 60
# A failed automatic install is tried again after this long, not at every start.
RETRY_AFTER_SECONDS = 24 * 60 * 60


class InstallError(Exception):
    """The environment or the model could not be installed.

    ``cancelled`` is set when Nerve stopped it (see :func:`cancel_running`):
    not a failure, so it is tried again at the next start.
    """

    def __init__(self, message: str, *, cancelled: bool = False):
        super().__init__(message)
        self.cancelled = cancelled


def transcription_home() -> Path:
    return paths.nerve_path("transcription")


def _envs_dir() -> Path:
    return transcription_home() / "envs"


def _pointer() -> Path:
    return transcription_home() / "env"


def _legacy_venv() -> Path:
    return transcription_home() / "venv"


def venv_dir() -> Path:
    """The environment in use: the one ``env`` names, else the older ``venv``."""
    try:
        name = _pointer().read_text(encoding="utf-8").strip()
    except OSError:
        name = ""
    if name and name not in {".", ".."} and "/" not in name and "\\" not in name:
        return _envs_dir() / name
    return _legacy_venv()


def models_dir() -> Path:
    return transcription_home() / "models"


def _python_in(env: Path) -> Path:
    if os.name == "nt":
        return env / "Scripts" / "python.exe"
    return env / "bin" / "python"


def venv_python() -> Path:
    return _python_in(venv_dir())


def worker_path() -> Path:
    return Path(__file__).with_name("worker.py")


def _ready_marker(model: str) -> Path:
    return models_dir() / f"{model}.ready"


def _auto_model_file() -> Path:
    return transcription_home() / "model"


def _failure_file() -> Path:
    return transcription_home() / "install-failed.json"


def chosen_model(settings: TranscriptionConfig) -> str:
    """The model in use: ``transcription.model``, else the one installed automatically."""
    if settings.model:
        return settings.model
    try:
        name = _auto_model_file().read_text(encoding="utf-8").strip()
    except OSError:
        return ""
    return name if model_named(name) else ""


def last_failure() -> dict | None:
    """The last failed install: ``{"model", "error", "at"}`` (epoch seconds), or None."""
    try:
        data = json.loads(_failure_file().read_text(encoding="utf-8"))
        return {"model": str(data["model"]), "error": str(data["error"]), "at": float(data["at"])}
    except (OSError, ValueError, KeyError, TypeError):
        return None


def ensure_installed(
    settings: TranscriptionConfig,
    *,
    progress: Callable[[str], None] = lambda _line: None,
    force: bool = False,
    stop: threading.Event | None = None,
) -> str | None:
    """Make the model for voice messages ready; returns it, or None to skip.

    Off (``transcription.enabled: false``): nothing. With
    ``transcription.model`` set, that model; else the one installed before,
    or the one recommended for this host, or None when none fits the memory
    or the disk. A failure is recorded and raised; until
    :data:`RETRY_AFTER_SECONDS` have passed the same model is not tried
    again, unless *force* (the CLI) asks.
    """
    if not settings.enabled:
        return None
    if settings.model:
        model = settings.model
    else:
        current = chosen_model(settings)
        if current and is_installed(current):
            return _refreshed(current, progress, stop, force)
        recommended = recommend(detect_host(transcription_home()))
        if recommended is None:
            logger.info(
                "Voice transcription skipped: no Whisper model fits the memory "
                "or the free disk space of this host"
            )
            return None
        model = recommended
    if is_installed(model):
        ready = _refreshed(model, progress, stop, force)
        if not settings.model:
            _auto_model_file().write_text(model + "\n", encoding="utf-8")
        return ready
    failure = last_failure()
    if (
        not force and failure is not None and failure["model"] == model
        and time.time() - failure["at"] < RETRY_AFTER_SECONDS
    ):
        return None
    try:
        install(model, progress=progress, stop=stop)
    except InstallError as e:
        if e.cancelled:
            raise
        transcription_home().mkdir(parents=True, exist_ok=True)
        _failure_file().write_text(
            json.dumps({"model": model, "error": str(e), "at": time.time()}), encoding="utf-8",
        )
        raise
    _failure_file().unlink(missing_ok=True)
    if not settings.model:
        _auto_model_file().write_text(model + "\n", encoding="utf-8")
    return model


def _lock_digest() -> str:
    return hashlib.sha256(REQUIREMENTS.read_bytes()).hexdigest()


def _environment_stamp(env: Path | None = None) -> Path:
    return (env or venv_dir()) / ".nerve-requirements.sha256"


def environment_current() -> bool:
    """True when the environment in use was built from the requirements.txt shipped now."""
    try:
        stamp = _environment_stamp().read_text(encoding="utf-8").strip()
    except OSError:
        return False
    return stamp == _lock_digest() and venv_python().is_file()


@contextlib.contextmanager
def _install_lock(progress: Callable[[str], None], stop: threading.Event | None):
    """One installation at a time, across processes: the bot's and the CLI's.

    Waits while another one runs (stopped by *stop*, given up after the
    download timeout). Without fcntl (Windows) there is no lock.
    """
    try:
        import fcntl
    except ImportError:
        yield
        return
    home = transcription_home()
    home.mkdir(parents=True, exist_ok=True)
    with open(home / "install.lock", "a+") as handle:
        deadline = time.monotonic() + _DOWNLOAD_TIMEOUT
        waiting = False
        while True:
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if stop is not None and stop.is_set():
                    raise InstallError("Installing was stopped", cancelled=True) from None
                if time.monotonic() > deadline:
                    raise InstallError("Another installation did not finish in time") from None
                if not waiting:
                    progress("Waiting for another installation to finish")
                    waiting = True
                time.sleep(1)
        try:
            yield
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


def _update_failure_file() -> Path:
    return transcription_home() / "update-failed.json"


def environment_retry_delay() -> float | None:
    """Seconds until a failed update for this lock should be tried again."""
    try:
        failed = json.loads(_update_failure_file().read_text(encoding="utf-8"))
        if failed["lock"] == _lock_digest():
            return RETRY_AFTER_SECONDS - (time.time() - float(failed["at"]))
    except (OSError, ValueError, KeyError, TypeError):
        pass
    return None


def _refreshed(
    model: str, progress: Callable[[str], None], stop: threading.Event | None,
    force: bool = False,
) -> str:
    """*model*, after an environment built from an older lock got the locked versions.

    A Nerve update can change requirements.txt (a security fix in the tree);
    the model stays, and a new environment with the locked versions is built
    beside the one in use, which voice messages keep using until the switch
    (see _install_environment). If that fails the environment in place keeps
    working; like an install, the same lock is tried again a day later, or
    at once when *force* asks.
    """
    if environment_current():
        return model
    digest = _lock_digest()
    delay = environment_retry_delay()
    if delay is not None and delay > 0 and not force:
        return model
    progress("Updating the environment to the locked versions")
    try:
        with _install_lock(progress, stop):
            _install_environment(progress=progress, stop=stop)
    except InstallError as e:
        if e.cancelled:
            raise
        logger.warning(
            "Voice transcription: updating the environment to the locked versions "
            "failed; the installed one stays in use, next attempt in a day: %s", e,
        )
        _update_failure_file().write_text(
            json.dumps({"lock": digest, "error": str(e), "at": time.time()}), encoding="utf-8",
        )
        return model
    _update_failure_file().unlink(missing_ok=True)
    return model


def is_installed(model: str) -> bool:
    """True when the environment exists and *model* downloaded completely."""
    return bool(model) and venv_python().is_file() and _ready_marker(model).is_file()


def installed_models() -> list[str]:
    """The offered models that are ready here, smallest first."""
    return [m.name for m in MODELS if is_installed(m.name)]


# What the installer and the worker may see of Nerve's environment. They run
# third-party code (pip may build a package), so credentials stay out: the
# Docker entrypoint exports ANTHROPIC_API_KEY, CLAUDE_CODE_OAUTH_TOKEN and
# GH_TOKEN. UV_PROJECT_ENVIRONMENT would make uv act on Nerve's own venv, and
# VIRTUAL_ENV, PYTHONPATH and PYTHONHOME would change what python imports.
_ENV_NAMES = frozenset({
    "PATH", "HOME", "USER", "LOGNAME", "LANG", "TZ", "TMPDIR", "TMP", "TEMP",
    "SYSTEMROOT", "XDG_CACHE_HOME", "XDG_DATA_HOME",
    "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY", "ALL_PROXY",
    "http_proxy", "https_proxy", "no_proxy", "all_proxy",
    "SSL_CERT_FILE", "SSL_CERT_DIR", "REQUESTS_CA_BUNDLE", "CURL_CA_BUNDLE",
})
_ENV_PREFIXES = ("LC_", "HF_", "HUGGINGFACE_", "PIP_", "UV_")
_ENV_DENIED = frozenset({"UV_PROJECT_ENVIRONMENT", "HF_TOKEN", "HUGGING_FACE_HUB_TOKEN"})


def subprocess_env() -> dict[str, str]:
    """The environment for the installer and the worker: an allowlist (above)."""
    env = {
        k: v for k, v in os.environ.items()
        if k not in _ENV_DENIED and (k in _ENV_NAMES or k.startswith(_ENV_PREFIXES))
    }
    env["HF_HUB_DISABLE_TELEMETRY"] = "1"
    env["PYTHONIOENCODING"] = "utf-8"
    return env


# Children of installs in progress, each with the event that stops its
# install, so stopping the bot can end them rather than wait up to an hour
# for a download inside a worker thread.
_running: dict[subprocess.Popen, threading.Event] = {}
_running_lock = threading.Lock()


def cancel(stop: threading.Event) -> None:
    """Stop the install that *stop* was given to; it is not a failure."""
    stop.set()
    with _running_lock:
        procs = [proc for proc, event in _running.items() if event is stop]
    for proc in procs:
        proc.kill()


def _run(
    cmd: list[str], *, timeout: int, what: str, stop: threading.Event | None = None,
) -> str:
    stop = stop or threading.Event()
    if stop.is_set():
        raise InstallError(f"{what} was stopped", cancelled=True)
    try:
        proc = subprocess.Popen(
            cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            env=subprocess_env(),
        )
    except OSError as e:
        raise InstallError(f"{what} could not start: {e}") from None
    with _running_lock:
        stopped = stop.is_set()
        if not stopped:
            _running[proc] = stop
    try:
        if stopped:
            proc.kill()
        stdout, stderr = proc.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.communicate()
        raise InstallError(f"{what} took longer than {timeout // 60} minutes") from None
    finally:
        with _running_lock:
            _running.pop(proc, None)
    if stop.is_set():
        raise InstallError(f"{what} was stopped", cancelled=True)
    if proc.returncode != 0:
        tail = "\n".join((stderr or stdout).strip().splitlines()[-15:])
        raise InstallError(f"{what} failed (exit {proc.returncode}):\n{tail}")
    return stdout


def install(
    model: str,
    *,
    progress: Callable[[str], None] = lambda _line: None,
    python: str | None = None,
    stop: threading.Event | None = None,
) -> None:
    """Make *model* ready: the environment, the model files, then a check.

    Safe to run again: an existing environment is reused and brought to the
    pinned version, one whose python is gone (a new base image, a broken
    earlier attempt) is built again, and a model already downloaded is only
    checked. The check transcribes a second of silence, so a model is ready
    only once it loads and audio decodes.
    """
    if model_named(model) is None:
        names = ", ".join(m.name for m in MODELS)
        raise InstallError(f"Unknown model {model!r}; choose one of: {names}")
    with _install_lock(progress, stop):
        _install_environment(progress=progress, python=python, stop=stop)
        if is_installed(model):
            # Another installation made it ready while this one waited.
            progress(f"The {model} model is ready")
            return
        _download_model(model, progress=progress, stop=stop)


def _download_model(
    model: str, *, progress: Callable[[str], None], stop: threading.Event | None,
) -> None:
    size = model_named(model).download_mb
    progress(f"Downloading the {model} model (about {size} MB)")
    models_dir().mkdir(parents=True, exist_ok=True)
    worker = [str(venv_python()), "-I", str(worker_path())]
    target = ["--model", model, "--models-dir", str(models_dir())]
    stdout = _run([*worker, "download", *target],
                  timeout=_DOWNLOAD_TIMEOUT, what=f"Downloading the {model} model", stop=stop)
    progress(f"Checking the {model} model")
    _run([*worker, "check", *target], timeout=_INSTALL_TIMEOUT, what=f"Checking the {model} model", stop=stop)
    _ready_marker(model).write_text(stdout.strip() + "\n", encoding="utf-8")
    progress(f"The {model} model is ready")


def _install_environment(
    *,
    progress: Callable[[str], None] = lambda _line: None,
    python: str | None = None,
    stop: threading.Event | None = None,
) -> None:
    """The environment with the locked tree: built beside the one in use, then switched.

    Called with :func:`_install_lock` held. Never installed into the
    environment in use, where a worker started meanwhile would import a
    half-written package, nor into the one ``env`` names even when it is
    broken: each build has a directory of its own, ``envs/<lock>-<id>``,
    is stamped, and ``env`` is rewritten atomically to name it, so a worker
    uses either a whole old tree or the whole new one. The one replaced
    stays until the next switch (a worker may still run from it); older ones
    are removed. One already built from this lock is kept as it is.
    """
    if environment_current():
        return
    base_python = python or sys.executable
    digest = _lock_digest()
    target = _envs_dir() / f"{digest[:16]}-{uuid.uuid4().hex[:8]}"
    previous = venv_dir()
    _envs_dir().mkdir(parents=True, exist_ok=True)
    _remove_unfinished_builds(keep=previous)
    pointer = _pointer()
    partial = pointer.with_suffix(f".{target.name}.part")
    try:
        _build_environment(target, digest, base_python, progress, stop)
        partial.write_text(target.name + "\n", encoding="utf-8")
        os.replace(partial, pointer)
    except BaseException:
        # An interruption can arrive just after the pointer switched.
        if venv_dir() != target:
            shutil.rmtree(target, ignore_errors=True)
        with contextlib.suppress(OSError):
            partial.unlink(missing_ok=True)
        raise

    _remove_old_environments(keep={target, previous if _python_in(previous).is_file() else target})


def _remove_unfinished_builds(keep: Path) -> None:
    """Builds without their stamp: left by a crash or a kill. *keep* is the one in use."""
    if not _envs_dir().is_dir():
        return
    for env in _envs_dir().iterdir():
        if env.is_dir() and env != keep and not _environment_stamp(env).is_file():
            shutil.rmtree(env, ignore_errors=True)


def _build_environment(
    target: Path, digest: str, base_python: str,
    progress: Callable[[str], None], stop: threading.Event | None,
) -> None:
    uv = shutil.which("uv")
    progress("Creating the environment")
    if uv:
        _run([uv, "venv", "--python", base_python, str(target)],
             timeout=_INSTALL_TIMEOUT, what="Creating the environment", stop=stop)
    else:
        _run([base_python, "-m", "venv", str(target)],
             timeout=_INSTALL_TIMEOUT, what="Creating the environment", stop=stop)

    package = f"faster-whisper=={FASTER_WHISPER_VERSION}"
    progress(f"Installing {package}")
    # Exactly the locked tree: hashes checked, no source builds.
    locked = ["--require-hashes", "--only-binary", ":all:", "-r", str(REQUIREMENTS)]
    python_path = str(_python_in(target))
    if uv:
        _run([uv, "pip", "install", "--python", python_path, *locked],
             timeout=_INSTALL_TIMEOUT, what=f"Installing {package}", stop=stop)
    else:
        _run([python_path, "-m", "pip", "install", "--disable-pip-version-check", *locked],
             timeout=_INSTALL_TIMEOUT, what=f"Installing {package}", stop=stop)
    # Written last: a directory without it is an unfinished build.
    _environment_stamp(target).write_text(digest + "\n", encoding="utf-8")


def _remove_old_environments(keep: set[Path]) -> None:
    """Every environment but *keep*: the one in use and the one it replaced."""
    candidates = [_legacy_venv()]
    if _envs_dir().is_dir():
        candidates += [d for d in _envs_dir().iterdir() if d.is_dir()]
    for env in candidates:
        if env not in keep and (env.exists() or env.is_symlink()):
            shutil.rmtree(env, ignore_errors=True)

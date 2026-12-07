"""Tests for local voice transcription (nerve.transcription) and its setup.

No test installs faster-whisper or downloads a model: the installer's
commands are recorded, and the worker is a small script standing in for the
transcription environment's python.
"""

import errno
import json
import stat
import sys
import types
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml
from click.testing import CliRunner

from nerve import transcription
from nerve.cli import _transcription_lines, main
from nerve.config import NerveConfig, TranscriptionConfig
from nerve.transcription import host as host_mod
from nerve.transcription import installer, worker
from nerve.transcription.host import GIB, HostInfo, recommend

_GB = 1000 ** 3


def _host(cpus=10, memory_gib=7.8, disk_gb=345, arch="x86_64") -> HostInfo:
    return HostInfo(
        cpus=cpus,
        memory_bytes=None if memory_gib is None else int(memory_gib * GIB),
        disk_free_bytes=None if disk_gb is None else int(disk_gb * _GB),
        arch=arch,
    )


# --------------------------------------------------------------------------- #
#  Host and recommendation                                                    #
# --------------------------------------------------------------------------- #

@pytest.mark.parametrize(("host", "model"), [
    (_host(cpus=10, memory_gib=7.8), "large-v3-turbo"),
    (_host(cpus=8, memory_gib=6), "large-v3-turbo"),
    (_host(cpus=8, memory_gib=4), "small"),
    (_host(cpus=4, memory_gib=4), "small"),
    (_host(cpus=2, memory_gib=2), "base"),
    (_host(cpus=1, memory_gib=1), "base"),
    (_host(cpus=10, memory_gib=None, disk_gb=None), "large-v3-turbo"),
    # ARM CPUs decode slower: small, however many CPUs.
    (_host(cpus=10, memory_gib=7.8, arch="aarch64"), "small"),
    (_host(cpus=10, memory_gib=7.8, arch="arm64"), "small"),
])
def test_recommendation_follows_the_host(host, model):
    assert recommend(host) == model


def test_a_full_disk_steps_down_to_a_smaller_model():
    # 2 GB free: not enough for large-v3-turbo (1.6 GB + room), enough for small.
    assert recommend(_host(cpus=10, memory_gib=16, disk_gb=2)) == "small"
    assert recommend(_host(cpus=10, memory_gib=16, disk_gb=1.1)) == "tiny"
    assert recommend(_host(cpus=10, memory_gib=16, disk_gb=0.5)) is None


def test_a_cgroup_quota_limits_the_cpus(monkeypatch):
    monkeypatch.setattr(host_mod, "_read", lambda path: {
        "/sys/fs/cgroup/cpu.max": "200000 100000",
    }.get(path))
    monkeypatch.setattr(host_mod.os, "sched_getaffinity", lambda _pid: set(range(10)), raising=False)
    assert host_mod._cpu_count() == 2


def test_a_cgroup_memory_limit_lowers_the_memory(monkeypatch):
    monkeypatch.setattr(host_mod, "_read", lambda path: {
        "/proc/meminfo": "MemTotal:       16000000 kB\nMemFree: 1 kB",
        "/sys/fs/cgroup/memory.max": str(4 * GIB),
    }.get(path))
    assert host_mod._memory_bytes() == 4 * GIB


def test_describe_names_the_resources():
    assert _host().describe() == "10 CPUs (x86_64), 7.8 GiB RAM, 345 GB free"


# --------------------------------------------------------------------------- #
#  Installer                                                                  #
# --------------------------------------------------------------------------- #

class _Recorder:
    """Stands in for subprocess.Popen; creates the venv python when asked."""

    def __init__(self, fail_on: str | None = None, pip_seconds: float = 0):
        self.calls: list[list[str]] = []
        self.envs: list[dict] = []
        self.fail_on = fail_on
        self.pip_seconds = pip_seconds

    def __call__(self, cmd, **kwargs):
        recorder = self
        cmd = [str(c) for c in cmd]
        self.calls.append(cmd)
        self.envs.append(kwargs.get("env") or {})
        joined = " ".join(cmd)
        if "venv" in cmd and ("-m" in cmd or cmd[1:2] == ["venv"]):
            python = installer._python_in(Path(cmd[-1]))
            python.parent.mkdir(parents=True, exist_ok=True)
            python.write_text("")
        if "pip" in cmd:
            # Which environment voice messages use while packages install.
            recorder.in_use_during_pip = installer.venv_python()
            if recorder.pip_seconds:
                import time

                time.sleep(recorder.pip_seconds)

        class _Proc:
            returncode = 0

            def communicate(self, timeout=None):
                if recorder.fail_on and recorder.fail_on in joined:
                    self.returncode = 1
                    return "", "no space left"
                if " download " in f" {joined} ":
                    return '{"path": "/models/x"}\n', ""
                return "", ""

            def kill(self):
                pass

        return _Proc()


def test_install_builds_the_environment_with_uv(monkeypatch):
    monkeypatch.setenv("UV_PROJECT_ENVIRONMENT", "/opt/live-venv")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-ant-test")
    monkeypatch.setenv("GH_TOKEN", "gh-test")
    monkeypatch.setattr(installer.shutil, "which", lambda name: "/usr/bin/uv" if name == "uv" else None)
    run = _Recorder()
    monkeypatch.setattr(installer.subprocess, "Popen", run)
    lines = []

    transcription.install("small", progress=lines.append, python="/usr/bin/python3")

    assert run.calls[0][:3] == ["/usr/bin/uv", "venv", "--python"]
    assert run.calls[1][:3] == ["/usr/bin/uv", "pip", "install"]
    # The locked tree only: hashes checked, wheels only.
    assert run.calls[1][-5:] == [
        "--require-hashes", "--only-binary", ":all:", "-r", str(installer.REQUIREMENTS),
    ]
    assert run.calls[2][1:4] == ["-I", str(installer.worker_path()), "download"]
    assert run.calls[3][1:4] == ["-I", str(installer.worker_path()), "check"]
    # Credentials in Nerve's environment do not reach third-party code.
    assert all("ANTHROPIC_API_KEY" not in env and "GH_TOKEN" not in env for env in run.envs)
    assert all(env.get("HF_HUB_DISABLE_TELEMETRY") == "1" for env in run.envs)
    # uv must not act on Nerve's own environment.
    assert all("UV_PROJECT_ENVIRONMENT" not in env for env in run.envs)
    assert transcription.is_installed("small")
    assert transcription.installed_models() == ["small"]
    assert lines[-1] == "The small model is ready"


def test_install_without_uv_uses_venv_and_pip(monkeypatch):
    monkeypatch.setattr(installer.shutil, "which", lambda name: None)
    run = _Recorder()
    monkeypatch.setattr(installer.subprocess, "Popen", run)

    transcription.install("base", python="/usr/bin/python3")

    assert run.calls[0] == ["/usr/bin/python3", "-m", "venv", str(installer.venv_dir())]
    assert run.calls[1][1:4] == ["-m", "pip", "install"]
    assert run.calls[1][-5:] == [
        "--require-hashes", "--only-binary", ":all:", "-r", str(installer.REQUIREMENTS),
    ]
    assert transcription.is_installed("base")


def test_a_failed_download_is_an_error_and_not_ready(monkeypatch):
    monkeypatch.setattr(installer.shutil, "which", lambda name: None)
    monkeypatch.setattr(installer.subprocess, "Popen", _Recorder(fail_on="download"))

    with pytest.raises(transcription.InstallError, match="no space left"):
        transcription.install("small", python="/usr/bin/python3")
    assert not transcription.is_installed("small")


def test_an_unknown_model_is_refused():
    with pytest.raises(transcription.InstallError, match="Unknown model"):
        transcription.install("huge-v9")


# --------------------------------------------------------------------------- #
#  Service                                                                    #
# --------------------------------------------------------------------------- #

def _fake_environment(script: str, model: str = "small") -> None:
    """A transcription "python" that runs *script* (bash) instead of Whisper."""
    python = installer.venv_python()
    python.parent.mkdir(parents=True, exist_ok=True)
    python.write_text(f"#!/bin/bash\n{script}\n")
    python.chmod(python.stat().st_mode | stat.S_IXUSR)
    installer.models_dir().mkdir(parents=True, exist_ok=True)
    (installer.models_dir() / f"{model}.ready").write_text("{}\n")


def _settings(**kw) -> TranscriptionConfig:
    return TranscriptionConfig(**{"enabled": True, "model": "small", **kw})


@pytest.mark.asyncio
async def test_transcribe_runs_the_worker_and_keeps_the_transcript(tmp_path):
    _fake_environment(
        'echo "$@" > "$(dirname "$0")/args"; '
        'echo \'{"text": " café au lait ", "language": "fr", "duration": 2.5}\''
    )
    audio = tmp_path / "voice.ogg"
    audio.write_bytes(b"OggS")
    cache = transcription.transcript_cache_path(audio)

    result = await transcription.transcribe(_settings(language="fr"), audio, cache=cache)

    assert result == transcription.Transcript("café au lait", "fr", 2.5)
    args = (installer.venv_python().parent / "args").read_text().split()
    assert args[:3] == ["-I", str(installer.worker_path()), "transcribe"]
    assert args[args.index("--audio") + 1] == str(audio)
    assert args[args.index("--language") + 1] == "fr"
    assert json.loads(cache.read_text())["text"] == "café au lait"

    # Read back from the cache: the worker is not run again.
    _fake_environment("exit 1")
    assert (await transcription.transcribe(
        _settings(language="fr"), audio, cache=cache,
    )).text == "café au lait"
    # Another model or language does not take the cached transcript.
    assert await transcription.transcribe(_settings(), audio, cache=cache) is None


@pytest.mark.asyncio
async def test_a_failing_or_slow_worker_gives_no_transcript(tmp_path):
    audio = tmp_path / "voice.ogg"
    audio.write_bytes(b"OggS")
    _fake_environment('echo "RuntimeError: bad audio" >&2; exit 1')
    assert await transcription.transcribe(_settings(), audio) is None

    _fake_environment("sleep 5")
    assert await transcription.transcribe(_settings(timeout_seconds=1), audio) is None

    _fake_environment("echo not-json")
    assert await transcription.transcribe(_settings(), audio) is None


@pytest.mark.asyncio
async def test_off_or_not_installed_gives_no_transcript(tmp_path):
    audio = tmp_path / "voice.ogg"
    audio.write_bytes(b"OggS")
    assert await transcription.transcribe(_settings(enabled=False), audio) is None
    assert await transcription.transcribe(_settings(model="large-v3"), audio) is None


# --------------------------------------------------------------------------- #
#  Worker                                                                     #
# --------------------------------------------------------------------------- #

def test_worker_transcribes_with_faster_whisper(monkeypatch, capsys):
    seen = {}

    class FakeModel:
        def __init__(self, name, **kwargs):
            seen["init"] = (name, kwargs)

        def transcribe(self, audio, **kwargs):
            seen["transcribe"] = (audio, kwargs)
            segments = [SimpleNamespace(text=" Hello, "), SimpleNamespace(text="world. ")]
            return iter(segments), SimpleNamespace(language="en", duration=3.0)

    fake = types.ModuleType("faster_whisper")
    fake.WhisperModel = FakeModel
    fake.download_model = lambda name, cache_dir: f"{cache_dir}/{name}"
    monkeypatch.setitem(sys.modules, "faster_whisper", fake)

    assert worker.main([
        "transcribe", "--model", "small", "--models-dir", "/m", "--audio", "/a.ogg",
        "--language", "en", "--threads", "4",
    ]) == 0
    assert json.loads(capsys.readouterr().out) == {
        "text": "Hello, world.", "language": "en", "duration": 3.0,
    }
    assert seen["init"] == ("small", {
        "device": "cpu", "compute_type": "auto", "cpu_threads": 4,
        "download_root": "/m", "local_files_only": True,
    })
    assert seen["transcribe"][1]["language"] == "en"

    assert worker.main(["download", "--model", "small", "--models-dir", "/m"]) == 0
    assert json.loads(capsys.readouterr().out) == {"path": "/m/small"}


def test_worker_reports_an_error_on_stderr(monkeypatch, capsys):
    fake = types.ModuleType("faster_whisper")

    def broken(*_a, **_k):
        raise RuntimeError("model not found")

    fake.WhisperModel = broken
    monkeypatch.setitem(sys.modules, "faster_whisper", fake)
    assert worker.main(["transcribe", "--model", "x", "--models-dir", "/m", "--audio", "/a"]) == 1
    assert "RuntimeError: model not found" in capsys.readouterr().err


def test_the_worker_imports_nothing_from_nerve():
    # It runs with the transcription environment's python, where Nerve is
    # not installed.
    source = Path(worker.__file__).read_text()
    assert "import nerve" not in source and "from nerve" not in source


# --------------------------------------------------------------------------- #
#  Automatic install                                                          #
# --------------------------------------------------------------------------- #

@pytest.fixture
def fake_install(monkeypatch):
    """An installer that marks the model ready instead of downloading it."""
    installed: list[str] = []

    def install(model, progress=lambda _l: None, python=None, stop=None):
        installed.append(model)
        progress(f"Downloading the {model} model")
        installer.venv_python().parent.mkdir(parents=True, exist_ok=True)
        installer.venv_python().write_text("")
        installer._environment_stamp().write_text(installer._lock_digest())
        installer.models_dir().mkdir(parents=True, exist_ok=True)
        (installer.models_dir() / f"{model}.ready").write_text("{}")

    monkeypatch.setattr(installer, "install", install)
    monkeypatch.setattr(installer, "detect_host", lambda _target: _host(arch="aarch64"))
    return installed


def test_the_recommended_model_is_installed_and_remembered(fake_install):
    settings = TranscriptionConfig()  # on, no model named
    assert transcription.ensure_installed(settings) == "small"
    assert fake_install == ["small"]
    assert transcription.chosen_model(settings) == "small"
    # The next start finds it ready, even if the recommendation changed.
    assert transcription.ensure_installed(settings) == "small"
    assert fake_install == ["small"]


def test_a_named_model_is_installed_instead(fake_install):
    settings = TranscriptionConfig(model="large-v3-turbo")
    assert transcription.ensure_installed(settings) == "large-v3-turbo"
    assert transcription.chosen_model(settings) == "large-v3-turbo"


def test_switching_to_auto_remembers_an_already_installed_recommendation(fake_install):
    assert transcription.ensure_installed(TranscriptionConfig(model="small")) == "small"
    automatic = TranscriptionConfig()
    assert transcription.ensure_installed(automatic) == "small"
    assert transcription.chosen_model(automatic) == "small"
    assert fake_install == ["small"]


def test_off_installs_nothing(fake_install):
    assert transcription.ensure_installed(TranscriptionConfig(enabled=False)) is None
    assert fake_install == []


def test_a_host_where_nothing_fits_is_skipped(fake_install, monkeypatch):
    monkeypatch.setattr(installer, "detect_host", lambda _t: _host(disk_gb=0.5))
    assert transcription.ensure_installed(TranscriptionConfig()) is None
    assert fake_install == []


def test_a_failure_waits_a_day_unless_forced(monkeypatch):
    monkeypatch.setattr(installer, "detect_host", lambda _t: _host(arch="aarch64"))
    calls = []

    def broken(model, progress=None, python=None, stop=None):
        calls.append(model)
        raise transcription.InstallError("no network")

    monkeypatch.setattr(installer, "install", broken)
    with pytest.raises(transcription.InstallError):
        transcription.ensure_installed(TranscriptionConfig())
    failure = transcription.last_failure()
    assert failure["model"] == "small" and failure["error"] == "no network"

    assert transcription.ensure_installed(TranscriptionConfig()) is None  # backed off
    assert calls == ["small"]
    with pytest.raises(transcription.InstallError):
        transcription.ensure_installed(TranscriptionConfig(), force=True)
    assert calls == ["small", "small"]

    # A day later it is tried again on its own.
    now = installer.time.time()
    monkeypatch.setattr(installer.time, "time", lambda: now + installer.RETRY_AFTER_SECONDS + 1)
    with pytest.raises(transcription.InstallError):
        transcription.ensure_installed(TranscriptionConfig())
    assert len(calls) == 3


def test_success_clears_the_failure(fake_install):
    installer.transcription_home().mkdir(parents=True, exist_ok=True)
    (installer.transcription_home() / "install-failed.json").write_text(
        '{"model": "base", "error": "x", "at": 0}',
    )
    assert transcription.ensure_installed(TranscriptionConfig()) == "small"
    assert transcription.last_failure() is None


# --------------------------------------------------------------------------- #
#  CLI and doctor                                                             #
# --------------------------------------------------------------------------- #

@pytest.fixture
def cli_env(tmp_path, monkeypatch, fake_install):
    (tmp_path / "config.yaml").write_text("workspace: ~/nerve-workspace\n")
    monkeypatch.setattr(transcription, "detect_host", lambda _target: _host(arch="aarch64"))
    monkeypatch.setattr("nerve.cli.reload.callback", lambda *a, **k: None)
    return tmp_path, fake_install


def _config_yaml(config_dir: Path) -> dict:
    return yaml.safe_load((config_dir / "config.yaml").read_text())


def test_setup_transcription_installs_the_recommended_model_without_asking(cli_env):
    config_dir, installed = cli_env
    result = CliRunner().invoke(main, ["-c", str(config_dir), "setup-transcription"])

    assert result.exit_code == 0, result.output
    assert installed == ["small"]
    assert "Recommended model: small" in result.output
    assert _config_yaml(config_dir)["transcription"] == {"enabled": True}
    assert _config_yaml(config_dir)["workspace"] == "~/nerve-workspace"


def test_setup_transcription_with_a_model_pins_it(cli_env):
    config_dir, installed = cli_env
    result = CliRunner().invoke(
        main, ["-c", str(config_dir), "setup-transcription", "--model", "large-v3-turbo"],
    )
    assert result.exit_code == 0, result.output
    assert installed == ["large-v3-turbo"]
    assert _config_yaml(config_dir)["transcription"] == {
        "enabled": True, "model": "large-v3-turbo",
    }


def test_disable_turns_it_off(cli_env):
    config_dir, installed = cli_env
    result = CliRunner().invoke(main, ["-c", str(config_dir), "setup-transcription", "--disable"])
    assert result.exit_code == 0, result.output
    assert installed == []
    assert _config_yaml(config_dir)["transcription"] == {"enabled": False}


def test_an_unknown_model_is_a_usage_error(cli_env):
    config_dir, installed = cli_env
    result = CliRunner().invoke(
        main, ["-c", str(config_dir), "setup-transcription", "--model", "huge"],
    )
    assert result.exit_code == 2
    assert installed == []


def test_doctor_lines(fake_install):
    cfg = NerveConfig()
    cfg.transcription = TranscriptionConfig(enabled=False)
    assert "transcription.enabled: false" in _transcription_lines(cfg, [])[0]

    cfg.transcription = TranscriptionConfig()
    assert "installed when the Telegram bot starts" in _transcription_lines(cfg, [])[0]

    installer.transcription_home().mkdir(parents=True, exist_ok=True)
    (installer.transcription_home() / "install-failed.json").write_text(
        json.dumps({"model": "small", "error": "no network", "at": __import__("time").time()}),
    )
    warnings: list[str] = []
    assert _transcription_lines(cfg, warnings) == []
    assert "installing small failed (no network)" in warnings[0]

    transcription.ensure_installed(TranscriptionConfig(), force=True)
    assert _transcription_lines(cfg, []) == ["[OK] Voice transcription: local Whisper, small"]


# --------------------------------------------------------------------------- #
#  The Telegram bot's start                                                   #
# --------------------------------------------------------------------------- #

def _bot_channel(settings: TranscriptionConfig):
    from nerve.channels.telegram import TelegramChannel

    cfg = NerveConfig()
    cfg.transcription = settings
    return TelegramChannel(lambda: cfg, router=None)


@pytest.mark.asyncio
async def test_the_bot_start_installs_the_model(fake_install):
    await _bot_channel(TranscriptionConfig())._prepare_transcription()
    assert fake_install == ["small"]


@pytest.mark.asyncio
async def test_the_bot_start_installs_nothing_when_off(fake_install):
    await _bot_channel(TranscriptionConfig(enabled=False))._prepare_transcription()
    assert fake_install == []


@pytest.mark.asyncio
async def test_a_failed_install_does_not_reach_the_bot(monkeypatch, caplog):
    monkeypatch.setattr(installer, "detect_host", lambda _t: _host(arch="aarch64"))

    def broken(model, progress=None, python=None, stop=None):
        raise transcription.InstallError("no network")

    monkeypatch.setattr(installer, "install", broken)
    await _bot_channel(TranscriptionConfig())._prepare_transcription()
    assert "next attempt in a day" in caplog.text


# --------------------------------------------------------------------------- #
#  Session cleanup                                                            #
# --------------------------------------------------------------------------- #

@pytest.mark.asyncio
async def test_deleting_a_session_deletes_the_transcript_too(db, tmp_path):
    from nerve.gateway.routes.sessions import _cleanup_uploaded_files

    audio = tmp_path / "abc_voice.ogg"
    audio.write_bytes(b"OggS")
    cache = transcription.transcript_cache_path(audio)
    cache.write_text('{"text": "hi"}')
    await db.save_uploaded_file(
        file_id="abc", session_id="s1", filename="voice.ogg", media_type="audio/ogg",
        file_type="file", file_size=4, disk_path=str(audio),
    )

    await _cleanup_uploaded_files(db, "s1")

    assert not audio.exists() and not cache.exists()


def test_worker_check_transcribes_a_second_of_silence(monkeypatch, capsys):
    import wave

    seen = {}

    class FakeModel:
        def __init__(self, name, **kwargs):
            pass

        def transcribe(self, audio, **kwargs):
            with wave.open(audio) as w:
                seen["frames"] = w.getnframes()
            return iter([]), SimpleNamespace(language="en", duration=1.0)

    fake = types.ModuleType("faster_whisper")
    fake.WhisperModel = FakeModel
    monkeypatch.setitem(sys.modules, "faster_whisper", fake)

    assert worker.main(["check", "--model", "small", "--models-dir", "/m"]) == 0
    assert json.loads(capsys.readouterr().out) == {"ok": True}
    assert seen["frames"] == 16000


def test_a_venv_without_its_python_is_built_again(monkeypatch):
    monkeypatch.setattr(installer.shutil, "which", lambda name: "/usr/bin/uv" if name == "uv" else None)
    run = _Recorder()
    monkeypatch.setattr(installer.subprocess, "Popen", run)
    # Left behind by a host-built environment or an earlier broken attempt.
    stale = installer.venv_dir() / "lib" / "leftover"
    stale.parent.mkdir(parents=True)
    stale.write_text("x")

    transcription.install("tiny", python="/usr/bin/python3")

    assert not stale.exists()
    assert run.calls[0][:2] == ["/usr/bin/uv", "venv"]
    assert installer.venv_python().is_file() and installer.environment_current()


def test_a_new_lock_is_built_beside_the_environment_in_use(monkeypatch):
    monkeypatch.setattr(installer.shutil, "which", lambda name: "/usr/bin/uv" if name == "uv" else None)
    run = _Recorder()
    monkeypatch.setattr(installer.subprocess, "Popen", run)
    # An environment from before this lock, in use (the older layout).
    old_python = installer.venv_python()
    old_python.parent.mkdir(parents=True)
    old_python.write_text("")
    installer._environment_stamp().write_text("an older lock")

    installer._install_environment(python="/usr/bin/python3")

    # While packages installed, voice messages kept the old, whole environment.
    assert run.in_use_during_pip == old_python
    new_python = installer.venv_python()
    assert new_python != old_python and new_python.is_file()
    assert installer.environment_current()
    assert old_python.is_file()  # a worker may still run from it

    # The next switch removes it.
    installer._environment_stamp().write_text("yet another lock")
    (installer._envs_dir() / "0123456789abcdef").mkdir()
    monkeypatch.setattr(installer, "_lock_digest", lambda: "f" * 64)
    installer._install_environment(python="/usr/bin/python3")
    assert not old_python.exists()
    assert not (installer._envs_dir() / "0123456789abcdef").exists()
    assert new_python.is_file() and installer.venv_dir().name.startswith("f" * 16)


def test_an_environment_built_from_this_lock_is_not_built_again(monkeypatch):
    monkeypatch.setattr(installer.shutil, "which", lambda name: "/usr/bin/uv" if name == "uv" else None)
    run = _Recorder()
    monkeypatch.setattr(installer.subprocess, "Popen", run)
    transcription.install("tiny", python="/usr/bin/python3")
    calls = len(run.calls)

    transcription.install("base", python="/usr/bin/python3")

    second = run.calls[calls:]
    assert not any("venv" in c or "pip" in c for c in second)  # only the model
    assert [c[3] for c in second] == ["download", "check"]

def test_cancel_stops_the_install_and_is_not_a_failure(monkeypatch):
    import threading

    monkeypatch.setattr(installer, "detect_host", lambda _t: _host(arch="aarch64"))
    stop = threading.Event()
    transcription.cancel(stop)
    with pytest.raises(transcription.InstallError) as raised:
        transcription.ensure_installed(TranscriptionConfig(), stop=stop)
    assert raised.value.cancelled
    assert transcription.last_failure() is None


@pytest.mark.asyncio
async def test_long_audio_is_not_transcribed(tmp_path):
    _fake_environment('echo \'{"text": "x"}\'')
    audio = tmp_path / "voice.ogg"
    audio.write_bytes(b"OggS")
    assert await transcription.transcribe(_settings(), audio, duration=21 * 60) is None
    assert (await transcription.transcribe(_settings(), audio, duration=60)).text == "x"


def test_under_docker_the_cli_runs_in_the_container(tmp_path, monkeypatch):
    (tmp_path / "config.yaml").write_text("deployment: docker\n")
    monkeypatch.delenv("NERVE_DOCKER", raising=False)
    calls = []
    monkeypatch.setattr("nerve.cli._docker_compose", lambda config_dir, args, **kw: calls.append(args) or 0)
    monkeypatch.setattr(installer, "install", lambda *a, **k: pytest.fail("built on the host"))

    result = CliRunner().invoke(
        main, ["-c", str(tmp_path), "setup-transcription", "--model", "small"],
    )
    assert result.exit_code == 0, result.output
    assert calls == [["exec", "nerve", "nerve", "setup-transcription", "--model", "small"]]


# --------------------------------------------------------------------------- #
#  Turning it on again                                                        #
# --------------------------------------------------------------------------- #

def _configs(old_enabled, new_enabled, old_model="", new_model=""):
    old, new = NerveConfig(), NerveConfig()
    old.transcription = TranscriptionConfig(enabled=old_enabled, model=old_model)
    new.transcription = TranscriptionConfig(enabled=new_enabled, model=new_model)
    return old, new


def _engine_with(channel):
    return SimpleNamespace(channel=lambda name: channel if name == "telegram" else None)


@pytest.mark.parametrize(("old_on", "new_on", "old_model", "new_model", "asked"), [
    (False, True, "", "", True),        # switched on: try again now
    (True, True, "", "", False),        # nothing changed
    (True, True, "", "small", True),    # another model named
    (True, False, "", "", False),       # switched off
])
def test_reload_asks_the_bot_to_try_again(old_on, new_on, old_model, new_model, asked):
    from nerve.config_reload import _reconcile_transcription

    channel = SimpleNamespace(calls=0)

    def reconsider():
        channel.calls += 1
        return "checking the voice model in the background"

    channel.reconsider_transcription = reconsider
    old, new = _configs(old_on, new_on, old_model, new_model)
    result = _reconcile_transcription(old, new, _engine_with(channel))
    assert (channel.calls == 1) is asked
    assert (result is not None) is asked


def test_reload_without_a_telegram_bot_does_nothing():
    from nerve.config_reload import _reconcile_transcription

    old, new = _configs(False, True)
    assert _reconcile_transcription(old, new, _engine_with(None)) is None
    assert _reconcile_transcription(old, new, None) is None


@pytest.mark.asyncio
async def test_turning_it_on_retries_past_the_day_wait(monkeypatch, fake_install):
    import asyncio
    import time

    installer.transcription_home().mkdir(parents=True, exist_ok=True)
    (installer.transcription_home() / "install-failed.json").write_text(
        json.dumps({"model": "small", "error": "no network", "at": time.time()}),
    )
    channel = _bot_channel(TranscriptionConfig())
    await channel._prepare_transcription()   # the bot's start: still waiting out the day
    assert fake_install == []

    channel._app = SimpleNamespace()          # the bot is running
    assert channel.reconsider_transcription() == "checking the voice model in the background"
    await asyncio.wait_for(channel._transcription_task, 5)
    assert fake_install == ["small"]
    assert transcription.last_failure() is None


@pytest.mark.asyncio
async def test_reload_checks_the_new_model_after_an_install_is_cancelled(monkeypatch):
    import asyncio

    loop = asyncio.get_running_loop()
    started = asyncio.Event()
    seen = []

    def ensure(settings, *, stop, **kwargs):
        seen.append(settings.model)
        if settings.model == "small":
            loop.call_soon_threadsafe(started.set)
            assert stop.wait(5)
            raise transcription.InstallError("stopped", cancelled=True)
        return settings.model

    monkeypatch.setattr(transcription, "ensure_installed", ensure)
    channel = _bot_channel(TranscriptionConfig(model="small"))
    channel._app = SimpleNamespace()
    channel._start_transcription()

    await asyncio.wait_for(started.wait(), 5)
    channel.config.transcription = TranscriptionConfig(model="base")
    channel.reconsider_transcription()
    await asyncio.wait_for(channel._transcription_task, 5)
    assert seen == ["small", "base"]


@pytest.mark.asyncio
async def test_running_bot_retries_a_failed_install_after_backoff(monkeypatch):
    import asyncio
    import time

    loop = asyncio.get_running_loop()
    retry = asyncio.Event()
    calls = []
    failure = {}

    def ensure(settings, **kwargs):
        calls.append(settings.model)
        if len(calls) == 1:
            failure.update(model=settings.model, at=time.time())
            raise transcription.InstallError("temporarily unavailable")
        loop.call_soon_threadsafe(retry.set)
        return settings.model

    monkeypatch.setattr(transcription, "ensure_installed", ensure)
    monkeypatch.setattr(transcription, "last_failure", lambda: failure)
    monkeypatch.setattr(transcription, "RETRY_AFTER_SECONDS", 0.05)
    channel = _bot_channel(TranscriptionConfig(model="small"))
    channel._app = SimpleNamespace()

    channel._start_transcription()
    await asyncio.wait_for(retry.wait(), 5)
    await asyncio.wait_for(channel._transcription_task, 5)
    assert calls == ["small", "small"]


@pytest.mark.asyncio
async def test_running_bot_retries_an_environment_update_while_the_model_still_works(
    fake_install, monkeypatch,
):
    import asyncio

    settings = TranscriptionConfig(model="small")
    assert transcription.ensure_installed(settings) == "small"
    installer._environment_stamp().write_text("older lock")
    loop = asyncio.get_running_loop()
    updated = asyncio.Event()
    attempts = []

    def update_environment(**kwargs):
        attempts.append(True)
        if len(attempts) == 1:
            raise transcription.InstallError("temporary download failure")
        installer._environment_stamp().write_text(installer._lock_digest())
        loop.call_soon_threadsafe(updated.set)

    monkeypatch.setattr(installer, "_install_environment", update_environment)
    monkeypatch.setattr(installer, "RETRY_AFTER_SECONDS", 0.05)
    channel = _bot_channel(settings)
    channel._app = SimpleNamespace()
    channel._start_transcription()
    await asyncio.wait_for(updated.wait(), 5)
    await asyncio.wait_for(channel._transcription_task, 5)

    assert installer.environment_current()
    assert len(attempts) == 2
    assert fake_install == ["small"]


@pytest.mark.asyncio
async def test_disk_write_failure_schedules_retry_without_a_failure_marker(fake_install, monkeypatch):
    import asyncio
    import errno

    settings = TranscriptionConfig(model="small")
    assert transcription.ensure_installed(settings) == "small"
    installer._environment_stamp().write_text("older lock")
    loop = asyncio.get_running_loop()
    updated = asyncio.Event()
    attempts = []

    def update_environment(**kwargs):
        attempts.append(True)
        if len(attempts) == 1:
            raise OSError(errno.ENOSPC, "environment stamp could not be written")
        installer._environment_stamp().write_text(installer._lock_digest())
        loop.call_soon_threadsafe(updated.set)

    monkeypatch.setattr(installer, "_install_environment", update_environment)
    monkeypatch.setattr(transcription, "RETRY_AFTER_SECONDS", 0.05)
    channel = _bot_channel(settings)
    channel._app = SimpleNamespace()
    channel._start_transcription()
    await asyncio.wait_for(updated.wait(), 5)
    await asyncio.wait_for(channel._transcription_task, 5)

    assert installer.environment_current()
    assert not installer._update_failure_file().exists()
    assert len(attempts) == 2
    assert fake_install == ["small"]


def test_reconsider_does_nothing_without_a_running_bot_or_when_off():
    assert _bot_channel(TranscriptionConfig()).reconsider_transcription() is None
    channel = _bot_channel(TranscriptionConfig(enabled=False))
    channel._app = SimpleNamespace()
    assert channel.reconsider_transcription() is None


def test_the_lock_pins_every_package_with_hashes():
    """requirements.txt is what hosts install: exact, hashed, from requirements.in."""
    import re

    text = installer.REQUIREMENTS.read_text()
    assert "uv pip compile requirements.in" in text.splitlines()[1]
    pins: dict[str, str] = {}
    hashed: set[str] = set()
    roots: set[str] = set()
    current = None
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        if not line.startswith(" "):
            # A requirement, nothing else: no options, no editable or URL lines.
            match = re.fullmatch(r"([a-z0-9][a-z0-9._-]*)==([^=\s;]+)( ; .+)? \\", line)
            assert match, f"not an exact, hashed requirement: {line}"
            current = match.group(1)
            pins[current] = match.group(2)
            continue
        assert current is not None
        stripped = line.strip()
        if stripped.startswith("--hash=sha256:"):
            hashed.add(current)
        elif stripped in ("# via -r requirements.in", "#   -r requirements.in"):
            roots.add(current)
    assert hashed == set(pins), f"no hash: {set(pins) - hashed}"
    assert pins["faster-whisper"] == transcription.FASTER_WHISPER_VERSION
    assert int(pins["av"].split(".")[0]) < 19
    # The roots of the lock are exactly the direct pins of requirements.in.
    direct = {
        re.split(r"[=<>!~ ]", line, maxsplit=1)[0]
        for line in installer.REQUIREMENTS.with_name("requirements.in").read_text().splitlines()
        if line and not line.startswith("#")
    }
    assert roots == direct == {"faster-whisper", "av"}


def test_install_stamps_the_environment_with_the_lock(monkeypatch):
    monkeypatch.setattr(installer.shutil, "which", lambda name: "/usr/bin/uv" if name == "uv" else None)
    monkeypatch.setattr(installer.subprocess, "Popen", _Recorder())
    transcription.install("tiny", python="/usr/bin/python3")
    assert installer.environment_current()


def test_a_changed_lock_reinstalls_the_packages_but_not_the_model(fake_install, monkeypatch):
    settings = TranscriptionConfig()
    assert transcription.ensure_installed(settings) == "small"
    refreshed = []
    monkeypatch.setattr(
        installer, "_install_environment",
        lambda progress=None, python=None, stop=None: refreshed.append(True),
    )
    # A Nerve update shipped another requirements.txt.
    installer._environment_stamp().write_text("an older lock")
    assert transcription.ensure_installed(settings) == "small"
    assert refreshed == [True] and fake_install == ["small"]


def test_a_failed_update_keeps_the_installed_environment(fake_install, monkeypatch, caplog):
    settings = TranscriptionConfig()
    transcription.ensure_installed(settings)

    def broken(progress=None, python=None, stop=None):
        raise transcription.InstallError("no network")

    monkeypatch.setattr(installer, "_install_environment", broken)
    installer._environment_stamp().write_text("an older lock")
    assert transcription.ensure_installed(settings) == "small"
    assert "stays in use" in caplog.text



def test_a_broken_environment_in_use_is_replaced_not_rebuilt_in_place(monkeypatch):
    monkeypatch.setattr(installer.shutil, "which", lambda name: "/usr/bin/uv" if name == "uv" else None)
    run = _Recorder()
    monkeypatch.setattr(installer.subprocess, "Popen", run)
    transcription.install("tiny", python="/usr/bin/python3")
    broken = installer.venv_dir()
    installer.venv_python().unlink()  # say, a new base image without that Python
    calls = len(run.calls)

    installer._install_environment(python="/usr/bin/python3")

    built_in = Path(run.calls[calls][-1])
    assert built_in != broken  # never rebuilt where env points
    assert installer.venv_dir() == built_in and installer.environment_current()
    assert not broken.exists()


def test_two_installs_at_once_build_and_download_once(monkeypatch):
    import threading

    monkeypatch.setattr(installer.shutil, "which", lambda name: "/usr/bin/uv" if name == "uv" else None)
    run = _Recorder(pip_seconds=0.5)
    monkeypatch.setattr(installer.subprocess, "Popen", run)
    errors = []

    def install():
        try:
            transcription.install("tiny", python="/usr/bin/python3")
        except Exception as e:  # noqa: BLE001
            errors.append(e)

    first, second = threading.Thread(target=install), threading.Thread(target=install)
    first.start()
    second.start()
    first.join(10)
    second.join(10)

    assert errors == []
    assert sum(1 for c in run.calls if c[1:2] == ["venv"]) == 1
    assert sum(1 for c in run.calls if "download" in c) == 1
    assert transcription.is_installed("tiny")


def test_waiting_for_another_install_stops_with_the_bot(monkeypatch):
    import fcntl
    import threading

    installer.transcription_home().mkdir(parents=True, exist_ok=True)
    with open(installer.transcription_home() / "install.lock", "a+") as held:
        fcntl.flock(held, fcntl.LOCK_EX)  # another installation runs
        stop = threading.Event()
        stop.set()
        with pytest.raises(transcription.InstallError) as raised:
            transcription.install("tiny", python="/usr/bin/python3", stop=stop)
    # Stopped while waiting for the lock, before running anything.
    assert raised.value.cancelled and str(raised.value) == "Installing was stopped"


def _built_environments():
    envs = installer._envs_dir()
    return sorted(d.name for d in envs.iterdir()) if envs.is_dir() else []


def test_a_failed_build_leaves_no_directory(monkeypatch):
    monkeypatch.setattr(installer.shutil, "which", lambda name: "/usr/bin/uv" if name == "uv" else None)
    monkeypatch.setattr(installer.subprocess, "Popen", _Recorder(fail_on=" pip "))
    with pytest.raises(transcription.InstallError):
        installer._install_environment(python="/usr/bin/python3")
    assert _built_environments() == []


@pytest.mark.parametrize("operation", ["write", "replace"])
def test_a_failed_environment_publication_discards_the_new_build(monkeypatch, operation):
    monkeypatch.setattr(installer.shutil, "which", lambda name: "/usr/bin/uv" if name == "uv" else None)
    monkeypatch.setattr(installer.subprocess, "Popen", _Recorder())
    transcription.install("tiny", python="/usr/bin/python3")
    in_use = installer.venv_dir()
    installer._environment_stamp().write_text("an older lock")
    pointer = installer._pointer()
    write_text = Path.write_text
    replace = installer.os.replace

    def fail_partial_write(path, data, **kwargs):
        if path.parent == pointer.parent and path.suffix == ".part":
            write_text(path, data[:2], **kwargs)
            raise OSError(errno.ENOSPC, "temporary disk shortage")
        return write_text(path, data, **kwargs)

    def fail_pointer_replace(src, dst):
        if dst == pointer:
            raise OSError(errno.ENOSPC, "temporary disk shortage")
        return replace(src, dst)

    if operation == "write":
        monkeypatch.setattr(Path, "write_text", fail_partial_write)
    else:
        monkeypatch.setattr(installer.os, "replace", fail_pointer_replace)

    for _ in range(2):
        with pytest.raises(OSError, match="temporary disk shortage"):
            installer._install_environment(python="/usr/bin/python3")
        assert installer.venv_dir() == in_use and transcription.is_installed("tiny")
        assert _built_environments() == [in_use.name]
        assert not list(pointer.parent.glob("*.part"))


def test_cancel_after_launch_kills_the_downloader_before_waiting(monkeypatch):
    import threading

    stop = threading.Event()
    calls = []

    def launch(*args, **kwargs):
        installer.cancel(stop)
        return proc

    class Process:
        def kill(self):
            calls.append("kill")

        def communicate(self, timeout=None):
            calls.append("communicate")
            return "", ""

    proc = Process()
    monkeypatch.setattr(installer.subprocess, "Popen", launch)
    with pytest.raises(transcription.InstallError) as raised:
        installer._run(["download"], timeout=5, what="Downloading", stop=stop)

    assert raised.value.cancelled
    assert calls == ["kill", "communicate"]
    assert proc not in installer._running


def test_a_stopped_build_leaves_no_directory(monkeypatch):
    import threading

    monkeypatch.setattr(installer.shutil, "which", lambda name: "/usr/bin/uv" if name == "uv" else None)
    stop = threading.Event()
    run = _Recorder()
    real_call = run.__call__

    def stop_during_pip(cmd, **kwargs):
        if "pip" in cmd:
            stop.set()  # the bot stops while packages install
        return real_call(cmd, **kwargs)

    monkeypatch.setattr(installer.subprocess, "Popen", stop_during_pip)
    with pytest.raises(transcription.InstallError) as raised:
        installer._install_environment(python="/usr/bin/python3", stop=stop)
    assert raised.value.cancelled
    assert _built_environments() == []


def test_an_unfinished_build_from_a_crash_is_removed_and_the_old_one_kept(monkeypatch):
    monkeypatch.setattr(installer.shutil, "which", lambda name: "/usr/bin/uv" if name == "uv" else None)
    monkeypatch.setattr(installer.subprocess, "Popen", _Recorder())
    transcription.install("tiny", python="/usr/bin/python3")
    in_use = installer.venv_dir()
    installer._environment_stamp().write_text("an older lock")  # an update shipped another
    crashed = installer._envs_dir() / "0123456789abcdef-deadbeef"
    installer._python_in(crashed).parent.mkdir(parents=True)
    installer._python_in(crashed).write_text("")  # no stamp: never finished
    # This attempt fails too (a full disk, say), so nothing is switched.
    monkeypatch.setattr(installer.subprocess, "Popen", _Recorder(fail_on=" pip "))

    with pytest.raises(transcription.InstallError):
        installer._install_environment(python="/usr/bin/python3")

    assert not crashed.exists()
    assert in_use.exists() and installer.venv_dir() == in_use  # still in use
    assert _built_environments() == [in_use.name]


def test_a_failed_update_waits_a_day_unless_forced(fake_install, monkeypatch):
    settings = TranscriptionConfig()
    transcription.ensure_installed(settings)
    tries = []

    def broken(progress=None, python=None, stop=None):
        tries.append(True)
        raise transcription.InstallError("no network")

    monkeypatch.setattr(installer, "_install_environment", broken)
    installer._environment_stamp().write_text("an older lock")

    assert transcription.ensure_installed(settings) == "small"
    assert transcription.ensure_installed(settings) == "small"  # within the day: no try
    assert len(tries) == 1
    assert transcription.ensure_installed(settings, force=True) == "small"
    assert len(tries) == 2

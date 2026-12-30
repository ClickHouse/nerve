"""Transcribe an audio file with the installed model, from async code.

Each call runs :mod:`nerve.transcription.worker` in a child process of the
transcription environment, one at a time: two large models loaded at once
could exhaust the memory of a small server. The worker loads the model, so
the memory goes back when it exits.

Failures return None and are logged: a voice message that cannot be
transcribed still reaches the agent as a file.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import weakref
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

from nerve.transcription.installer import (
    chosen_model,
    is_installed,
    models_dir,
    subprocess_env,
    venv_python,
    worker_path,
)

if TYPE_CHECKING:
    from nerve.config import TranscriptionConfig

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Transcript:
    text: str
    language: str = ""
    duration: float = 0.0


# One lock per event loop: an asyncio.Lock belongs to the loop that first
# waits on it.
_locks: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock] = (
    weakref.WeakKeyDictionary()
)


def _lock() -> asyncio.Lock:
    loop = asyncio.get_running_loop()
    lock = _locks.get(loop)
    if lock is None:
        lock = _locks[loop] = asyncio.Lock()
    return lock


# Audio longer than this is not transcribed: on a CPU it would hold the one
# transcription slot for many minutes while other voice messages wait.
MAX_AUDIO_SECONDS = 20 * 60


def transcript_cache_path(audio: Path) -> Path:
    """Where the transcript of a saved file is kept, beside it."""
    return audio.with_name(audio.name + ".transcript.json")


def _read_cache(path: Path, model: str, language: str) -> Transcript | None:
    """A cached transcript made by *model* with *language*, else None."""
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        if data.get("model") != model or (data.get("requested_language") or "") != language:
            return None
        return Transcript(
            text=str(data["text"]),
            language=str(data.get("language") or ""),
            duration=float(data.get("duration") or 0.0),
        )
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return None


def _write_cache(path: Path, transcript: Transcript, model: str, language: str) -> None:
    data = {
        "text": transcript.text, "language": transcript.language,
        "duration": transcript.duration, "model": model, "requested_language": language,
    }
    partial = path.with_name(path.name + ".part")
    try:
        partial.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
        os.replace(partial, path)
    except OSError as e:
        partial.unlink(missing_ok=True)
        logger.warning("Could not keep the transcript of %s: %s", path.name, e)


async def transcribe(
    config: TranscriptionConfig,
    audio: Path,
    *,
    cache: Path | None = None,
    duration: float | None = None,
) -> Transcript | None:
    """The transcript of *audio*, or None when off, not installed (yet) or failed.

    With *cache*, a transcript the same model made before is read from
    there, and a new one is written there. *duration* (seconds, from the
    message) skips audio over :data:`MAX_AUDIO_SECONDS` and lengthens the
    timeout for long audio.
    """
    if not config.enabled:
        return None
    model = chosen_model(config)
    if not model or not is_installed(model):
        return None
    if duration and duration > MAX_AUDIO_SECONDS:
        logger.info(
            "Voice transcription: %s is %.0f min long, over the %d min limit; not transcribed",
            audio.name, duration / 60, MAX_AUDIO_SECONDS // 60,
        )
        return None
    if cache is not None:
        cached = _read_cache(cache, model, config.language)
        if cached is not None:
            return cached

    cmd = [
        str(venv_python()), "-I", str(worker_path()), "transcribe",
        "--model", model, "--models-dir", str(models_dir()),
        # No --threads: faster-whisper's default of 4 was faster here than
        # every CPU (small: 6 s on 4 threads, 12.5 s on 10, for 8.5 s of
        # speech), as more threads contend for memory bandwidth.
        "--audio", str(audio),
    ]
    if config.language:
        cmd += ["--language", config.language]
    # A CPU can take a few times the length of the audio.
    timeout = max(1, config.timeout_seconds, int(3 * (duration or 0)))
    env = {**subprocess_env(), "HF_HUB_OFFLINE": "1"}

    async with _lock():
        # Another message may have transcribed this file while we waited.
        if cache is not None:
            cached = _read_cache(cache, model, config.language)
            if cached is not None:
                return cached
        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env=env,
            )
        except OSError as e:
            logger.warning("Voice transcription could not start: %s", e)
            return None
        try:
            stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=timeout)
        except (TimeoutError, asyncio.TimeoutError):
            proc.kill()
            await proc.wait()
            logger.warning(
                "Voice transcription of %s took longer than %ss; stopped", audio.name, timeout,
            )
            return None
        except asyncio.CancelledError:
            proc.kill()
            await proc.wait()
            raise

        if proc.returncode != 0:
            detail = stderr.decode("utf-8", errors="replace").strip().splitlines()[-1:] or ["no output"]
            logger.warning("Voice transcription of %s failed: %s", audio.name, detail[0])
            return None
        try:
            data = json.loads(stdout.decode("utf-8"))
            transcript = Transcript(
                text=str(data["text"]).strip(),
                language=str(data.get("language") or ""),
                duration=float(data.get("duration") or 0.0),
            )
        except (ValueError, KeyError, TypeError) as e:
            logger.warning("Voice transcription of %s returned no transcript: %s", audio.name, e)
            return None
        if cache is not None and transcript.text:
            _write_cache(cache, transcript, model, config.language)
    return transcript

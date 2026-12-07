"""Local speech-to-text for voice messages (faster-whisper).

Nothing here sends audio off the machine. The model runs in a virtual
environment of its own under ``<NERVE_HOME>/transcription/`` (see
:mod:`nerve.transcription.installer`), in a child process for each file (see
:mod:`nerve.transcription.worker`), so its heavy dependencies stay out of
Nerve's own environment and a crash in it cannot take the daemon down.

Nobody is asked: when the Telegram bot starts, the model recommended for
the host is installed in the background, or skipped when none fits; then
voice messages are not transcribed. ``transcription.enabled: false`` turns
it off.
"""

from nerve.transcription.host import (
    MODELS,
    HostInfo,
    WhisperModel,
    detect_host,
    model_named,
    recommend,
)
from nerve.transcription.installer import (
    FASTER_WHISPER_VERSION,
    RETRY_AFTER_SECONDS,
    InstallError,
    cancel,
    chosen_model,
    ensure_installed,
    environment_retry_delay,
    install,
    installed_models,
    is_installed,
    last_failure,
    transcription_home,
)
from nerve.transcription.service import Transcript, transcribe, transcript_cache_path

__all__ = [
    "FASTER_WHISPER_VERSION",
    "HostInfo",
    "InstallError",
    "MODELS",
    "RETRY_AFTER_SECONDS",
    "Transcript",
    "WhisperModel",
    "cancel",
    "chosen_model",
    "detect_host",
    "ensure_installed",
    "environment_retry_delay",
    "install",
    "installed_models",
    "is_installed",
    "last_failure",
    "model_named",
    "recommend",
    "transcribe",
    "transcript_cache_path",
    "transcription_home",
]

"""What this host can run, and which Whisper model to recommend for it.

Read without installing anything: CPUs and memory as the process sees them
(a container's cgroup limits included), the CPU architecture and free disk
space where the model will be stored. Models run on the CPU: the environment
has no CUDA libraries, which faster-whisper would need for a GPU.
"""

from __future__ import annotations

import os
import platform
import shutil
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

GIB = 1024 ** 3
MB = 1000 ** 2

# Room for the virtual environment itself (faster-whisper, CTranslate2,
# ONNX Runtime, PyAV), on top of the model.
VENV_BYTES = 1000 * MB


@dataclass(frozen=True)
class WhisperModel:
    """One faster-whisper model the setup offers."""

    name: str
    download_mb: int        # size of the model files on Hugging Face
    min_memory_gib: float   # memory it needs to run on a CPU, with headroom
    summary: str

    @property
    def download_bytes(self) -> int:
        return self.download_mb * MB


# Smallest first. Download sizes are the model repositories' file sizes on
# Hugging Face; the memory figures are rough needs on a CPU with int8.
MODELS: tuple[WhisperModel, ...] = (
    WhisperModel("tiny", 78, 1, "fastest, rough transcripts"),
    WhisperModel("base", 148, 1, "fast, rough on accents and noise"),
    WhisperModel("small", 486, 2, "a good balance for a small server"),
    WhisperModel("medium", 1531, 4, "accurate, slow on a CPU"),
    WhisperModel("large-v3-turbo", 1622, 4, "close to large-v3, several times faster"),
    WhisperModel("large-v3", 3091, 6, "the most accurate; slow on a CPU"),
)


def model_named(name: str) -> WhisperModel | None:
    """The offered model called *name*, or None."""
    return next((m for m in MODELS if m.name == name), None)


@dataclass(frozen=True)
class HostInfo:
    """The resources a model would run with here. ``None`` means unknown."""

    cpus: int
    memory_bytes: int | None
    disk_free_bytes: int | None
    arch: str = ""  # platform.machine(): x86_64, aarch64, arm64, ...

    @property
    def arm(self) -> bool:
        return self.arch.lower() in {"aarch64", "arm64"} or self.arch.lower().startswith("arm")

    def describe(self) -> str:
        """One line for a person: ``10 CPUs (x86_64), 7.8 GiB RAM, 345 GB free``."""
        memory = (
            f"{self.memory_bytes / GIB:.1f} GiB RAM" if self.memory_bytes else "RAM unknown"
        )
        disk = (
            f"{self.disk_free_bytes / 1e9:.0f} GB free" if self.disk_free_bytes is not None
            else "free space unknown"
        )
        cpus = f"{self.cpus} CPUs ({self.arch})" if self.arch else f"{self.cpus} CPUs"
        return f"{cpus}, {memory}, {disk}"


def _read(path: str) -> str | None:
    try:
        return Path(path).read_text(encoding="utf-8").strip()
    except OSError:
        return None


def _cgroup_cpu_limit() -> float | None:
    """The CPU quota of this cgroup (v2 ``cpu.max``, else v1), or None."""
    text = _read("/sys/fs/cgroup/cpu.max")
    if text:
        quota, _, period = text.partition(" ")
        if quota != "max" and period:
            try:
                return int(quota) / int(period)
            except ValueError:
                return None
        return None
    quota = _read("/sys/fs/cgroup/cpu/cpu.cfs_quota_us")
    period = _read("/sys/fs/cgroup/cpu/cpu.cfs_period_us")
    try:
        if quota and period and int(quota) > 0:
            return int(quota) / int(period)
    except ValueError:
        pass
    return None


def _cpu_count() -> int:
    try:
        count = len(os.sched_getaffinity(0))
    except (AttributeError, OSError):
        count = os.cpu_count() or 1
    limit = _cgroup_cpu_limit()
    if limit:
        count = min(count, max(1, int(limit)))
    return max(1, count)


def _memory_bytes() -> int | None:
    """Physical memory, or the cgroup's limit when that is lower."""
    total: int | None = None
    meminfo = _read("/proc/meminfo")
    if meminfo:
        for line in meminfo.splitlines():
            if line.startswith("MemTotal:"):
                try:
                    total = int(line.split()[1]) * 1024
                except (IndexError, ValueError):
                    pass
                break
    if total is None and sys.platform == "darwin":
        try:
            out = subprocess.run(
                ["sysctl", "-n", "hw.memsize"], capture_output=True, text=True, timeout=5,
            )
            total = int(out.stdout.strip())
        except (OSError, ValueError, subprocess.SubprocessError):
            total = None
    if total is None:
        try:
            total = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")
        except (AttributeError, OSError, ValueError):
            total = None
    for path in ("/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory/memory.limit_in_bytes"):
        limit = _read(path)
        if limit and limit.isdigit():
            # cgroup v1 reports "no limit" as a huge number.
            limit_bytes = int(limit)
            if total is None or limit_bytes < total:
                total = limit_bytes
            break
    return total


def _disk_free_bytes(target: Path) -> int | None:
    """Free space where *target* is, or would be once created."""
    probe = Path(target)
    while not probe.exists() and probe != probe.parent:
        probe = probe.parent
    try:
        return shutil.disk_usage(probe).free
    except OSError:
        return None


def detect_host(target: Path) -> HostInfo:
    """The resources here; *target* is where the model will be stored."""
    return HostInfo(
        cpus=_cpu_count(),
        memory_bytes=_memory_bytes(),
        disk_free_bytes=_disk_free_bytes(target),
        arch=platform.machine(),
    )


def _fits(model: WhisperModel, host: HostInfo) -> bool:
    if host.memory_bytes is not None and host.memory_bytes < model.min_memory_gib * GIB:
        return False
    if host.disk_free_bytes is not None:
        # The download and the environment, with a quarter of the model spare.
        needed = VENV_BYTES + model.download_bytes * 1.25
        if host.disk_free_bytes < needed:
            return False
    return True


def recommend(host: HostInfo) -> str | None:
    """The model to recommend for *host*, or None when none fits.

    On an x86 CPU, large-v3-turbo wants 8 CPUs and about 6 GiB; small suits
    4 CPUs and 3 GiB; base anything smaller. On an ARM CPU, small is the most
    offered: on a 10-core ARM host (Apple Silicon under OrbStack)
    large-v3-turbo took about twice the length of the audio and small under
    it. A model that does not fit the memory or the free disk space steps
    down to the next smaller one. large-v3 and medium are never recommended
    (too slow on a CPU) but can be named in ``transcription.model``.
    """
    gib = host.memory_bytes / GIB if host.memory_bytes is not None else None
    if host.cpus >= 8 and (gib is None or gib >= 6) and not host.arm:
        first = "large-v3-turbo"
    elif host.cpus >= 4 and (gib is None or gib >= 3):
        first = "small"
    else:
        first = "base"
    # Step down in this order; medium is never the pick, as large-v3-turbo
    # is about as large and much faster.
    ladder = ["large-v3-turbo", "small", "base", "tiny"]
    for name in ladder[ladder.index(first):]:
        model = model_named(name)
        if model is not None and _fits(model, host):
            return name
    return None

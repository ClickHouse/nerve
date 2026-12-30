"""Run faster-whisper once; executed by the transcription environment's python.

This file runs in the virtual environment that
:mod:`nerve.transcription.installer` creates, as ``python -I worker.py ...``,
not inside Nerve: it imports only the standard library and faster-whisper.
It prints one JSON object on stdout and exits 0, or prints the error on
stderr and exits 1.

    download   --model NAME --models-dir DIR
        Fetch the model into DIR. Prints {"path": "<model directory>"}.
    check      --model NAME --models-dir DIR
        Transcribe a second of silence from a WAV file: the model loads and
        audio decodes. Prints {"ok": true}.
    transcribe --model NAME --models-dir DIR --audio FILE [--language CODE] [--threads N]
        Prints {"text": "...", "language": "ru", "duration": 9.4}.

The model runs on the CPU: the environment has no CUDA libraries, which a
GPU would need.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
import wave


def _download(args: argparse.Namespace) -> dict:
    from faster_whisper import download_model

    return {"path": download_model(args.model, cache_dir=args.models_dir)}


def _model(args: argparse.Namespace):
    from faster_whisper import WhisperModel

    return WhisperModel(
        args.model,
        # The fastest compute type the CPU supports (int8 on most).
        device="cpu",
        compute_type="auto",
        cpu_threads=getattr(args, "threads", 0),
        download_root=args.models_dir,
        local_files_only=True,
    )


def _check(args: argparse.Namespace) -> dict:
    model = _model(args)
    fd, path = tempfile.mkstemp(suffix=".wav")
    os.close(fd)
    try:
        with wave.open(path, "wb") as silence:
            silence.setnchannels(1)
            silence.setsampwidth(2)
            silence.setframerate(16000)
            silence.writeframes(b"\x00\x00" * 16000)
        segments, _info = model.transcribe(path, vad_filter=False, beam_size=1)
        list(segments)
    finally:
        os.unlink(path)
    return {"ok": True}


def _transcribe(args: argparse.Namespace) -> dict:
    model = _model(args)
    segments, info = model.transcribe(
        args.audio,
        language=args.language or None,
        vad_filter=True,
        beam_size=5,
    )
    text = " ".join(segment.text.strip() for segment in segments).strip()
    return {"text": text, "language": info.language, "duration": info.duration}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="nerve-transcription-worker")
    sub = parser.add_subparsers(dest="command", required=True)
    download = sub.add_parser("download")
    download.add_argument("--model", required=True)
    download.add_argument("--models-dir", required=True)
    check = sub.add_parser("check")
    check.add_argument("--model", required=True)
    check.add_argument("--models-dir", required=True)
    transcribe = sub.add_parser("transcribe")
    transcribe.add_argument("--model", required=True)
    transcribe.add_argument("--models-dir", required=True)
    transcribe.add_argument("--audio", required=True)
    transcribe.add_argument("--language", default="")
    transcribe.add_argument("--threads", type=int, default=0)
    args = parser.parse_args(argv)
    try:
        run = {"download": _download, "check": _check, "transcribe": _transcribe}[args.command]
        result = run(args)
    except Exception as e:  # noqa: BLE001 - reported to the parent, which decides
        print(f"{type(e).__name__}: {e}", file=sys.stderr)
        return 1
    print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())

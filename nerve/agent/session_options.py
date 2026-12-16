"""The backend, model, effort and working folder of a new session.

``POST /api/sessions`` and the agent's ``session_create`` tool resolve and
check them the same way, before a session row exists:

* ``backend``: one of the engine's backends; empty gives ``agent.backend``.
  A backend with a preflight must be available.
* ``model``: empty gives the backend's default for the source. A backend
  that can check a model (Codex) refuses one it cannot serve.
* ``effort``: a level of :func:`~nerve.agent.effort.normalize_effort`, or
  empty for the default.
* ``cwd``: empty gives the workspace. With ``make_cwd``, a missing folder is
  created; else it must exist.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

from nerve.agent.backends.base import BackendError
from nerve.agent.effort import normalize_effort

if TYPE_CHECKING:
    from nerve.agent.engine import AgentEngine

# The names of the agent backends in error messages.
BACKEND_LABELS = {"claude": "Claude", "codex": "Codex", "antigravity": "Antigravity"}


class SessionOptionsError(ValueError):
    """An option is not valid, or its backend is not available.

    ``status`` is the HTTP status of the refusal: 400 for a value that is not
    valid, 503 for a backend that is not available.
    """

    def __init__(self, message: str, *, status: int = 400) -> None:
        super().__init__(message)
        self.status = status


@dataclass(frozen=True)
class SessionOptions:
    """The resolved options. ``metadata`` is the session metadata that they
    give (``backend_override``, ``effort``), or ``None``."""

    backend: str
    model: str
    effort: str | None
    cwd: str
    metadata: dict | None


async def resolve_session_options(
    engine: "AgentEngine", *, backend: str | None, model: str | None,
    effort: str | None, cwd: str | None, source: str, make_cwd: bool,
) -> SessionOptions:
    """Resolve and check the options of a new session. Raises
    :class:`SessionOptionsError`."""
    try:
        effort_level = normalize_effort(effort)
    except ValueError as e:
        raise SessionOptionsError(str(e)) from e
    metadata = None
    if backend:
        name = backend.strip().lower()
        if name not in engine._backends:
            raise SessionOptionsError(
                f"Unknown backend {name!r} (known: {sorted(engine._backends)})",
            )
        metadata = {"backend_override": name}
    else:
        name = engine.config.agent.backend
    selected = engine._backends[name]
    run_preflight = getattr(selected, "preflight", None)
    if run_preflight is not None:
        preflight = await run_preflight()
        if not preflight.get("available"):
            label = BACKEND_LABELS.get(name, name)
            raise SessionOptionsError(
                f"{label} is unavailable: {preflight.get('reason', 'preflight failed')}",
                status=503,
            )
    folder = str(engine.config.workspace)
    if cwd:
        path = Path(cwd).expanduser().resolve()
        if not path.is_dir():
            if not make_cwd:
                raise SessionOptionsError(f"The working directory {path} does not exist")
            # Auto-create missing workdirs (review loops and chats may
            # target a fresh scratch directory).
            try:
                path.mkdir(parents=True, exist_ok=True)
            except OSError as e:
                raise SessionOptionsError(
                    f"Cannot create working directory {path}: {e}",
                ) from e
        folder = str(path)
    requested_model = (model or "").strip()
    if requested_model:
        # Same optional-validation seam the engine uses per turn: backends
        # that can cheaply reject a model (codex) do so here, before a row
        # with an unservable model is minted; claude accepts any ID (Ollama
        # models ride the claude backend, so the list is open-ended).
        validate_model = getattr(selected, "validate_model", None)
        if validate_model is not None:
            try:
                await validate_model(requested_model)
            except BackendError as e:
                raise SessionOptionsError(str(e)) from e
    if effort_level is not None:
        metadata = {**(metadata or {}), "effort": effort_level}
    return SessionOptions(
        backend=name,
        model=requested_model or selected.default_model(source),
        effort=effort_level,
        cwd=folder,
        metadata=metadata,
    )

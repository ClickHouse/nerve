"""Antigravity backend: Google's Antigravity agent (google-antigravity SDK).

One SDK agent, and so one ``localharness`` process, per Nerve session, one
turn at a time: the process model of the other backends, so the idle sweep,
kill and rebuild work as they do there. The SDK is the optional extra
``antigravity`` and is imported only when a client or a preflight needs it.

How the harness reports a turn:

* Text and thinking stream as deltas of steps (``Step.content_delta`` /
  ``thinking_delta``).
* Tool calls come from two hooks. The pre-tool decide hook gets the call
  before it runs (the model's arguments and call id); the post-tool hook gets
  its result after it ran, and the harness waits for that hook before it goes
  on. The steps of a tool call carry no result for MCP tools, and the hooks'
  step ids do not match the steps' ids, so the two hooks, paired by the
  model's call id, are the source of ``ToolUse`` and ``ToolResult``.
* Usage is cumulative for the conversation and has no cost: see
  :mod:`.pricing`.
* The harness connects the MCP servers at its first turn. When one does not
  load, that turn fails and the harness takes no other turn, so the client
  starts a new harness without the server (``_recover_mcp_load``).

The SDK starts and stops the harness with blocking calls, so each client
runs its agent on a loop of its own (:mod:`.runtime`). Hooks run on that
loop; events cross to Nerve's loop through a queue.

**The system prompt never goes on a command line.** The SDK starts the
harness with its binary path as the only argument and sends the
configuration, the system prompt and the endpoint key included, over the
harness's stdin and its local WebSocket.
"""

from __future__ import annotations

import asyncio
import base64
import importlib.metadata
import importlib.util
import logging
import mimetypes
import os
import re
import signal
import threading
import time
import uuid
from pathlib import Path
from typing import Any, AsyncIterator, Collection

from nerve.agent.backends import events as ev
from nerve.agent.backends.antigravity import pricing, tools
from nerve.agent.backends.antigravity.mcp_probe import unanswered
from nerve.agent.backends.antigravity.runtime import LoopThread, call_in_loop
from nerve.agent.backends.base import (
    AgentClient,
    BackendCapabilities,
    BackendError,
    SessionSpec,
    TransportDiedError,
    TurnInput,
    config_excluded_tools,
    runtime_only_catalog_tools,
)
from nerve.agent.backends.images import validate_image_data
from nerve.agent.interactive import defer_idle_timeout
from nerve.inference_principal import session_inference_headers, system_inference_headers
from nerve.skills.library_proposals import LIBRARY_TOOLS

logger = logging.getLogger(__name__)

INSTALL_HINT = (
    "The Antigravity backend needs the optional extra 'antigravity': "
    "uv sync --extra antigravity (or pip install 'nerve[antigravity]')"
)

# The key sent to ``antigravity.base_url`` when none is configured.
ENDPOINT_KEY_PLACEHOLDER = "nerve-endpoint"
# The header that names the conversation on each request to
# ``antigravity.base_url``. The inference gateway takes a request's session
# ID from it (Codex sends the same header).
SESSION_HEADER = "Session-Id"

# Upper bound of the start of a harness (spawn, handshake, MCP servers).
_CONNECT_TIMEOUT_SECONDS = 120.0
# Upper bound of the teardown on the client's own loop.
_DISCONNECT_TIMEOUT_SECONDS = 30.0
# Upper bound of a send and of an interrupt request.
_REQUEST_TIMEOUT_SECONDS = 30.0
# An attachment read from a path is not read when it is larger than this.
_MAX_ATTACHMENT_BYTES = 20 * 1024 * 1024
# The variable that marks the harness of one client and the commands it
# starts, so a harness that a failed start or teardown leaves behind can be
# found and stopped (see _kill_marked_processes).
HARNESS_MARKER_ENV = "NERVE_ANTIGRAVITY_CLIENT"
# How long the post-tool hook of a command waits for the step that carries
# its exit code. The hook's own data has only the output. The step comes
# from the harness at about the same time, on another path.
_EXIT_CODE_WAIT_SECONDS = 1.0
# A conversation id is a hex string; anything else is no resume target.
_CONVERSATION_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,128}$")
# The harness's error for a resume target that is not in the save dir.
_MISSING_CONVERSATION_RE = re.compile(r"not found in .*cannot resume", re.IGNORECASE)
# Errors of the SDK when the harness or its WebSocket went away.
_HARNESS_GONE_RE = re.compile(
    r"Harness process exited|Error in reader loop|Connection not established",
    re.IGNORECASE,
)
# MCP server names the harness accepts.
_MCP_NAME_RE = re.compile(r"^[A-Za-z0-9_-]+$")
# The harness's error for an MCP server that it could not connect or list.
_MCP_LOAD_FAILED_RE = re.compile(r"^MCP load failed for ([A-Za-z0-9_-]+):")
# The wait before the client starts a new harness after that error.
_MCP_RESTART_DELAY_SECONDS = 1.0
# Timeout of the preflight's model list request.
_MODEL_LIST_TIMEOUT_SECONDS = 10.0

_BACKEND_NOTES = """

<backend-notes>
You are running on Nerve's Antigravity backend (Gemini).
- Nerve's tools (memorize, memory_recall, task_*, notify, ask_user, skills,
  schedule_wakeup, ...) come from the `nerve` MCP server. Your tool list
  names them `mcp_nerve_<name>`; they are Nerve's `mcp__nerve__<name>` tools.
- Nerve's `skill_*` tools give Nerve runbooks. A runbook that you loaded in
  this conversation stays valid on later turns; load it again only when it is
  no longer in your context or it changed.
- To schedule a future wakeup of this session, use the `schedule_wakeup` tool
  of the `nerve` server.
- The persistent question tool is `ask_user` of the `nerve` server.
- Write plain Markdown links and paths; the chat does not open file:// links.
</backend-notes>
"""


def _backend_notes(memory_backend: str, memory_tools: bool = True) -> str:
    """The backend notes; under Loom, the tool line names Loom's memory tools
    instead of Nerve's, which are not served then, and none at all when the
    session gets no ``loom`` server (``memory_tools`` false)."""
    if memory_backend != "loom":
        return _BACKEND_NOTES
    notes = _BACKEND_NOTES.replace("(memorize, memory_recall, task_*,", "(task_*,")
    if memory_tools:
        notes = notes.replace(
            "</backend-notes>",
            "- Memory is Loom's: its tools (`loom_search`, `loom_memory_set`, ...)\n"
            "  come from the `loom` MCP server.\n</backend-notes>",
        )
    return notes


def _continue_note(skipped: set[str]) -> str:
    """The text that continues a turn in a new harness. The conversation has
    the person's message already, from the turn that failed."""
    note = "The message above got no answer, because of a connection problem. Answer it now."
    if skipped:
        note += (
            " These MCP servers did not load, so their tools are not available: "
            + ", ".join(sorted(skipped)) + "."
        )
    return f"<backend-notes>\n{note}\n</backend-notes>"


def _sdk() -> Any:
    """The SDK package, or a :class:`BackendError` with the install command."""
    try:
        import google.antigravity as sdk  # noqa: PLC0415 - optional extra
    except ImportError as e:
        raise BackendError(INSTALL_HINT) from e
    return sdk


def sdk_installed() -> bool:
    try:
        return importlib.util.find_spec("google.antigravity") is not None
    except (ImportError, ValueError):
        return False


def _sdk_version() -> str | None:
    try:
        return importlib.metadata.version("google-antigravity")
    except importlib.metadata.PackageNotFoundError:
        return None


def _harness_path() -> Path | None:
    """The ``localharness`` binary of the installed SDK, or ``None``."""
    override = os.environ.get("ANTIGRAVITY_HARNESS_PATH")
    if override:
        return Path(override)
    spec = importlib.util.find_spec("google.antigravity")
    if spec is None or not spec.submodule_search_locations:
        return None
    for location in spec.submodule_search_locations:
        candidate = Path(location) / "bin" / "localharness"
        if candidate.exists():
            return candidate
    return None


def _kill_marked_processes(marker: str) -> int:
    """Kill (SIGKILL) every process whose environment has
    ``HARNESS_MARKER_ENV=<marker>``: the harness of one client and the
    commands it started. Returns how many it killed.

    For a harness that a failed start or teardown leaves behind. The SDK
    reads the harness's first reply with a blocking read, so a harness that
    hangs before it answers holds that read, and the client's loop thread,
    until the harness ends. The marker is random for each client, so no
    other process matches it. Linux only (``/proc``); elsewhere nothing is
    killed.
    """
    proc = Path("/proc")
    if not marker or not proc.is_dir():
        return 0
    needle = b"\0" + f"{HARNESS_MARKER_ENV}={marker}".encode() + b"\0"
    killed = 0
    for entry in proc.iterdir():
        if not entry.name.isdigit() or int(entry.name) == os.getpid():
            continue
        try:
            environ = (entry / "environ").read_bytes()
        except OSError:
            continue
        if needle in b"\0" + environ + b"\0":
            try:
                os.kill(int(entry.name), signal.SIGKILL)
                killed += 1
            except OSError:
                pass
    return killed


def _private_dir(path: Path) -> Path:
    """Create *path* (and parents) and make it 0700: it holds conversations."""
    path.mkdir(parents=True, exist_ok=True)
    try:
        path.chmod(0o700)
    except OSError as e:
        logger.warning("Could not set mode 0700 on %s: %s", path, e)
    return path


class AntigravityBackend:
    """Google Antigravity (google-antigravity SDK) backend."""

    name = "antigravity"
    capabilities = BackendCapabilities(
        cost_is_cumulative=False,
        supports_idle_stream=False,
        supports_cache_ttl=False,
        interactive_builtins=False,
        reports_context_window=False,
        supports_fork=False,
        supports_tool_limit=True,
    )

    def __init__(self, deps: Any):
        self._deps = deps
        self._preflight_cache: tuple[float, dict[str, Any]] | None = None
        self._preflight_lock = asyncio.Lock()
        # The models that the endpoint listed at the last preflight.
        self._live_models: set[str] = set()

    @property
    def config(self):
        """The live config, resolved per read rather than captured."""
        return self._deps.config()

    @property
    def ag(self):
        """The live ``antigravity`` section (see ``CodexBackend.codex``)."""
        return self._deps.config().antigravity

    # -- policy ---------------------------------------------------------- #

    def default_model(self, source: str) -> str:
        if source in ("cron", "hook") and self.ag.cron_model:
            return self.ag.cron_model
        return self.ag.model

    def nerve_tools_served(self) -> bool:
        """Whether a session reaches Nerve's tools over the gateway's MCP
        endpoint (see ``CodexBackend.nerve_tools_served``)."""
        return bool(self._deps.gateway_port()) and self._deps.mint_session_token is not None

    def excluded_tools(self) -> set[str]:
        excluded = config_excluded_tools(self.config, self._deps.library())
        if not self.nerve_tools_served():
            excluded |= LIBRARY_TOOLS
        return excluded

    def configured_models(self) -> list[str]:
        """The model menu from config: ``models``, with ``model`` first when
        the list does not name it."""
        models = [m for m in dict.fromkeys(self.ag.models or []) if m]
        if self.ag.model and self.ag.model not in models:
            models.insert(0, self.ag.model)
        return models

    async def validate_model(self, model: str) -> None:
        """Refuse a model of another backend before a harness starts."""
        allowed = {
            self.ag.model,
            self.ag.cron_model or self.ag.model,
            *(self.ag.models or []),
            *(self.ag.pricing or {}).keys(),
            *self._live_models,
        }
        if model in allowed:
            return
        preflight = await self.preflight()
        if model in set(preflight.get("catalog_models") or []):
            return
        raise BackendError(
            f"Model {model!r} is not available for the Antigravity backend "
            f"(available: {sorted(m for m in allowed | self._live_models if m)})"
        )

    def save_dir(self) -> Path:
        return Path(os.path.expanduser(self.ag.home_dir)) / "conversations"

    def app_data_dir(self, session_id: str) -> Path:
        return Path(os.path.expanduser(self.ag.home_dir)) / "app-data" / session_id

    def validate_resume_target(self, native_id: str, cwd: str) -> bool:
        """The harness keeps each conversation in ``<save_dir>/<id>.db``."""
        if not native_id or not _CONVERSATION_ID_RE.match(native_id):
            return False
        return (self.save_dir() / f"{native_id}.db").is_file()

    # -- preflight ------------------------------------------------------- #

    def endpoint_kind(self) -> str:
        if self.ag.base_url:
            return "endpoint"
        return "vertex" if self.ag.vertex else "gemini_api"

    async def preflight(self, *, force: bool = False) -> dict[str, Any]:
        """Whether sessions can start: the SDK, its binary and a credential.

        With ``base_url``, also the endpoint's model list
        (``GET <base_url>/v1beta/models``), which narrows the model menu. A
        failed list read is reported and keeps the configured menu: the
        endpoint stays the authority on a turn.
        """
        now = time.monotonic()
        if not force and self._preflight_cache and now - self._preflight_cache[0] < 60:
            return dict(self._preflight_cache[1])
        async with self._preflight_lock:
            result = await self._preflight()
            self._preflight_cache = (time.monotonic(), result)
            return dict(result)

    async def _preflight(self) -> dict[str, Any]:
        ag = self.ag
        base = {
            "base_url": ag.base_url,
            "endpoint": self.endpoint_kind(),
            "default_model": ag.model,
            "models": self.configured_models(),
        }
        if not sdk_installed():
            return {**base, "available": False, "installed": False, "reason": INSTALL_HINT}
        version = _sdk_version()
        harness = await asyncio.to_thread(_harness_path)
        if harness is None or not harness.exists():
            return {
                **base, "available": False, "version": version,
                "reason": "The Antigravity SDK is installed without its localharness binary",
            }
        problem = ag.credentials_problem()
        if problem:
            return {**base, "available": False, "version": version, "reason": problem}
        result = {**base, "available": True, "version": version}
        if ag.base_url:
            listed, error = await self._list_endpoint_models()
            if listed is not None:
                self._live_models = set(listed)
                result["catalog_models"] = sorted(listed)
                result["models"] = [m for m in self.configured_models() if m in listed]
                if listed and ag.model not in listed:
                    # A session would start on a model that the endpoint does
                    # not serve (as Codex refuses an unlisted codex.model).
                    shown = ", ".join(sorted(listed)[:12])
                    result["available"] = False
                    result["reason"] = (
                        f"antigravity.model {ag.model!r} is not listed by "
                        f"{ag.base_url} (listed: {shown})"
                    )
            else:
                result["catalog_error"] = error
        return result

    async def _list_endpoint_models(self) -> tuple[list[str] | None, str | None]:
        """The model ids that ``<base_url>/v1beta/models`` lists."""
        import httpx  # noqa: PLC0415 - only for this call

        headers = dict(system_inference_headers())
        key = self.ag.resolve_api_key()
        if key:
            headers["x-goog-api-key"] = key
        url = f"{self.ag.base_url}/v1beta/models"
        try:
            async with httpx.AsyncClient(timeout=_MODEL_LIST_TIMEOUT_SECONDS) as client:
                response = await client.get(url, headers=headers)
            if response.status_code != 200:
                return None, f"GET {url}: HTTP {response.status_code}"
            data = response.json()
        except (httpx.HTTPError, ValueError) as e:
            return None, f"GET {url}: {e}"
        names: list[str] = []
        for item in (data.get("models") or []) if isinstance(data, dict) else []:
            name = str((item or {}).get("name") or "") if isinstance(item, dict) else ""
            name = name.removeprefix("models/")
            if name and name not in names:
                names.append(name)
        return names, None

    # -- client construction --------------------------------------------- #

    async def create_client(self, spec: SessionSpec) -> "AntigravityClient":
        _sdk()
        if spec.fork:
            raise BackendError("Chats on the Antigravity backend cannot be forked")
        problem = self.ag.credentials_problem()
        if problem:
            raise BackendError(f"Antigravity backend: {problem}")
        if self.nerve_tools_served():
            await self._deps.mcp_serving()
        client = AntigravityClient(self, spec)
        try:
            await client.connect()
            return client
        except BaseException:
            await client.disconnect()
            raise

    def _notes(self) -> str:
        memory_backend = self.config.memory.backend
        if memory_backend != "loom":
            return _backend_notes(memory_backend)
        offered = bool(self._deps.managed_mcp) and any(
            getattr(server, "name", "") == "loom" for server in self._deps.external_mcp_servers()
        )
        return _backend_notes(memory_backend, offered)

    def thinking_level(self, effort: str | None) -> str | None:
        return (self.ag.effort_map or {}).get(effort or "")

    def builtin_tools(self, spec: SessionSpec | None = None) -> list[str]:
        """The built-in tools of a session. ``search_web`` sends Google's
        ``googleSearch`` tool, which an inference gateway refuses. A workflow
        run has no ``search_web``: grounding is billed per request, outside
        the token cost that its budget meters."""
        names = list(tools.ENABLED_BUILTINS)
        if not self.ag.base_url and (spec is None or spec.source != "workflow"):
            names.append(tools.SEARCH_BUILTIN)
        if spec is not None:
            # What the session's limit (``tools_only``) leaves.
            names = [n for n in names if spec.mcp.allows_tool(tools.nerve_name(n))]
        return names

    def mcp_servers(self, spec: SessionSpec, skip: Collection[str] = ()) -> list[Any]:
        """The SDK MCP server configs of a session: Nerve's endpoint first,
        then the external servers without those named in *skip*. Eager: with
        lazy loading the model gets only a generic ``call_mcp_tool`` and must
        read schema files."""
        sdk_types = _sdk().types
        servers: list[Any] = []
        timeout = float(max(1, int(self.ag.tool_timeout_sec)))
        if self.nerve_tools_served():
            token = None
            if self._deps.mint_session_token is not None:
                try:
                    token = self._deps.mint_session_token(spec.session_id)
                except Exception as e:  # noqa: BLE001
                    logger.warning(
                        "Could not mint MCP session token for %s: %s", spec.session_id, e,
                    )
            if token:
                port = self._deps.gateway_port()
                endpoint = "/" + self.config.mcp_endpoint.path.strip("/") + "/"
                servers.append(sdk_types.McpStreamableHttpServer(
                    name="nerve",
                    url=f"http://127.0.0.1:{port}{endpoint}",
                    headers={"Authorization": f"Bearer {token}"},
                    force_all_tools_eager=True,
                    sse_read_timeout=timeout,
                ))
        else:
            logger.warning(
                "Antigravity session %s starts WITHOUT nerve tools: gateway port "
                "or token minter unavailable", spec.session_id,
            )
        for srv in spec.mcp.servers(self._deps.external_mcp_servers()):
            if not getattr(srv, "enabled", True) or srv.name == "nerve" or srv.name in skip:
                continue
            name = str(srv.name)
            if not _MCP_NAME_RE.match(name):
                logger.warning("Skipping MCP server %r for antigravity: the name is not valid", name)
                continue
            hidden = runtime_only_catalog_tools([srv]).get(name) if self._deps.managed_mcp else None
            common: dict[str, Any] = {"name": name, "force_all_tools_eager": True}
            # With the tools that the session's limit turns off
            # (``mcp_tools_exclude``); the pre-tool hook refuses them too.
            disabled = sorted(set(hidden or ()) | spec.mcp.excluded_tools(name))
            if disabled:
                common["disabled_tools"] = disabled
            command = getattr(srv, "command", None)
            url = getattr(srv, "url", None)
            try:
                if command:
                    servers.append(sdk_types.McpStdioServer(
                        command=str(command),
                        args=[str(a) for a in (getattr(srv, "args", None) or [])],
                        env={str(k): str(v) for k, v in (getattr(srv, "env", None) or {}).items()} or None,
                        **common,
                    ))
                elif url:
                    servers.append(sdk_types.McpStreamableHttpServer(
                        url=str(url),
                        headers={str(k): str(v) for k, v in (getattr(srv, "headers", None) or {}).items()} or None,
                        sse_read_timeout=timeout,
                        **common,
                    ))
            except Exception as e:  # noqa: BLE001 - one bad server must not stop the session
                logger.warning("Skipping MCP server %r for antigravity: %s", name, e)
        return servers

    def endpoint(self, spec: SessionSpec, conversation_id: str | None = None) -> Any:
        """The SDK model endpoint of a session, whose requests name the
        conversation *conversation_id* when they go to ``base_url``."""
        sdk_types = _sdk().types
        ag = self.ag
        options_kwargs: dict[str, Any] = {}
        level = self.thinking_level(spec.effort)
        if level:
            options_kwargs["thinking_level"] = sdk_types.ThinkingLevel(level)
        if ag.max_output_tokens > 0:
            options_kwargs["max_output_tokens"] = ag.max_output_tokens
        options = sdk_types.GeminiModelOptions(**options_kwargs) if options_kwargs else None
        key = ag.resolve_api_key() or None
        if ag.base_url:
            headers = dict(session_inference_headers(
                spec.inference_principal,
                trigger=spec.inference_trigger, origin=spec.inference_origin,
            ))
            if conversation_id:
                headers[SESSION_HEADER] = conversation_id
            cls = sdk_types.VertexEndpoint if ag.vertex else sdk_types.GeminiAPIEndpoint
            # The harness refuses to start a Gemini API model without a key.
            # Without one, a proxy in front of the endpoint adds the
            # credential and replaces this value.
            return cls(
                base_url=ag.base_url, api_key=key or ENDPOINT_KEY_PLACEHOLDER,
                http_headers=headers or None, options=options,
            )
        if ag.vertex:
            # A project and a location select the standard mode, also when
            # the api_key_env variable holds a key: that key is for the
            # Gemini API, not Vertex AI's express mode.
            if ag.project and ag.location:
                return sdk_types.VertexEndpoint(project=ag.project, location=ag.location, options=options)
            return sdk_types.VertexEndpoint(api_key=key, options=options)
        return sdk_types.GeminiAPIEndpoint(api_key=key, options=options)

    def harness_env(self, marker: str | None = None) -> dict[str, str]:
        """Variables set for the harness, and so for its commands: the Google
        key variables are blank (the key goes in the harness configuration,
        and a command the agent runs does not inherit it), and the client's
        marker (HARNESS_MARKER_ENV)."""
        names = {"GEMINI_API_KEY", "GOOGLE_API_KEY", "GOOGLE_GEMINI_BASE_URL"}
        if self.ag.api_key_env:
            names.add(self.ag.api_key_env)
        env = {name: "" for name in sorted(names)}
        if marker:
            env[HARNESS_MARKER_ENV] = marker
        return env

    def agent_config(
        self, spec: SessionSpec, model: str, hooks: list[Any], conversation_id: str,
        *, resume: bool, marker: str | None = None, skip_mcp: Collection[str] = (),
    ) -> Any:
        """The SDK ``LocalAgentConfig`` of a session: it resumes the
        conversation *conversation_id*, or creates it with that id. It has no
        MCP server named in *skip_mcp*."""
        sdk = _sdk()
        from google.antigravity.hooks import policy  # noqa: PLC0415 - optional extra

        sdk_types = sdk.types
        endpoint = self.endpoint(spec, conversation_id)
        models = [
            sdk_types.ModelTarget(name=model, types=[sdk_types.ModelType.TEXT], endpoint=endpoint),
            # The image model is never called (generate_image is off), but the
            # SDK adds a default one without an endpoint when none is named.
            sdk_types.ModelTarget(
                name=model, types=[sdk_types.ModelType.IMAGE], endpoint=endpoint,
            ),
        ]
        capabilities = sdk_types.CapabilitiesConfig(
            enable_subagents=False,
            enabled_tools=[sdk_types.BuiltinTools(name) for name in self.builtin_tools(spec)],
        )
        save_dir = _private_dir(self.save_dir())
        app_data = _private_dir(self.app_data_dir(spec.session_id))
        mode = (
            sdk_types.SessionContinuationMode.RESUME if resume
            else sdk_types.SessionContinuationMode.CREATE_ONLY
        )
        servers = self.mcp_servers(spec, skip_mcp)
        return sdk.LocalAgentConfig(
            models=models,
            system_instructions=sdk_types.CustomSystemInstructions(
                text=spec.system_prompt + self._notes(),
            ),
            capabilities=capabilities,
            # allow_all also turns off the harness's workspace containment:
            # a Nerve agent works in more directories than its cwd.
            policies=[policy.allow_all()],
            hooks=hooks,
            mcp_servers=servers or None,
            workspaces=[spec.cwd],
            env=self.harness_env(marker),
            save_dir=str(save_dir),
            app_data_dir=str(app_data),
            conversation_id=conversation_id,
            session_continuation_mode=mode,
        )


class AntigravityClient(AgentClient):
    """One live Antigravity SDK agent (one localharness process) for one
    Nerve session."""

    def __init__(self, backend: AntigravityBackend, spec: SessionSpec):
        self._backend = backend
        self._spec = spec
        self.model: str = spec.model or backend.ag.model
        self._thread: LoopThread | None = None
        self._agent: Any = None
        self._main_loop: asyncio.AbstractEventLoop | None = None
        self._events: asyncio.Queue | None = None
        self._native_id: str | None = None
        self._resume_dropped = False
        self._dead = False
        # Turn state, used on the client's own loop.
        self._turn_task: asyncio.Task | None = None
        self._turn_started = 0.0
        self._usage_before: dict[str, int] = {}
        self._usage_seen: dict[str, int] = {}
        # Cost of the open turn's usage so far (0.0 between turns). Written
        # on the client's loop, read on the main loop: a float assignment is
        # atomic, so no lock.
        self._live_cost = 0.0
        self._model_calls = 0
        self._context_tokens: int | None = None
        self._last_error: str | None = None
        self._interrupted = False
        # The exit codes of finished commands, by command line (from the
        # run_command steps, which arrive before the post-tool hook).
        self._exit_codes: dict[str, int] = {}
        # Tool calls that started and have no result yet: call id ->
        # (Nerve tool name, input, start time). Read from both threads.
        self._open_calls: dict[str, tuple[str, dict[str, Any], float]] = {}
        self._calls_lock = threading.Lock()
        # Marks this client's harness and its commands (HARNESS_MARKER_ENV).
        self._marker = uuid.uuid4().hex
        # The MCP servers that did not load. A new client tries them again.
        self._skipped_mcp: set[str] = set()
        self._mcp_restarts = 0  # of the open turn
        self._restarting = False

    # -- protocol --------------------------------------------------------- #

    @property
    def native_session_id(self) -> str | None:
        return self._native_id

    @property
    def resume_dropped(self) -> bool:
        return self._resume_dropped

    async def connect(self) -> None:
        self._main_loop = asyncio.get_running_loop()
        self._events = asyncio.Queue()
        self._thread = LoopThread(f"antigravity-{self._spec.session_id[:8]}")
        resume_id = self._spec.resume_native_id
        if resume_id and not self._backend.validate_resume_target(resume_id, self._spec.cwd):
            logger.warning(
                "Antigravity conversation %s of session %s is gone; starting a new one",
                resume_id[:12], self._spec.session_id,
            )
            self._resume_dropped = True
            resume_id = None
        # A new conversation gets its id from Nerve, so the id is known
        # before the first request names it (SESSION_HEADER) and the engine
        # can persist it from the start.
        conversation_id = resume_id or uuid.uuid4().hex
        try:
            await self._start_harness(resume_id, conversation_id)
        except BaseException:
            # A start that failed or timed out can leave the harness running,
            # blocked before its first reply.
            await self._reap()
            raise

    async def _start_harness(self, resume_id: str | None, conversation_id: str) -> None:
        try:
            try:
                await self._thread.run(
                    self._start(conversation_id, resume=bool(resume_id)),
                    timeout=_CONNECT_TIMEOUT_SECONDS,
                )
            except Exception as e:
                if not (resume_id and _MISSING_CONVERSATION_RE.search(str(e))):
                    raise
                logger.warning(
                    "Antigravity could not resume %s for session %s; starting a new one",
                    resume_id[:12], self._spec.session_id,
                )
                self._resume_dropped = True
                conversation_id = uuid.uuid4().hex
                await self._thread.run(
                    self._start(conversation_id, resume=False), timeout=_CONNECT_TIMEOUT_SECONDS,
                )
        except BackendError:
            raise
        except Exception as e:
            raise BackendError(f"Antigravity harness did not start: {e}") from e
        self._native_id = conversation_id

    async def _start(self, conversation_id: str, *, resume: bool) -> None:
        """Start the SDK agent (on the client's own loop)."""
        sdk = _sdk()
        config = self._backend.agent_config(
            self._spec, self.model, self._hooks(), conversation_id, resume=resume,
            marker=self._marker, skip_mcp=self._skipped_mcp,
        )
        agent = sdk.Agent(config)
        await agent.__aenter__()
        self._agent = agent

    def _hooks(self) -> list[Any]:
        """The SDK hooks of this client (classes of the SDK's hook types)."""
        from google.antigravity.hooks import hooks as sdk_hooks  # noqa: PLC0415

        client = self

        class _PreTool(sdk_hooks.PreToolCallDecideHook):
            async def run(self, context: Any, data: Any) -> Any:
                return await client._pre_tool(data)

        class _PostTool(sdk_hooks.PostToolCallHook):
            async def run(self, context: Any, data: Any) -> None:
                await client._post_tool(data)

        class _ToolError(sdk_hooks.OnToolErrorHook):
            async def run(self, context: Any, data: Any) -> None:
                client._tool_error(data)
                return None

        return [_PreTool(), _PostTool(), _ToolError()]

    # -- turns ------------------------------------------------------------ #

    async def start_turn(self, turn: TurnInput) -> None:
        if not self.is_alive():
            raise TransportDiedError("antigravity harness is not running")
        assert self._thread is not None and self._events is not None
        while not self._events.empty():
            self._events.get_nowait()
        content = self._content(turn)
        try:
            await self._thread.run(self._send(content), timeout=_REQUEST_TIMEOUT_SECONDS)
        except BackendError:
            raise
        except Exception as e:
            if _HARNESS_GONE_RE.search(str(e)):
                self._dead = True
                raise TransportDiedError(f"antigravity harness died: {e}") from e
            raise BackendError(f"Antigravity could not start the turn: {e}") from e

    async def _send(self, content: Any) -> None:
        """Send a turn and start reading it (on the client's own loop)."""
        conv = self._agent.conversation
        self._interrupted = False
        self._last_error = None
        self._model_calls = 0
        self._context_tokens = None
        self._exit_codes.clear()
        with self._calls_lock:
            self._open_calls.clear()
        self._mcp_restarts = 0
        self._usage_before = pricing.usage_counts(conv.total_usage)
        self._usage_seen = dict(self._usage_before)
        self._live_cost = 0.0
        self._turn_started = time.monotonic()
        await conv.send(content)
        self._turn_task = asyncio.ensure_future(self._read_turn(conv))

    async def _read_turn(self, conv: Any) -> None:
        while True:
            status, error, died = await self._read_steps(conv)
            failed_load = _MCP_LOAD_FAILED_RE.match(error or "") if status == "failed" else None
            if failed_load is None or self._model_calls:
                break
            conv = await self._recover_mcp_load(failed_load[1], str(error))
            if conv is None:
                break
        if self._interrupted and status == "failed":
            status, error = "interrupted", None
        self._close_open_calls(status)
        if died is not None:
            self._dead = True
            self._post(died)
            return
        self._post(self._turn_completed(status, error))

    async def _read_steps(
        self, conv: Any,
    ) -> tuple[ev.TurnStatus, str | None, BaseException | None]:
        """Read the harness's steps to the end of its run: the status, the
        error, and the exception when the harness died."""
        sdk_types = _sdk().types
        status: ev.TurnStatus = "completed"
        error: str | None = None
        died: BaseException | None = None
        try:
            async for step in conv.receive_steps():
                self._on_step(step)
        except sdk_types.AntigravityCancelledError:
            status = "interrupted"
        except asyncio.CancelledError:
            raise
        except sdk_types.AntigravityExecutionError as e:
            if self._interrupted:
                status = "interrupted"
            else:
                status, error = "failed", str(e)
        except Exception as e:  # noqa: BLE001 - every turn ends with TurnCompleted
            if _HARNESS_GONE_RE.search(str(e)):
                died = TransportDiedError(f"antigravity harness died mid-turn: {e}")
            status, error = "failed", str(e)
        self._sample_usage()
        return status, error, died

    async def _recover_mcp_load(self, server: str, error: str) -> Any:
        """Continue the turn in a new harness after the MCP server *server*
        did not load, and return its conversation.

        The first start of a turn keeps every server that answers now, so a
        short outage costs no tools. A later one also leaves *server* out.
        Returns ``None`` when the turn cannot continue; then the client has no
        harness, and the next message gets a new client.
        """
        self._mcp_restarts += 1
        self._restarting = True
        try:
            await self._close_agent()
            first = self._mcp_restarts == 1
            if server in self._skipped_mcp or (server == "nerve" and not first):
                return None  # no session goes on without Nerve's tools
            await asyncio.sleep(_MCP_RESTART_DELAY_SECONDS)
            failed = await unanswered(
                srv for srv in self._backend.mcp_servers(self._spec, self._skipped_mcp)
                if srv.name != "nerve" and getattr(srv, "url", None)
            )
            if not first:
                failed.setdefault(server, error)
            if failed:
                self._skipped_mcp.update(failed)
                logger.warning(
                    "Antigravity session %s goes on without MCP servers that did not load: %s",
                    self._spec.session_id, failed,
                )
                self._post(ev.SystemEvent(
                    subtype="antigravity_status",
                    data={"method": "mcp_servers_skipped", "servers": failed},
                ))
            if self._interrupted:
                return None
            await self._restart()
            conv = self._agent.conversation
            if self._interrupted:
                return None
            await conv.send(_continue_note(self._skipped_mcp))
            return conv
        except Exception as e:  # noqa: BLE001 - the turn ends with the load error
            logger.warning(
                "Antigravity harness of session %s did not start again: %s",
                self._spec.session_id, e,
            )
            await self._close_agent()
            await self._reap()
            return None
        finally:
            self._restarting = False

    async def _restart(self) -> None:
        """Start a harness for the open turn, with the time limit of a first
        start. The SDK can block this loop until the harness answers, so a
        thread keeps the limit: it kills the harness, and the start fails."""
        limit = threading.Timer(
            _CONNECT_TIMEOUT_SECONDS, _kill_marked_processes, (self._marker,),
        )
        limit.daemon = True
        limit.start()
        try:
            await self._start(str(self._native_id), resume=True)
        finally:
            limit.cancel()

    def _on_step(self, step: Any) -> None:
        """Translate one step update (on the client's own loop)."""
        sdk_types = _sdk().types
        if step.depth or step.parent_trajectory_id:
            return  # sub-agent steps (sub-agents are off)
        if self._agent is not None:
            native = self._agent.conversation_id
            if native:
                self._native_id = native
        self._sample_usage()
        if step.type == sdk_types.StepType.TOOL_CALL:
            self._note_exit_code(step)
            return
        if step.source == sdk_types.StepSource.MODEL:
            if step.thinking_delta:
                self._post(ev.ThinkingDelta(text=step.thinking_delta))
            if (
                step.content_delta
                and step.type == sdk_types.StepType.TEXT_RESPONSE
                and step.target == sdk_types.StepTarget.USER
            ):
                self._post(ev.TextDelta(text=step.content_delta))
        elif step.source == sdk_types.StepSource.SYSTEM and step.status == sdk_types.StepStatus.ERROR:
            message = step.error or step.content or "antigravity error"
            self._last_error = message
            # The harness tells the model and goes on; a turn that fails
            # ends with its own error.
            self._post(ev.SystemEvent(
                subtype="antigravity_error", data={"message": message, "will_retry": True},
            ))
        elif step.type == sdk_types.StepType.COMPACTION and step.status == sdk_types.StepStatus.DONE:
            self._post(ev.SystemEvent(subtype="antigravity_status", data={"method": "compacted"}))

    def _note_exit_code(self, step: Any) -> None:
        for call in step.tool_calls or []:
            if str(getattr(call.name, "value", call.name)) != "run_command":
                continue
            args = call.args or {}
            code = args.get("exit_code")
            command = args.get("command_line")
            if isinstance(code, int) and isinstance(command, str):
                self._exit_codes[command] = code

    def _sample_usage(self) -> None:
        """Count the model calls since the last look at the cumulative usage.

        Each increase is one or more model calls; the prompt of the latest
        is the context size for the context bar.
        """
        if self._agent is None:
            return
        try:
            now = pricing.usage_counts(self._agent.conversation.total_usage)
        except Exception:  # noqa: BLE001 - usage is telemetry
            return
        delta = pricing.usage_delta(self._usage_seen, now)
        if any(delta.values()):
            self._model_calls += 1
            if delta.get("prompt_token_count"):
                self._context_tokens = delta["prompt_token_count"]
            self._usage_seen = now
            usage = pricing.normalize(pricing.usage_delta(self._usage_before, now))
            self._live_cost = pricing.turn_cost(self.model, usage, self._backend.ag.pricing) or 0.0

    def live_turn_cost(self) -> float:
        """USD cost of the open turn's usage so far; 0.0 between turns and
        for a model without a price."""
        return self._live_cost

    def _turn_completed(self, status: ev.TurnStatus, error: str | None) -> ev.TurnCompleted:
        # Before the event is posted, so a finished turn is never counted
        # both here and in its recorded cost.
        self._live_cost = 0.0
        delta = pricing.usage_delta(self._usage_before, self._usage_seen)
        usage = pricing.normalize(delta)
        cost = pricing.turn_cost(self.model, usage, self._backend.ag.pricing)
        if status == "failed" and not error:
            error = self._last_error or "turn failed"
        return ev.TurnCompleted(
            native_session_id=self._native_id,
            native_turn_id=None,
            model=self.model,
            usage=usage,
            total_cost_usd=cost,
            cost_basis="api_billed" if cost is not None else "unknown",
            duration_ms=int((time.monotonic() - self._turn_started) * 1000),
            num_turns=max(1, self._model_calls),
            context_tokens=self._context_tokens,
            status=status,
            error=error,
        )

    # -- tool hooks (on the client's own loop) ---------------------------- #

    async def _pre_tool(self, call: Any) -> Any:
        sdk_types = _sdk().types
        try:
            call_id = str(call.id or call.step_id or f"antigravity-{uuid.uuid4().hex[:12]}")
            name, tool_input = tools.nerve_tool(call.name, call.server_name, call.args)
            self._post(ev.ToolUse(tool_use_id=call_id, name=name, input=tool_input))
            from nerve.agent.backends.claude import lockdown_denial  # noqa: PLC0415

            denial = lockdown_denial(name, tool_input)
            if not self._spec.mcp.allows_tool(name):
                # Not offered to the model either: this is a second lock.
                denial = "This session runs without this tool."
            written = tools.written_path(call.name, call.server_name, call.args)
            if not denial and written:
                denial = lockdown_denial("Write", {"file_path": written})
            if denial:
                logger.info(
                    "Session %s: denying %s (%s)",
                    self._spec.session_id, name,
                    tool_input.get("file_path") or written or denial,
                )
                self._post(ev.ToolResult(tool_use_id=call_id, content=denial, is_error=True))
                return sdk_types.HookResult(allow=False, message=denial)
            if name in ("Write", "Edit") and tool_input.get("file_path"):
                await call_in_loop(self._main_loop, self._snapshot(str(tool_input["file_path"])))
            with self._calls_lock:
                self._open_calls[call_id] = (name, tool_input, time.monotonic())
        except Exception as e:  # noqa: BLE001 - a broken hook must not stop the turn
            logger.warning("antigravity pre-tool hook failed: %s", e)
            # A limited session refuses what it could not check: the call
            # may be one that its limit keeps from it.
            if self._spec.mcp:
                return sdk_types.HookResult(
                    allow=False, message="The tool could not be checked. It did not run.",
                )
        return sdk_types.HookResult(allow=True)

    async def _snapshot(self, path: str) -> None:
        """Save the file before a write, for the diff panel (on Nerve's loop)."""
        spec = self._spec
        if spec.snapshot is None:
            return
        hub = spec.interactive
        if hub is not None and not hub.mark_snapshotted(path):
            return
        from nerve.agent.interactive import _read_file_safe  # noqa: PLC0415

        try:
            await spec.snapshot(spec.session_id, path, _read_file_safe(path))
        except Exception as e:  # noqa: BLE001
            logger.warning("Snapshot failed for %s: %s", path, e)

    def _take_call(self, call_id: str | None) -> tuple[str, dict[str, Any]] | None:
        if not call_id:
            return None
        with self._calls_lock:
            entry = self._open_calls.pop(call_id, None)
        return (entry[0], entry[1]) if entry else None

    async def _post_tool(self, result: Any) -> None:
        call_id = str(result.id or result.step_id or "")
        entry = self._take_call(call_id)
        if entry is None:
            return  # denied in the pre-tool hook, or reported already
        name, tool_input = entry
        text = tools.result_text(result.result)
        is_error = bool(result.error)
        if is_error:
            text = text or str(result.error)
        if name == "Bash":
            code = await self._exit_code(str(tool_input.get("command") or ""))
            if isinstance(code, int) and code != 0:
                is_error = True
                text = (text.rstrip("\n") + "\n" if text else "") + f"(exit code {code})"
        self._post(ev.ToolResult(
            tool_use_id=call_id, content=text.rstrip("\n") or "(no output)", is_error=is_error,
        ))

    async def _exit_code(self, command: str) -> int | None:
        """The exit code of *command* from its run_command step. The hook and
        the step reader run on the same loop, so the wait lets the reader
        take a step that is already queued."""
        deadline = time.monotonic() + _EXIT_CODE_WAIT_SECONDS
        while command not in self._exit_codes and time.monotonic() < deadline:
            await asyncio.sleep(0.01)
        return self._exit_codes.get(command)

    def _tool_error(self, error: Any) -> None:
        call_id = str(getattr(error, "call_id", None) or getattr(error, "step_id", None) or "")
        if self._take_call(call_id) is None:
            return
        self._post(ev.ToolResult(
            tool_use_id=call_id, content=str(error) or "tool failed", is_error=True,
        ))

    def _close_open_calls(self, status: ev.TurnStatus) -> None:
        """Every tool call of a turn gets a result, also when the turn ends
        before the call does."""
        with self._calls_lock:
            open_calls = list(self._open_calls)
            self._open_calls.clear()
        note = "(interrupted)" if status == "interrupted" else "(no result: the turn ended)"
        for call_id in open_calls:
            self._post(ev.ToolResult(tool_use_id=call_id, content=note, is_error=True))

    def _tools_running(self, now: float) -> bool:
        """Whether a tool call runs and is within ``tool_timeout_sec``."""
        limit = float(self._backend.ag.tool_timeout_sec)
        with self._calls_lock:
            return any(now - started < limit for _, _, started in self._open_calls.values())

    def _post(self, item: Any) -> None:
        """Hand an event (or an exception) to Nerve's loop."""
        loop, queue = self._main_loop, self._events
        if loop is None or queue is None or loop.is_closed():
            return
        loop.call_soon_threadsafe(queue.put_nowait, item)

    async def receive_turn(self) -> AsyncIterator[ev.AgentEvent]:
        """Yield events until this turn's ``TurnCompleted``.

        A silent harness raises ``asyncio.TimeoutError`` after the idle
        timeout, unless a tool call runs (a long command, or a Nerve tool
        that waits for the person) or the session waits for the person.
        """
        assert self._events is not None
        ag = self._backend.ag
        idle_timeout = float(ag.turn_idle_timeout_seconds) or self._spec.idle_timeout
        yield ev.ModelObserved(model=self.model)
        deferred = False
        while True:
            try:
                if idle_timeout and idle_timeout > 0:
                    item = await asyncio.wait_for(self._events.get(), timeout=idle_timeout)
                else:
                    item = await self._events.get()
            except asyncio.TimeoutError:
                if self._tools_running(time.monotonic()):
                    continue
                if defer_idle_timeout(self._spec.interactive, self._spec.session_id, logged=deferred):
                    deferred = True
                    continue
                logger.warning(
                    "antigravity idle timeout (%ds) for session %s; treating the harness as hung",
                    idle_timeout, self._spec.session_id,
                )
                raise
            deferred = False
            if isinstance(item, BaseException):
                raise item
            yield item
            if isinstance(item, ev.TurnCompleted):
                return

    def _content(self, turn: TurnInput) -> Any:
        """The SDK content of a turn: the text, then images and PDFs."""
        sdk_types = _sdk().types
        parts: list[Any] = []
        notes: list[str] = []
        for att in (turn.images or []) + (turn.documents or []):
            if att.get("type") == "text_file":
                notes.append(
                    f"--- Attached: {att.get('filename', 'file')} ---\n{att.get('content', '')}"
                )
                continue
            media_type = str(att.get("media_type") or "").lower()
            try:
                raw, media_type = self._attachment_bytes(att, media_type)
                if media_type.startswith("image/"):
                    if att.get("data"):
                        problem = validate_image_data(str(att["data"]), media_type)
                        if problem:
                            notes.append(f"[Image skipped: {problem}]")
                            continue
                    parts.append(sdk_types.Image(data=raw, mime_type=media_type))
                else:
                    parts.append(sdk_types.Document(data=raw, mime_type=media_type))
            except (OSError, ValueError) as e:
                logger.warning(
                    "Skipping an attachment for session %s: %s", self._spec.session_id[:8], e,
                )
                notes.append(f"[An attachment ({media_type or 'unknown type'}) was skipped: {e}]")
        text = "\n\n".join(filter(None, [turn.text or ""] + notes))
        if not parts:
            return text
        return [text or " ", *parts]

    @staticmethod
    def _attachment_bytes(att: dict[str, Any], media_type: str) -> tuple[bytes, str]:
        if att.get("data"):
            return base64.b64decode(str(att["data"]), validate=False), media_type
        path = att.get("path")
        if not path:
            raise ValueError("the attachment has no data")
        file = Path(str(path))
        if file.stat().st_size > _MAX_ATTACHMENT_BYTES:
            raise ValueError("the file is larger than 20 MB")
        guessed = media_type or (mimetypes.guess_type(file.name)[0] or "")
        return file.read_bytes(), guessed.lower()

    # -- lifecycle -------------------------------------------------------- #

    async def interrupt(self, *, cancel_queued: bool = False) -> None:
        # ``cancel_queued`` is ignored: the harness queues nothing between turns.
        if self._thread is None or not self._thread.is_alive():
            return
        if self._agent is None and not self._restarting:
            return
        try:
            await self._thread.run(self._cancel(), timeout=_REQUEST_TIMEOUT_SECONDS)
        except Exception as e:  # noqa: BLE001
            logger.debug("antigravity interrupt failed: %s", e)

    async def _cancel(self) -> None:
        self._interrupted = True
        task = self._turn_task
        if task is None or task.done() or self._agent is None:
            return
        await self._agent.conversation.cancel()

    async def disconnect(self) -> None:
        thread = self._thread
        if thread is None:
            return
        stopped = False
        if thread.is_alive():
            try:
                await thread.run(self._stop(), timeout=_DISCONNECT_TIMEOUT_SECONDS)
                stopped = True
            except Exception as e:  # noqa: BLE001
                logger.warning(
                    "antigravity teardown of session %s: %s", self._spec.session_id, e,
                )
        if not stopped:
            # The teardown did not finish: stop what it left running.
            await self._reap()
        await thread.close()
        self._dead = True

    async def _reap(self) -> None:
        """Kill this client's harness and its commands (failure paths only)."""
        try:
            killed = await asyncio.to_thread(_kill_marked_processes, self._marker)
        except Exception as e:  # noqa: BLE001 - best effort
            logger.warning("antigravity: could not stop a stray harness: %s", e)
            return
        if killed:
            logger.warning(
                "antigravity: stopped %d process(es) of session %s that a failed "
                "start or teardown left running", killed, self._spec.session_id,
            )

    async def _stop(self) -> None:
        task, self._turn_task = self._turn_task, None
        if task is not None and not task.done():
            task.cancel()
            try:
                await task
            except BaseException:  # noqa: BLE001
                pass
        agent, self._agent = self._agent, None
        if agent is not None:
            await agent.__aexit__(None, None, None)

    async def _close_agent(self) -> None:
        """Stop the harness in the middle of a turn (on the client's own loop)."""
        agent, self._agent = self._agent, None
        if agent is None:
            return
        try:
            await agent.__aexit__(None, None, None)
        except Exception as e:  # noqa: BLE001
            logger.warning("antigravity teardown of session %s: %s", self._spec.session_id, e)
            await self._reap()

    def is_alive(self) -> bool:
        if self._dead or self._agent is None or self._thread is None:
            return False
        if not self._thread.is_alive():
            return False
        process = _harness_process(self._agent)
        return process is None or process.poll() is None

    async def stop_task(self, task_id: str) -> None:
        raise BackendError("stop_task unsupported")

    @property
    def supports_task_stop(self) -> bool:
        return False

    @property
    def interrupt_spares_background(self) -> bool:
        return False

    # -- idle stream: not supported --------------------------------------- #

    def try_receive_idle_events(self) -> list[ev.AgentEvent] | None:
        return None

    async def receive_idle_events(self, timeout: float | None) -> list[ev.AgentEvent] | None:
        return None

    def buffer_used(self) -> int:
        return 0


def _harness_process(agent: Any) -> Any:
    """The harness ``Popen`` of an SDK agent, or ``None`` when the SDK does
    not expose it (the attribute is private; only used for liveness)."""
    try:
        return agent.conversation.connection._process  # noqa: SLF001
    except Exception:  # noqa: BLE001
        return None

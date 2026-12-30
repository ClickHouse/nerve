"""Side questions on Codex: a question about the conversation, outside of it.

Codex has no such request. The question runs as a turn on an ephemeral fork
of the chat's thread, which Codex keeps in memory only: the thread of the
chat does not change, and its running turn goes on.

The model must not act, so its turn has no tools. Codex configures MCP servers
per process and gives them to every thread, so the fork has a process of its
own, started without any, and checks that before it asks.
"""

from __future__ import annotations

from dataclasses import replace
from typing import Any

from nerve import notes
from nerve.agent.backends import events as ev
from nerve.agent.backends.base import BackendError, SessionSpec, SideAnswer, TurnInput
from nerve.agent.backends.codex.appserver import CodexAppServerClient
from nerve.agent.backends.codex.backend import (
    _EFFORT_ORDER,
    CodexBackend,
    CodexClient,
    _inherited_env,
    _session_headers,
    clamp_effort,
)

# The first Codex that is known to honour ``environments: []`` (a turn with
# no shell and no file tools).
_MIN_VERSION = (0, 177, 0)

# Everything else that gives the model a tool, or that runs on a new thread.
_NO_TOOLS = [
    "agents.enabled=false",
    'web_search="disabled"',
    *(f"features.{name}=false" for name in (
        "apps", "goals", "hooks", "image_generation", "multi_agent", "multi_agent_v2",
        "plugins", "sleep_tool", "tool_suggest",
    )),
]

# A side question wants a quick answer.
_MAX_EFFORT = "medium"

_PROMPT = """\
This is a side question about the conversation so far. Answer it directly and \
briefly, from what the conversation says. You have no tools here and cannot \
take any action: do not say that you will do something. The conversation goes \
on without this question and its answer, and a task that runs in it is not \
interrupted.
"""


def _prompt(question: str, history: list[tuple[str, str]]) -> str:
    """The text of the turn, below the note that says that Nerve wrote it. It
    does not go through the engine, so the questions are defused here."""
    parts = [_PROMPT]
    if history:
        parts.append("Earlier side questions and your answers:")
        parts += [f"Question: {q}\nAnswer: {a}" for q, a in history]
    parts.append(f"Side question: {question}")
    text = notes.defuse("\n\n".join(parts))
    return f"{notes.written_by_nerve('side question')}\n{text}"


class _SideClient(CodexClient):
    """The process and the thread of one side question."""

    def __init__(self, backend: CodexBackend, spec: SessionSpec):
        super().__init__(backend, spec)
        headers = _session_headers(spec)
        self._transport = CodexAppServerClient(
            bin_path=backend.codex.bin_path,
            cwd=spec.cwd,
            env={
                **_inherited_env(), "CODEX_HOME": backend._home_dir(),
                **backend.endpoint_env(headers),
            },
            server_request_handler=self._handle_server_request,
            config_overrides=[
                *(
                    o for o in backend.build_config_overrides(spec)
                    if not o.startswith("mcp_servers")
                ),
                *_NO_TOOLS,
            ],
        )
        self._turn_params = {"environments": []}

    async def connect(self) -> None:
        spec = self._spec
        await self._transport.start()
        await self._ensure_auth()
        await self._validate_live_model()
        response = await self._transport.request("thread/fork", {
            **self._backend.thread_params(spec),
            "threadId": spec.resume_native_id,
            "ephemeral": True,
            "excludeTurns": True,
            "sandbox": "read-only",
            "approvalPolicy": "never",
        })
        thread = response.get("thread") if isinstance(response, dict) else None
        if (
            not isinstance(thread, dict) or not thread.get("id")
            or thread.get("ephemeral") is not True
        ):
            raise BackendError("Codex did not make an ephemeral fork of the conversation")
        self._thread_id = str(thread["id"])
        status = await self._transport.request(
            "mcpServerStatus/list", {"threadId": self._thread_id},
        )
        servers = status.get("data") if isinstance(status, dict) else None
        if servers != []:
            raise BackendError("Codex has MCP servers of its own configuration")

    async def _handle_server_request(self, method: str, params: dict) -> dict:
        """Nothing is granted and nobody is asked."""
        raise BackendError(f"{method} is not available in a side question")


async def ask(
    backend: CodexBackend, spec: SessionSpec, thread_id: str,
    question: str, history: list[tuple[str, str]],
) -> SideAnswer:
    """The answer to ``question`` from a fork of the thread ``thread_id``."""
    await backend._check_cli_version()
    if (backend._cli_version or (0,)) < _MIN_VERSION:
        needed = ".".join(str(n) for n in _MIN_VERSION)
        raise BackendError(f"side questions need codex-cli {needed} or newer")
    effort = clamp_effort(spec.effort, _EFFORT_ORDER[:_EFFORT_ORDER.index(_MAX_EFFORT) + 1])
    # Not the chat's Persistent mode, in which a turn stays open for hours.
    extra: dict[str, Any] = {k: v for k, v in spec.extra.items() if k != "persistent"}
    client = _SideClient(backend, replace(
        spec, resume_native_id=thread_id, effort=effort, interactive=None, extra=extra,
    ))
    try:
        await client.connect()
        await client.start_turn(TurnInput(text=_prompt(question, history)))
        text = ""
        async for event in client.receive_turn():
            if isinstance(event, ev.TextDelta):
                text += event.text
            elif isinstance(event, ev.TurnCompleted):
                error = None
                if event.status != "completed":
                    error = event.error or f"the turn was {event.status}"
                return SideAnswer(text.strip(), usage=event, error=error)
        raise BackendError("Codex ended without an answer")
    finally:
        await client.disconnect()

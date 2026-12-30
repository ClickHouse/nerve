"""A Claude CLI transport that declares host-only ``initialize`` flags.

The CLI decides at its first ``initialize`` control request whether an
interrupt spares background agents (``perTaskStopAffordance``) and whether it
writes a one-line progress summary per running agent
(``agentProgressSummaries``). The Python SDK has no option for either, so
:class:`NerveCLITransport` adds them to that one frame on its way to the
CLI's stdin. Every other frame passes through byte for byte.

Private SDK seams, pinned by ``tests/test_claude_transport.py``:

* ``SubprocessCLITransport`` (the SDK's default transport) is subclassed;
  ``ClaudeSDKClient(transport=...)`` uses a custom transport as-is.
* The initialize request is written as one
  ``transport.write(json.dumps(control_request) + "\\n")`` call
  (``Query._send_control_request``), so the frame is one JSON line that
  contains the ``"control_request"`` and ``"initialize"`` substrings.
* ``configure_can_use_tool`` (``claude_agent_sdk._internal.permissions``;
  ``claude_agent_sdk.types._configure_can_use_tool`` before SDK 0.2.201)
  builds the options copy the transport needs
  (``permission_prompt_tool_name="stdio"`` stays on the command line).

When a seam moves, nothing is patched: :attr:`NerveCLITransport.init_patched`
stays False, ``ClaudeClient.interrupt_spares_background`` reports False, and
Stop asks before it would end background agents instead of killing them.

Two more seams, for a launcher that starts the CLI (``agent.cli_launcher``),
pinned by ``tests/test_cli_launcher.py``:

* ``_find_cli`` is the search the SDK runs when it is given no ``cli_path``
  (its bundled CLI first); :func:`default_cli_path` asks it.
* ``_build_command`` makes the command line and compares ``_cli_path`` with
  the bundled CLI to choose some of the flags.
"""

from __future__ import annotations

import functools
import json
import logging
from typing import Any, AsyncIterator

from claude_agent_sdk import ClaudeAgentOptions
from claude_agent_sdk._internal.transport.subprocess_cli import SubprocessCLITransport

logger = logging.getLogger(__name__)


@functools.lru_cache(maxsize=1)
def default_cli_path() -> str:
    """The CLI the SDK starts when it is given no ``cli_path``.

    A launcher (``agent.cli_launcher``) takes the CLI's place on the command
    line, so Nerve names the CLI for it; asking the SDK's own search keeps
    that the CLI a start without a launcher would have run. Raises the SDK's
    ``CLINotFoundError`` when there is none, as that start would. The answer
    does not change while the process runs.
    """
    transport = SubprocessCLITransport(prompt="", options=ClaudeAgentOptions())
    return transport._find_cli()


async def _never_yields() -> AsyncIterator[dict[str, Any]]:
    """An empty prompt stream (the SDK's own ``_empty_stream``): streaming
    mode never reads it for the command line, and turns go through
    ``ClaudeSDKClient.query``."""
    return
    yield {}  # pragma: no cover - makes this an async generator


class NerveCLITransport(SubprocessCLITransport):
    """Adds host-only initialize flags the Python SDK cannot express
    (perTaskStopAffordance, agentProgressSummaries). Patches only the first
    initialize control_request; every other frame passes through byte for
    byte.

    *launched_cli*: ``options.cli_path`` is a launcher (``agent.cli_launcher``)
    and this is the CLI it becomes."""

    def __init__(
        self, prompt: Any, options: Any, *, init_extras: dict[str, Any],
        launched_cli: str | None = None,
    ):
        super().__init__(prompt=prompt, options=options)
        self.init_extras = dict(init_extras)
        self.init_patched = False
        self._launched_cli = launched_cli

    def _build_command(self) -> list[str]:
        """The SDK's command line, with a launcher in the place of its CLI.

        The launcher gets the arguments the CLI would have got. The SDK gives
        some of them only to the CLI it ships and knows that CLI by its path
        (``--await-initialize``: a resumed CLI reads the hooks before it runs
        a deferred tool call again), so the line is built with the CLI's path.
        """
        if not self._launched_cli:
            return super()._build_command()
        launcher, self._cli_path = self._cli_path, self._launched_cli
        try:
            return [launcher, *super()._build_command()[1:]]
        finally:
            self._cli_path = launcher

    async def write(self, data: str) -> None:
        if (
            not self.init_patched
            and isinstance(data, str)
            and '"control_request"' in data
            and '"initialize"' in data
        ):
            try:
                msg = json.loads(data)
                req = msg.get("request") if isinstance(msg, dict) else None
                if (
                    isinstance(msg, dict)
                    and msg.get("type") == "control_request"
                    and isinstance(req, dict)
                    and req.get("subtype") == "initialize"
                ):
                    for key, value in self.init_extras.items():
                        req.setdefault(key, value)
                    data = json.dumps(msg) + "\n"
                    self.init_patched = True
                    logger.info(
                        "claude transport: initialize patched with %s",
                        sorted(self.init_extras),
                    )
            except (ValueError, TypeError):
                logger.warning(
                    "claude transport: initialize frame not parseable; sent unpatched",
                )
        await super().write(data)

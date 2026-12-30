"""Which HTTP MCP servers answer, for a session whose servers did not all load.

The harness names one server when several fail, so the client asks each server
itself (see ``AntigravityClient._recover_mcp_load``).
"""

from __future__ import annotations

import asyncio
from typing import Any, Iterable

from nerve.mcp_gateway import TOOL_CALL_PROTOCOL_VERSION

# How long a server has to answer.
_PROBE_TIMEOUT_SECONDS = 5.0

_INITIALIZE = {
    "jsonrpc": "2.0",
    "id": 1,
    "method": "initialize",
    "params": {
        "protocolVersion": TOOL_CALL_PROTOCOL_VERSION,
        "capabilities": {},
        "clientInfo": {"name": "nerve", "version": "1"},
    },
}


async def unanswered(servers: Iterable[Any]) -> dict[str, str]:
    """The servers of *servers* (SDK configurations with a ``url``) that do
    not answer an ``initialize`` request, each with the reason.

    All requests go out at once, as the harness opens its connections: a
    limit on open connections then shows here too.
    """
    import httpx  # noqa: PLC0415 - only for this call

    async def ask(client: httpx.AsyncClient, server: Any) -> str | None:
        headers = {**(server.headers or {}), "Accept": "application/json, text/event-stream"}
        try:
            async with asyncio.timeout(_PROBE_TIMEOUT_SECONDS):
                async with client.stream(
                    "POST", server.url, json=_INITIALIZE, headers=headers,
                ) as response:
                    return f"HTTP {response.status_code}" if response.status_code >= 400 else None
        except TimeoutError:
            return f"no answer in {_PROBE_TIMEOUT_SECONDS:g} s"
        except (httpx.HTTPError, httpx.InvalidURL) as e:
            return f"{type(e).__name__}: {e}"

    servers = list(servers)
    async with httpx.AsyncClient(timeout=None) as client:
        reasons = await asyncio.gather(*(ask(client, server) for server in servers))
    return {server.name: reason for server, reason in zip(servers, reasons) if reason}

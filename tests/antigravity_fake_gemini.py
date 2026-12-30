"""A fake Gemini API for the Antigravity backend tests.

Serves ``POST /v1beta/models/{model}:streamGenerateContent`` (and
``:generateContent``, and ``GET /v1beta/models``) on 127.0.0.1 in a thread.
Every request is kept in ``FakeGemini.requests``. The answer depends on the
text of the last user message:

- ``RUN_CMD <command>``: a ``run_command`` call, then "tool done".
- ``WRITE <path>``: a ``write_to_file`` call that writes ``hello`` there.
- ``CALL_MCP <function>``: a call of that function with ``{"text": "hi"}``.
- ``SLOW``: 40 text chunks, 0.25 s apart.
- ``SLOW_AFTER_TOOL`` on a line of a ``RUN_CMD`` prompt: the answer after the
  tool result streams 10 chunks 0.3 s apart.
- anything else: a thought, then "Hello from fake gemini".
"""

from __future__ import annotations

import asyncio
import json
import socket
import threading
import time
from typing import Any

import uvicorn
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, StreamingResponse
from starlette.routing import Route

MODELS = ["gemini-4-neon", "gemini-4-hydrogen"]


def _usage(prompt: int, out: int, thoughts: int = 0, cached: int = 0) -> dict[str, int]:
    return {
        "promptTokenCount": prompt,
        "candidatesTokenCount": out,
        "thoughtsTokenCount": thoughts,
        "cachedContentTokenCount": cached,
        "totalTokenCount": prompt + out + thoughts,
    }


def _chunk(parts: list[dict[str, Any]], finish: str | None = None, usage: dict | None = None) -> str:
    candidate: dict[str, Any] = {"content": {"role": "model", "parts": parts}, "index": 0}
    if finish:
        candidate["finishReason"] = finish
    body: dict[str, Any] = {"candidates": [candidate], "modelVersion": "fake"}
    if usage:
        body["usageMetadata"] = usage
    return "data: " + json.dumps(body) + "\r\n\r\n"


def _user_text(contents: list[dict[str, Any]]) -> str:
    for content in reversed(contents or []):
        if content.get("role") == "user":
            return " ".join(
                str(p.get("text", "")) for p in content.get("parts", []) if isinstance(p, dict)
            )
    return ""


class FakeGemini:
    def __init__(self) -> None:
        self.requests: list[dict[str, Any]] = []
        self.port = self._free_port()
        self._server: uvicorn.Server | None = None
        self._thread: threading.Thread | None = None

    @staticmethod
    def _free_port() -> int:
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            return sock.getsockname()[1]

    @property
    def base_url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    async def _handle(self, request: Request):
        raw = await request.body()
        body = json.loads(raw or b"{}") if raw else {}
        self.requests.append({
            "method": request.method,
            "path": request.url.path,
            "query": str(request.url.query),
            "headers": dict(request.headers),
            "body": body,
        })
        path = request.url.path
        if request.method == "GET" and path.endswith("/v1beta/models"):
            return JSONResponse({"models": [{"name": f"models/{m}"} for m in MODELS]})
        if ":streamGenerateContent" not in path and ":generateContent" not in path:
            return JSONResponse({"error": {"code": 404, "message": path}}, status_code=404)
        contents = body.get("contents") or []
        last_parts = (contents[-1] if contents else {}).get("parts") or []
        text = _user_text(contents)

        async def stream():
            if any("functionResponse" in p for p in last_parts):
                if any(
                    "SLOW_AFTER_TOOL" in str(p.get("text", ""))
                    for c in contents if c.get("role") == "user"
                    for p in c.get("parts", []) if isinstance(p, dict)
                ):
                    for i in range(10):
                        yield _chunk([{"text": f"after{i} "}])
                        await asyncio.sleep(0.3)
                yield _chunk([{"text": "tool done"}], "STOP", _usage(200, 3, 0, 50))
                return
            if text.strip().startswith("RUN_CMD") or "\nRUN_CMD" in text or "RUN_CMD " in text:
                command = text.split("RUN_CMD", 1)[1].split("\n")[0].strip() or "echo hi"
                yield _chunk([{"text": "Running it. "}])
                yield _chunk(
                    [{"functionCall": {"name": "run_command", "args": {
                        "CommandLine": command, "Cwd": "/tmp", "toolSummary": "Run the command",
                    }}}],
                    "STOP", _usage(150, 20),
                )
                return
            if "CALL_MCP " in text:
                function = text.split("CALL_MCP ", 1)[1].split()[0]
                yield _chunk(
                    [{"functionCall": {"name": function, "args": {"text": "hi"}}}],
                    "STOP", _usage(150, 20),
                )
                return
            if "WRITE " in text:
                target = text.split("WRITE ", 1)[1].split("\n")[0].strip()
                yield _chunk(
                    [{"functionCall": {"name": "write_to_file", "args": {
                        "TargetFile": target, "CodeContent": "hello", "Overwrite": True,
                        "Description": "a test file",
                    }}}],
                    "STOP", _usage(150, 20),
                )
                return
            if "SLOW" in text:
                for i in range(40):
                    yield _chunk([{"text": f"chunk{i} "}])
                    await asyncio.sleep(0.25)
                yield _chunk([{"text": "end"}], "STOP", _usage(100, 10))
                return
            yield _chunk([{"text": "Let me think.", "thought": True}])
            yield _chunk([{"text": "Hello "}])
            yield _chunk([{"text": "from fake gemini"}], "STOP", _usage(100, 10, 5, 40))

        if ":streamGenerateContent" in path:
            return StreamingResponse(stream(), media_type="text/event-stream")
        parts: list[dict[str, Any]] = []
        async for chunk in stream():
            parts.extend(json.loads(chunk[6:])["candidates"][0]["content"]["parts"])
        return JSONResponse({
            "candidates": [{"content": {"role": "model", "parts": parts}, "finishReason": "STOP"}],
            "usageMetadata": _usage(100, 10),
        })

    def start(self) -> "FakeGemini":
        app = Starlette(routes=[Route("/{path:path}", self._handle, methods=["GET", "POST"])])
        config = uvicorn.Config(app, host="127.0.0.1", port=self.port, log_level="warning")
        self._server = uvicorn.Server(config)
        self._thread = threading.Thread(target=self._server.run, daemon=True)
        self._thread.start()
        deadline = time.monotonic() + 10
        while not self._server.started:
            if time.monotonic() > deadline:
                raise RuntimeError("fake Gemini server did not start")
            time.sleep(0.02)
        return self

    def stop(self) -> None:
        if self._server is not None:
            self._server.should_exit = True
        if self._thread is not None:
            self._thread.join(timeout=5)

    def model_requests(self) -> list[dict[str, Any]]:
        return [r for r in self.requests if "GenerateContent" in r["path"] or "generateContent" in r["path"]]


class FakeMcp:
    """A Streamable HTTP MCP server with one tool, ``notify``, at ``path``.
    The Authorization header of each request is kept in ``auth``."""

    def __init__(self, path: str = "/mcp/v1/") -> None:
        from mcp.server.mcpserver import MCPServer  # noqa: PLC0415
        from starlette.middleware.base import BaseHTTPMiddleware  # noqa: PLC0415

        self.auth: list[str | None] = []
        self.calls: list[str] = []
        self.port = FakeGemini._free_port()
        server = MCPServer("fake-nerve")

        @server.tool()
        def notify(text: str) -> str:
            """Send a notification."""
            self.calls.append(text)
            return f"sent:{text}"

        outer = self

        class _Auth(BaseHTTPMiddleware):
            async def dispatch(self, request, call_next):
                if request.method == "POST":
                    outer.auth.append(request.headers.get("authorization"))
                return await call_next(request)

        self.app = server.streamable_http_app(streamable_http_path=path)
        self.app.add_middleware(_Auth)
        self._server: uvicorn.Server | None = None
        self._thread: threading.Thread | None = None

    def start(self) -> "FakeMcp":
        config = uvicorn.Config(self.app, host="127.0.0.1", port=self.port, log_level="warning")
        self._server = uvicorn.Server(config)
        self._thread = threading.Thread(target=self._server.run, daemon=True)
        self._thread.start()
        deadline = time.monotonic() + 10
        while not self._server.started:
            if time.monotonic() > deadline:
                raise RuntimeError("fake MCP server did not start")
            time.sleep(0.02)
        return self

    def stop(self) -> None:
        if self._server is not None:
            self._server.should_exit = True
        if self._thread is not None:
            self._thread.join(timeout=5)


class ClosingPort:
    """A TCP port in front of ``target`` that closes the first ``refuse``
    connections without an answer (every one when ``refuse`` is ``None``), as
    an MCP gateway over its connection limit does, and forwards the others."""

    def __init__(self, target: int, refuse: int | None = None) -> None:
        self.target = target
        self.refuse = refuse
        self.refused = 0
        self._listener = socket.create_server(("127.0.0.1", 0), backlog=64)
        self.port = self._listener.getsockname()[1]
        threading.Thread(target=self._serve, daemon=True).start()

    def _serve(self) -> None:
        while True:
            try:
                conn, _ = self._listener.accept()
            except OSError:
                return  # stopped
            if self.refuse is None or self.refused < self.refuse:
                self.refused += 1
                conn.recv(65536)
                conn.close()
                continue
            upstream = socket.create_connection(("127.0.0.1", self.target))
            for source, sink in ((conn, upstream), (upstream, conn)):
                threading.Thread(target=self._pump, args=(source, sink), daemon=True).start()

    @staticmethod
    def _pump(source: socket.socket, sink: socket.socket) -> None:
        try:
            while data := source.recv(65536):
                sink.sendall(data)
        except OSError:
            pass
        for sock in (source, sink):
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def stop(self) -> None:
        self._listener.close()

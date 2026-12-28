"""The Antigravity backend against the real ``localharness`` binary.

The model is a fake Gemini API on 127.0.0.1 (tests/antigravity_fake_gemini.py),
reached through ``antigravity.base_url`` as an inference gateway would be.
Skipped when the optional extra ``antigravity`` is not installed. CI
installs it: ``uv sync --extra test --extra antigravity``.
"""

from __future__ import annotations

import asyncio
import os
import threading
from pathlib import Path
from types import SimpleNamespace

import pytest

pytest.importorskip("google.antigravity")

from nerve.agent.backends import events as ev  # noqa: E402
from nerve.agent.backends.antigravity import AntigravityBackend  # noqa: E402
from nerve.agent.backends.antigravity import backend as backend_mod  # noqa: E402
from nerve.agent.backends.antigravity.backend import (  # noqa: E402
    HARNESS_MARKER_ENV,
    _harness_process,
    _kill_marked_processes,
)
from nerve.agent.backends.base import SessionSpec, TurnInput  # noqa: E402
from nerve.config import NerveConfig  # noqa: E402
from tests.antigravity_fake_gemini import ClosingPort, FakeGemini, FakeMcp  # noqa: E402

MARKER = "SENTINEL-antigravity-system-prompt"


@pytest.fixture(scope="module")
def fake():
    server = FakeGemini().start()
    yield server
    server.stop()


def _backend(
    tmp_path: Path, fake: FakeGemini, *, mcp_port: int | None = None,
) -> AntigravityBackend:
    cfg = NerveConfig.from_dict({
        "workspace": str(tmp_path),
        "antigravity": {"base_url": fake.base_url, "home_dir": str(tmp_path / "ag")},
    })

    async def serving() -> None:
        return None

    return AntigravityBackend(SimpleNamespace(
        config=lambda: cfg,
        gateway_port=lambda: mcp_port,
        mint_session_token=(lambda session_id: f"token-of-{session_id}") if mcp_port else None,
        mcp_serving=serving,
        external_mcp_servers=lambda: [],
        managed_mcp=False,
        library=lambda: None,
    ))


def _spec(tmp_path: Path, **kw) -> SessionSpec:
    work = tmp_path / "work"
    work.mkdir(exist_ok=True)
    base = dict(
        session_id="sess-ag01",
        source="web",
        model="gemini-4-neon",
        effort="high",
        system_prompt=MARKER + " You are a test agent.",
        cwd=str(work),
        idle_timeout=60.0,
    )
    base.update(kw)
    return SessionSpec(**base)


async def _turn(client, text: str) -> list:
    await client.start_turn(TurnInput(text=text))
    out = []
    async for event in client.receive_turn():
        out.append(event)
    return out


def _text(events) -> str:
    return "".join(e.text for e in events if isinstance(e, ev.TextDelta))


@pytest.mark.asyncio
async def test_turn_streams_text_usage_and_cost(tmp_path, fake):
    backend = _backend(tmp_path, fake)
    client = await backend.create_client(_spec(tmp_path))
    try:
        events = await _turn(client, "hello")
        done = events[-1]
        assert isinstance(done, ev.TurnCompleted)
        assert done.status == "completed"
        assert _text(events) == "Hello from fake gemini"
        assert any(isinstance(e, ev.ThinkingDelta) and "think" in e.text for e in events)
        assert done.usage is not None
        # prompt 100 incl. 40 cached; output = 10 candidates + 5 thoughts
        assert (done.usage.input_tokens, done.usage.cache_read_tokens, done.usage.output_tokens) == (60, 40, 15)
        assert done.total_cost_usd == pytest.approx((60 * 3.0 + 40 * 0.15 + 15 * 15.0) / 1_000_000)
        assert done.cost_basis == "api_billed"
        assert done.native_session_id and client.native_session_id == done.native_session_id
        request = fake.model_requests()[-1]
        assert request["path"] == "/v1beta/models/gemini-4-neon:streamGenerateContent"
        system = " ".join(p.get("text", "") for p in request["body"]["systemInstruction"]["parts"])
        assert system.startswith("<System>\n" + MARKER)
        assert "Antigravity backend" in system
        assert request["body"]["generationConfig"]["thinkingConfig"]["thinkingLevel"] == "high"
        names = {
            fd["name"] for tool in request["body"]["tools"] for fd in tool.get("functionDeclarations", [])
        }
        # The gateway refuses googleSearch, so search_web is off with base_url.
        assert {"run_command", "view_file", "write_to_file", "replace_file_content", "read_url_content"} <= names
        assert not names & {"search_web", "invoke_subagent", "run_workflow", "schedule", "send_message"}
        # The system prompt is not on the harness's command line.
        process = _harness_process(client._agent)
        cmdline = Path(f"/proc/{process.pid}/cmdline").read_bytes()
        assert MARKER.encode() not in cmdline
        assert cmdline.rstrip(b"\0").count(b"\0") == 0  # the binary path only
    finally:
        await client.disconnect()
    assert not client.is_alive()


@pytest.mark.asyncio
async def test_model_requests_carry_the_inference_headers(tmp_path, fake, monkeypatch):
    """External mode: every model request names the session's principal,
    trigger and origin, as the Claude and Codex backends' requests do."""
    import nerve.inference_principal as principal_mod

    monkeypatch.setattr(principal_mod, "_is_external_mode", lambda: True)
    principal = "00000000-0000-4000-8000-000000000001"
    client = await _backend(tmp_path, fake).create_client(_spec(
        tmp_path,
        inference_principal=principal,
        inference_trigger="cron",
        inference_origin="cron=inbox-sweep",
    ))
    try:
        # Nerve chose the conversation's id: it is known before any request.
        native = client.native_session_id
        assert native and len(native) == 32
        before = len(fake.model_requests())
        await _turn(client, "RUN_CMD echo hi")
        requests = fake.model_requests()[before:]
        # The turn's first model call and the one after the tool result.
        assert len(requests) == 2
        assert client.native_session_id == native
        for request in requests:
            headers = request["headers"]
            assert headers["session-id"] == native
            assert headers["x-nerve-inference-principal"] == principal
            assert headers["x-nerve-inference-trigger"] == "cron"
            assert headers["x-nerve-inference-origin"] == "cron=inbox-sweep"
            # The placeholder key: a proxy in front of the endpoint replaces it.
            assert headers["x-goog-api-key"] == "nerve-endpoint"
    finally:
        await client.disconnect()


@pytest.mark.asyncio
async def test_command_tool_use_and_result(tmp_path, fake):
    client = await _backend(tmp_path, fake).create_client(_spec(tmp_path))
    try:
        events = await _turn(client, "RUN_CMD echo nerve-ok")
        uses = [e for e in events if isinstance(e, ev.ToolUse)]
        results = [e for e in events if isinstance(e, ev.ToolResult)]
        assert [u.name for u in uses] == ["Bash"]
        assert uses[0].input["command"] == "echo nerve-ok"
        assert [r.tool_use_id for r in results] == [uses[0].tool_use_id]
        assert "nerve-ok" in results[0].content and not results[0].is_error
        order = [type(e).__name__ for e in events if not isinstance(e, ev.ModelObserved)]
        assert order.index("ToolUse") < order.index("ToolResult")
        assert _text(events).endswith("tool done")
        assert order[order.index("ToolResult") + 1] == "TextDelta"
        assert events[-1].status == "completed"
        failing = await _turn(client, "RUN_CMD sh -c 'echo bad; exit 3'")
        result = next(e for e in failing if isinstance(e, ev.ToolResult))
        assert result.is_error and "(exit code 3)" in result.content
    finally:
        await client.disconnect()


@pytest.mark.asyncio
async def test_live_turn_cost_is_visible_mid_turn(tmp_path, fake):
    client = await _backend(tmp_path, fake).create_client(_spec(tmp_path, source="workflow"))
    try:
        await client.start_turn(TurnInput(text="RUN_CMD echo hi\nSLOW_AFTER_TOOL"))
        mid = None
        events = []
        async for event in client.receive_turn():
            events.append(event)
            if mid is None and isinstance(event, ev.TextDelta) and event.text.startswith("after"):
                # The second model call is still streaming; the first one is priced.
                mid = client.live_turn_cost()
        done = events[-1]
        assert isinstance(done, ev.TurnCompleted) and done.status == "completed"
        assert mid is not None
        assert 0 < mid < done.total_cost_usd
        assert client.live_turn_cost() == 0.0
    finally:
        await client.disconnect()


@pytest.mark.asyncio
async def test_nerve_tools_over_mcp_with_session_token(tmp_path, fake):
    mcp = FakeMcp().start()
    try:
        client = await _backend(tmp_path, fake, mcp_port=mcp.port).create_client(_spec(tmp_path))
        try:
            events = await _turn(client, "CALL_MCP mcp_nerve_notify")
            declared = {
                fd["name"]
                for tool in fake.model_requests()[-2]["body"]["tools"]
                for fd in tool.get("functionDeclarations", [])
            }
            # Eager MCP tools: a normal function, not call_mcp_tool.
            assert "mcp_nerve_notify" in declared and "call_mcp_tool" not in declared
            use = next(e for e in events if isinstance(e, ev.ToolUse))
            result = next(e for e in events if isinstance(e, ev.ToolResult))
            assert use.name == "mcp__nerve__notify" and use.input == {"text": "hi"}
            assert result.tool_use_id == use.tool_use_id
            assert "sent:hi" in result.content and not result.is_error
            assert mcp.calls == ["hi"]
            assert mcp.auth and set(mcp.auth) == {"Bearer token-of-sess-ag01"}
        finally:
            await client.disconnect()
    finally:
        mcp.stop()


@pytest.mark.asyncio
async def test_write_outside_cwd_is_allowed_and_snapshotted(tmp_path, fake):
    target = tmp_path / "elsewhere" / "out.txt"
    target.parent.mkdir()
    target.write_text("before")
    snapshots = []

    async def snapshot(session_id, path, content):
        snapshots.append((session_id, path, content))

    client = await _backend(tmp_path, fake).create_client(_spec(tmp_path, snapshot=snapshot))
    try:
        events = await _turn(client, f"WRITE {target}")
        use = next(e for e in events if isinstance(e, ev.ToolUse))
        assert use.name == "Write" and use.input["file_path"] == str(target)
        assert snapshots == [("sess-ag01", str(target), "before")]
        assert target.read_text() == "hello"
    finally:
        await client.disconnect()


@pytest.mark.asyncio
async def test_interrupt_then_next_turn(tmp_path, fake):
    client = await _backend(tmp_path, fake).create_client(_spec(tmp_path))
    try:
        await client.start_turn(TurnInput(text="SLOW"))
        events = []
        async for event in client.receive_turn():
            events.append(event)
            if isinstance(event, ev.TextDelta) and len(events) == 3:
                await client.interrupt()
        assert events[-1].status == "interrupted"
        assert len([e for e in events if isinstance(e, ev.TextDelta)]) < 40
        after = await _turn(client, "hello")
        assert after[-1].status == "completed"
        assert _text(after) == "Hello from fake gemini"
    finally:
        await client.disconnect()


@pytest.mark.asyncio
async def test_resume_and_resume_miss(tmp_path, fake):
    backend = _backend(tmp_path, fake)
    first = await backend.create_client(_spec(tmp_path))
    try:
        await _turn(first, "hello")
        native = first.native_session_id
    finally:
        await first.disconnect()
    assert backend.validate_resume_target(native, "")
    resumed = await backend.create_client(_spec(tmp_path, resume_native_id=native))
    try:
        assert resumed.native_session_id == native and not resumed.resume_dropped
        events = await _turn(resumed, "hello again")
        assert events[-1].native_session_id == native
        assert fake.model_requests()[-1]["headers"]["session-id"] == native
        # The cumulative usage of the first turn is not counted again.
        assert events[-1].usage.input_tokens == 60
        contents = fake.model_requests()[-1]["body"]["contents"]
        assert any("hello" in str(c) and "again" not in str(c) for c in contents)
    finally:
        await resumed.disconnect()
    missing = await backend.create_client(_spec(tmp_path, resume_native_id="0" * 32))
    try:
        assert missing.resume_dropped
        assert missing.native_session_id not in (None, "0" * 32)
        done = (await _turn(missing, "hello"))[-1]
        assert done.status == "completed" and done.native_session_id == missing.native_session_id
    finally:
        await missing.disconnect()


@pytest.mark.asyncio
async def test_the_harness_and_its_commands_carry_the_marker(tmp_path, fake):
    """The marker finds a harness that a failed start or teardown leaves behind."""
    client = await _backend(tmp_path, fake).create_client(_spec(tmp_path))
    try:
        events = await _turn(client, f"RUN_CMD printenv {HARNESS_MARKER_ENV}")
        result = next(e for e in events if isinstance(e, ev.ToolResult))
        assert client._marker in result.content
        process = _harness_process(client._agent)
        environ = Path(f"/proc/{process.pid}/environ").read_bytes().split(b"\0")
        assert f"{HARNESS_MARKER_ENV}={client._marker}".encode() in environ
        assert _kill_marked_processes(client._marker) >= 1
        process.wait(timeout=10)
        assert not client.is_alive()
    finally:
        await client.disconnect()


@pytest.mark.asyncio
async def test_preflight_lists_endpoint_models(tmp_path, fake):
    result = await _backend(tmp_path, fake).preflight(force=True)
    assert result["available"] is True
    assert result["endpoint"] == "endpoint"
    assert result["catalog_models"] == sorted(["gemini-4-neon", "gemini-4-hydrogen"])
    # The configured menu, narrowed to what the endpoint lists.
    assert result["models"] == ["gemini-4-neon", "gemini-4-hydrogen"]


@pytest.mark.asyncio
async def test_conversation_dirs_are_private(tmp_path, fake):
    backend = _backend(tmp_path, fake)
    client = await backend.create_client(_spec(tmp_path))
    try:
        await _turn(client, "hello")
    finally:
        await client.disconnect()
    for path in (backend.save_dir(), backend.app_data_dir("sess-ag01")):
        assert os.stat(path).st_mode & 0o777 == 0o700


# ------------------------------------------------------------------ #
#  An MCP server that does not load                                    #
# ------------------------------------------------------------------ #


@pytest.fixture
def mcp():
    server = FakeMcp().start()
    yield server
    server.stop()


@pytest.fixture
def closing_port(mcp):
    """Makes ports in front of *mcp* that close connections with no answer."""
    ports: list[ClosingPort] = []

    def make(refuse: int | None = None) -> ClosingPort:
        ports.append(ClosingPort(mcp.port, refuse))
        return ports[-1]

    yield make
    for port in ports:
        port.stop()


@pytest.fixture
def quick_restart(monkeypatch):
    monkeypatch.setattr(backend_mod, "_MCP_RESTART_DELAY_SECONDS", 0.01)


def _with_servers(backend: AntigravityBackend, **ports: int) -> AntigravityBackend:
    servers = [
        SimpleNamespace(name=name, url=f"http://127.0.0.1:{port}/mcp/v1/", headers={}, enabled=True)
        for name, port in ports.items()
    ]
    backend._deps.external_mcp_servers = lambda: servers
    return backend


def _skipped(events) -> list[set[str]]:
    return [
        set(e.data["servers"]) for e in events
        if isinstance(e, ev.SystemEvent) and e.data.get("method") == "mcp_servers_skipped"
    ]


def _mcp_tools(request) -> set[str]:
    return {
        fd["name"] for tool in request["body"]["tools"]
        for fd in tool.get("functionDeclarations", []) if fd["name"].startswith("mcp_")
    }


def _user_messages(request) -> list[str]:
    return [
        " ".join(p.get("text", "") for p in c["parts"])
        for c in request["body"]["contents"] if c["role"] == "user"
    ]


@pytest.mark.asyncio
async def test_a_turn_goes_on_without_the_mcp_servers_that_do_not_load(
    tmp_path, fake, mcp, closing_port, quick_restart,
):
    backend = _with_servers(
        _backend(tmp_path, fake), down_a=closing_port().port, down_b=closing_port().port, up=mcp.port,
    )
    client = await backend.create_client(_spec(tmp_path))
    try:
        native = client.native_session_id
        before = len(fake.model_requests())
        events = await _turn(client, "hello BLUE-7")
        assert events[-1].status == "completed" and events[-1].error is None
        assert _text(events) == "Hello from fake gemini"
        assert events[-1].usage.input_tokens == 60
        # The harness names one server; both are left out in one step.
        assert _skipped(events) == [{"down_a", "down_b"}]
        assert len(fake.model_requests()) == before + 1
        request = fake.model_requests()[-1]
        assert _mcp_tools(request) == {"mcp_up_notify"}
        messages = _user_messages(request)
        assert sum("BLUE-7" in m for m in messages) == 1
        assert "not available: down_a, down_b." in messages[-1]
        assert client.native_session_id == native
        # The time limit of the restart is off: it would kill this harness.
        assert not any(isinstance(t, threading.Timer) for t in threading.enumerate())
        # The next turn uses the same harness.
        after = await _turn(client, "CALL_MCP mcp_up_notify")
        assert after[-1].status == "completed" and mcp.calls == ["hi"]
        assert not _skipped(after)
    finally:
        await client.disconnect()


@pytest.mark.asyncio
async def test_a_short_mcp_outage_costs_no_tools(tmp_path, fake, mcp, closing_port, quick_restart):
    port = closing_port()
    backend = _with_servers(_backend(tmp_path, fake), flaky=port.port)
    client = await backend.create_client(_spec(tmp_path))
    try:
        close_agent = client._close_agent

        async def outage_ends():
            await close_agent()
            port.refuse = 0

        client._close_agent = outage_ends
        events = await _turn(client, "hello")
        assert port.refused and events[-1].status == "completed"
        assert not _skipped(events)
        request = fake.model_requests()[-1]
        assert _mcp_tools(request) == {"mcp_flaky_notify"}
        assert "did not load" not in _user_messages(request)[-1]
    finally:
        await client.disconnect()


@pytest.mark.asyncio
async def test_a_server_that_answers_but_does_not_load_is_left_out(
    tmp_path, fake, mcp, quick_restart, monkeypatch,
):
    """For example a server whose tool list fails, or a stdio server."""
    async def all_answer(servers):
        return {}

    monkeypatch.setattr(backend_mod, "unanswered", all_answer)
    backend = _with_servers(_backend(tmp_path, fake), up=mcp.port)
    backend._deps.external_mcp_servers().append(
        SimpleNamespace(name="broken", command="/nonexistent/mcp", args=[], env={}, enabled=True),
    )
    client = await backend.create_client(_spec(tmp_path))
    try:
        events = await _turn(client, "hello")
        assert events[-1].status == "completed"
        assert _skipped(events) == [{"broken"}]
        assert client._mcp_restarts == 2
        assert _mcp_tools(fake.model_requests()[-1]) == {"mcp_up_notify"}
    finally:
        await client.disconnect()


@pytest.mark.asyncio
async def test_a_resumed_conversation_keeps_its_history_without_a_server(
    tmp_path, fake, mcp, closing_port, quick_restart,
):
    port = closing_port(refuse=0)
    backend = _with_servers(_backend(tmp_path, fake), flaky=port.port)
    first = await backend.create_client(_spec(tmp_path))
    try:
        await _turn(first, "remember RED-3")
        native = first.native_session_id
    finally:
        await first.disconnect()
    port.refuse = None
    client = await backend.create_client(_spec(tmp_path, resume_native_id=native))
    try:
        events = await _turn(client, "hello again")
        assert events[-1].status == "completed" and events[-1].native_session_id == native
        assert events[-1].usage.input_tokens == 60
        messages = _user_messages(fake.model_requests()[-1])
        assert "RED-3" in messages[0] and "hello again" in messages[1]
    finally:
        await client.disconnect()


@pytest.mark.asyncio
async def test_a_turn_fails_without_nerves_own_server(tmp_path, fake, closing_port, quick_restart):
    client = await _backend(tmp_path, fake, mcp_port=closing_port().port).create_client(_spec(tmp_path))
    try:
        events = await _turn(client, "hello")
        assert events[-1].status == "failed"
        assert events[-1].error.startswith("MCP load failed for nerve:")
        assert not _skipped(events) and client._mcp_restarts == 2
        # The next message gets a new client: this harness takes no more turns.
        assert not client.is_alive()
    finally:
        await client.disconnect()
    assert _kill_marked_processes(client._marker) == 0


@pytest.mark.asyncio
async def test_a_restart_that_hangs_fails_the_turn(
    tmp_path, fake, closing_port, quick_restart, monkeypatch,
):
    """The SDK blocks the client's loop until the new harness answers."""
    backend = _with_servers(_backend(tmp_path, fake), down=closing_port().port)
    client = await backend.create_client(_spec(tmp_path, idle_timeout=10.0))
    try:
        silent = tmp_path / "localharness"
        silent.write_text("#!/bin/sh\nexec sleep 60\n")
        silent.chmod(0o755)
        monkeypatch.setenv("ANTIGRAVITY_HARNESS_PATH", str(silent))
        monkeypatch.setattr(backend_mod, "_CONNECT_TIMEOUT_SECONDS", 0.5)
        events = await _turn(client, "hello")
        assert events[-1].status == "failed"
        assert events[-1].error.startswith("MCP load failed for down:")
        assert not client.is_alive()
    finally:
        await client.disconnect()
    assert _kill_marked_processes(client._marker) == 0


@pytest.mark.asyncio
async def test_interrupt_and_disconnect_while_the_harness_restarts(
    tmp_path, fake, closing_port, monkeypatch,
):
    monkeypatch.setattr(backend_mod, "_MCP_RESTART_DELAY_SECONDS", 0.5)
    backend = _with_servers(_backend(tmp_path, fake), down=closing_port().port)

    async def restarting(client):
        await client.start_turn(TurnInput(text="hello"))
        for _ in range(500):
            if client._restarting and client._agent is None:
                return
            await asyncio.sleep(0.01)
        raise AssertionError("the harness did not restart")

    before = len(fake.model_requests())
    client = await backend.create_client(_spec(tmp_path))
    try:
        await restarting(client)
        await client.interrupt()
        events = [event async for event in client.receive_turn()]
        assert events[-1].status == "interrupted"
    finally:
        await client.disconnect()
    client = await backend.create_client(_spec(tmp_path))
    await restarting(client)
    await client.disconnect()
    assert _kill_marked_processes(client._marker) == 0
    assert len(fake.model_requests()) == before


@pytest.mark.asyncio
async def test_a_limited_session_has_no_other_tool(tmp_path, fake):
    """``tools_only``: the model is not offered the other tools, and a call
    that it makes anyway does not run."""
    from nerve.agent.mcp_selection import McpSelection

    mcp = FakeMcp().start()
    target = tmp_path / "written"
    try:
        client = await _backend(tmp_path, fake, mcp_port=mcp.port).create_client(
            _spec(tmp_path, mcp=McpSelection(tools=frozenset({"notify"}))),
        )
        try:
            await _turn(client, "CALL_MCP mcp_nerve_notify")
            declared = {
                fd["name"]
                for tool in fake.model_requests()[-1]["body"]["tools"]
                for fd in tool.get("functionDeclarations", [])
            }
            # The harness adds the two for the resources of the MCP servers; the
            # hook refuses them.
            assert declared - {"list_resources", "read_resource"} == {"mcp_nerve_notify"} and mcp.calls == ["hi"]
            await _turn(client, f"RUN_CMD touch {target}")
            await _turn(client, f"WRITE {target}")
            assert not target.exists()
        finally:
            await client.disconnect()
    finally:
        mcp.stop()


@pytest.mark.asyncio
async def test_the_hook_refuses_what_the_limit_leaves_out(tmp_path, fake, monkeypatch):
    """The second lock, for a harness that calls a tool it was not given."""
    from nerve.agent.backends.antigravity.backend import AntigravityClient
    from nerve.agent.mcp_selection import McpSelection

    def client(selection):
        made = AntigravityClient(_backend(tmp_path, fake), _spec(tmp_path, mcp=selection))
        monkeypatch.setattr(made, "_post", lambda event: None)
        return made

    def call(name, server=None):
        return SimpleNamespace(id="c", step_id=None, name=name, server_name=server, args={})

    limited = client(McpSelection(tools=frozenset({"notify"})))
    assert (await limited._pre_tool(call("notify", "nerve"))).allow
    for refused in (call("run_command"), call("some_new_tool"), call("memorize", "nerve")):
        assert not (await limited._pre_tool(refused)).allow
    monkeypatch.setattr(backend_mod.tools, "nerve_tool", lambda *a: 1 / 0)
    assert not (await limited._pre_tool(call("notify", "nerve"))).allow
    # A limit on the MCP servers alone refuses what the hook could not check too.
    for servers_only in (McpSelection(only=frozenset({"docs"})),
                         McpSelection(exclude=frozenset({"chrome"}))):
        assert not (await client(servers_only)._pre_tool(call("navigate", "chrome"))).allow
    assert (await client(McpSelection())._pre_tool(call("run_command"))).allow

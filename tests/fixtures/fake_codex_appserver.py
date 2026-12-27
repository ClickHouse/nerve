#!/usr/bin/env python3
"""Fake ``codex app-server`` for offline transport/backend tests.

Speaks newline-delimited JSON-RPC 2.0 on stdio, mimicking the surface
nerve's CodexAppServerClient uses (schema shapes from codex-cli 0.153.3,
see tests/fixtures/codex_schema_meta.json). Behavior is selected via the
FAKE_CODEX_MODE env var:

  basic        — one text turn: deltas → tokenUsage → turn/completed
  tools        — command + multi-file fileChange + mcp tool items
  approval     — emits a commandExecution approval REQUEST mid-turn and
                 KEEPS STREAMING deltas while the request is pending
                 (proves the client's reader never blocks on approvals —
                 the exact deadlock the official beta SDK has); completes
                 only after the client answers
  resume_fail  — thread/resume|fork answer with a JSON-RPC error;
                 thread/start succeeds (resume-miss recovery path)
  resume_gone  — thread/read answers, and thread/resume|fork answer that
                 the thread is gone (resume-miss recovery after the read)
  resume_auth_fail — thread/read fails with a non-missing auth error;
                 the client must surface it and never start fresh
  interrupt    — turn runs "forever" until turn/interrupt, then emits
                 turn/completed with status=interrupted
  die_mid_turn — emits one delta then exits(1) mid-turn
  failed_turn  — emits an error notification then turn/completed(failed)
  cyber_refusal — like failed_turn, with the error that Codex's cyber
                 policy gives (codexErrorInfo "cyberPolicy")
  metadata_update_fail — thread/metadata/update answers with a JSON-RPC
                 error; everything else works
  big_line     — mcpToolCall item/completed whose result is ~2 MiB on a
                 single JSONL line (asyncio 64 KiB StreamReader-limit
                 regression: one large MCP response must not kill the
                 transport)
  big_stderr   — writes one ~2.5 MiB stderr line mid-turn, then
                 completes normally (stderr loop must keep draining)
  close_stdout_mid_turn — closes stdout mid-turn but KEEPS RUNNING
                 (reader-death liveness: is_alive() must flip False even
                 though the process is still up)
  resume_usage — after the thread/resume response, sends the restored
                 usage of the thread for an earlier turn; the turn then
                 sends those counts again (a retry) before its one response
  persistent   — model/list adds ``fake-long``, which lists the effort
                 ``persistent`` (0.177). The turn is one of Persistent
                 mode: a progress note, a message of the asynchronous
                 message tool (whole, no deltas), a ``sleep`` item of 0.4 s
                 with nothing sent while it is open, then the final answer

The process also mirrors received config overrides (argv --config k=v)
back in the initialize response under _fake.configOverrides so tests can
assert what nerve sent (mcp_servers wiring etc.).

FAKE_CODEX_ACCESS_PROGRAMS (a JSON object, model id → value) gives the
named model/list entries an ``availableAccessPrograms`` of that value, as
a newer codex-cli does (0.164). Unset, no entry has the key (the 0.153
shape).

FAKE_CODEX_MCP_SERVERS (names, comma-separated) are the MCP servers that
mcpServerStatus/list reports. Unset, there are none.

FAKE_CODEX_SAVED_DAYBREAK (JSON: true, false or null) is what the thread
of a thread/resume or thread/fork answer has saved as ``daybreakEnabled``
(0.164). Unset, the thread has no such key (the 0.153 shape).

FAKE_CODEX_VERSION is the version that ``--version`` reports (0.153.3
when unset).

``debug models --bundled`` prints a small bundled catalog in the shape of
codex-cli 0.172 (``BUNDLED_CATALOG``). With a ``model_catalog_json``
override, model/list adds the entries of that file that it does not list
already, as codex-cli loads such a file in place of its bundled catalog.

Every request is appended to ``$CODEX_HOME/requests.jsonl`` as
``{"method", "params"}``, so tests can assert what nerve sent and what it
did not.
"""

from __future__ import annotations

import json
import os
import sys
import threading
import time

if "--version" in sys.argv:
    print(f"codex-cli {os.environ.get('FAKE_CODEX_VERSION') or '0.153.3'}")
    raise SystemExit(0)


def _levels(*names):
    return [{"effort": n, "description": n} for n in names]


BUNDLED_CATALOG = [
    {"slug": "gpt-5.6-sol", "display_name": "GPT-5.6-Sol", "visibility": "list",
     "priority": 8, "default_reasoning_level": "low",
     "supported_reasoning_levels": _levels("low", "medium", "high", "xhigh", "max", "ultra"),
     "upgrade": {"model": "gpt-6-sol", "migration_markdown": "Meet GPT-6 Sol"},
     "service_tiers": [{"id": "priority", "name": "Fast"}],
     "additional_speed_tiers": ["fast"],
     "base_instructions": "You are Codex (5.6 Sol)."},
    {"slug": "gpt-6-sol", "display_name": "GPT-6-Sol", "visibility": "list",
     "priority": 6, "default_reasoning_level": "medium",
     "supported_reasoning_levels": _levels("low", "medium", "high", "xhigh", "max", "ultra"),
     "upgrade": None, "default_service_tier": "priority",
     "service_tiers": [{"id": "priority", "name": "Fast"}],
     "additional_speed_tiers": ["fast"],
     "base_instructions": "You are Codex (6 Sol)."},
    {"slug": "gpt-daybreak-red-latest", "display_name": "Daybreak Red",
     "visibility": "hide", "priority": 12, "default_reasoning_level": "medium",
     "supported_reasoning_levels": _levels("low", "medium", "high", "xhigh", "max", "ultra"),
     "context_window": 372000, "max_context_window": 372000,
     "model_specialty": "cyber", "base_instructions": "You are Codex (Red)."},
    {"slug": "codex-auto-review", "display_name": "Auto review", "visibility": "hide",
     "priority": 30, "default_reasoning_level": "low",
     "supported_reasoning_levels": _levels("low"),
     "base_instructions": "Review."},
]

if sys.argv[1:4] == ["debug", "models", "--bundled"]:
    if os.environ.get("FAKE_CODEX_NO_BUNDLED"):
        print("error: unrecognized subcommand 'debug'", file=sys.stderr)
        raise SystemExit(2)
    print(json.dumps({"models": BUNDLED_CATALOG}))
    raise SystemExit(0)

MODE = os.environ.get("FAKE_CODEX_MODE", "basic")
ACCESS_PROGRAMS = json.loads(os.environ.get("FAKE_CODEX_ACCESS_PROGRAMS") or "{}")
SAVED_DAYBREAK = os.environ.get("FAKE_CODEX_SAVED_DAYBREAK")

_out_lock = threading.Lock()
_pending_approval_answer = threading.Event()
_approval_decision: dict = {}
_interrupted = threading.Event()
_active_turn: dict = {"threadId": None, "turnId": None}


def send(payload: dict) -> None:
    with _out_lock:
        sys.stdout.write(json.dumps(payload) + "\n")
        sys.stdout.flush()


def notify(method: str, params: dict) -> None:
    send({"jsonrpc": "2.0", "method": method, "params": params})


def respond(req_id, result: dict) -> None:
    send({"jsonrpc": "2.0", "id": req_id, "result": result})


def respond_error(req_id, code: int, message: str) -> None:
    send({"jsonrpc": "2.0", "id": req_id, "error": {"code": code, "message": message}})


_next_server_id = [1000]


def server_request(method: str, params: dict) -> None:
    _next_server_id[0] += 1
    send({
        "jsonrpc": "2.0", "id": _next_server_id[0],
        "method": method, "params": params,
    })


def _config_overrides() -> list[str]:
    out, args = [], sys.argv[1:]
    for i, a in enumerate(args):
        if a == "--config" and i + 1 < len(args):
            out.append(args[i + 1])
    return out


def _catalog_file_entries() -> list[dict]:
    """The model/list entries of a ``model_catalog_json`` override."""
    for value in _config_overrides():
        if value.startswith("model_catalog_json="):
            path = json.loads(value.split("=", 1)[1])
            with open(path) as fh:
                models = json.load(fh)["models"]
            return [
                {"id": m["slug"], "model": m["slug"],
                 "hidden": m.get("visibility") != "list",
                 "supportedReasoningEfforts": [
                     {"reasoningEffort": level["effort"]}
                     for level in m.get("supported_reasoning_levels") or []
                 ]}
                for m in models
            ]
    return []


def _log_request(method: str, params) -> None:
    home = os.environ.get("CODEX_HOME")
    if home:
        with open(os.path.join(home, "requests.jsonl"), "a") as fh:
            entry = {"method": method, "params": params}
            if method == "initialize":
                entry["config"] = _config_overrides()
            fh.write(json.dumps(entry) + "\n")


def _resumed_thread(thread_id: str) -> dict:
    """The thread of a thread/resume or thread/fork answer."""
    thread: dict = {"id": thread_id}
    if SAVED_DAYBREAK:
        thread["daybreakEnabled"] = json.loads(SAVED_DAYBREAK)
    return thread


def _usage(turn_id: str, thread_id: str) -> None:
    notify("thread/tokenUsage/updated", {
        "threadId": thread_id, "turnId": turn_id,
        "tokenUsage": {
            "last": {
                "inputTokens": 1200, "cachedInputTokens": 1000,
                "outputTokens": 50, "reasoningOutputTokens": 10,
                "totalTokens": 1250,
            },
            "total": {
                "inputTokens": 1200, "cachedInputTokens": 1000,
                "outputTokens": 50, "reasoningOutputTokens": 10,
                "totalTokens": 1250,
            },
            "modelContextWindow": 272000,
        },
    })


def _tokens(inp: int, cached: int, out: int) -> dict:
    return {"inputTokens": inp, "cachedInputTokens": cached,
            "outputTokens": out, "reasoningOutputTokens": 0,
            "totalTokens": inp + out}


# resume_usage: the usage of the resumed thread at the end of its last turn.
_RESTORED_USAGE = {
    "total": _tokens(66_000_000, 64_000_000, 300_000),
    "last": _tokens(132_000, 130_000, 40),
    "modelContextWindow": 272000,
}


def _completed(turn_id: str, thread_id: str, status: str = "completed",
               error: dict | None = None) -> None:
    turn = {
        "id": turn_id, "status": status, "items": [],
        "durationMs": 1234, "startedAt": 1, "completedAt": 2,
    }
    if error:
        turn["error"] = error
    notify("turn/completed", {"threadId": thread_id, "turn": turn})


def run_turn(thread_id: str, turn_id: str) -> None:
    """Emit the scripted turn for the current MODE (worker thread)."""
    if MODE in ("basic", "approval", "tools", "failed_turn"):
        notify("turn/started", {"threadId": thread_id,
                                "turn": {"id": turn_id, "status": "inProgress", "items": []}})
        notify("item/reasoning/textDelta",
               {"threadId": thread_id, "turnId": turn_id, "itemId": "r1",
                "delta": "thinking..."})
        notify("item/agentMessage/delta",
               {"threadId": thread_id, "turnId": turn_id, "itemId": "m1",
                "delta": "Hello "})

    if MODE == "approval":
        # Approval request mid-turn; deltas keep flowing while pending.
        server_request("item/commandExecution/requestApproval", {
            "threadId": thread_id, "turnId": turn_id,
            "itemId": "c1", "reason": "sandbox policy",
        })
        # These MUST reach the client while the approval is unanswered.
        for chunk in ("streaming ", "while ", "pending "):
            notify("item/agentMessage/delta",
                   {"threadId": thread_id, "turnId": turn_id, "itemId": "m1",
                    "delta": chunk})
        _pending_approval_answer.wait(timeout=30)
        notify("item/agentMessage/delta",
               {"threadId": thread_id, "turnId": turn_id, "itemId": "m1",
                "delta": f"decision={_approval_decision.get('decision')}"})

    if MODE == "tools":
        notify("item/started", {
            "threadId": thread_id, "turnId": turn_id,
            "item": {"id": "c1", "type": "commandExecution",
                     "command": ["echo", "hi"], "cwd": "/tmp",
                     "status": "inProgress"},
        })
        notify("item/commandExecution/outputDelta", {
            "threadId": thread_id, "turnId": turn_id, "itemId": "c1",
            "delta": "hi\n",
        })
        notify("item/completed", {
            "threadId": thread_id, "turnId": turn_id,
            "item": {"id": "c1", "type": "commandExecution",
                     "command": ["echo", "hi"], "cwd": "/tmp",
                     "aggregatedOutput": "hi\n", "exitCode": 0,
                     "status": "completed"},
        })
        # kind is a TAGGED OBJECT in the v2 schema (PatchChangeKind).
        changes = [
            {"path": "/tmp/fake_a.txt", "kind": {"type": "update"},
             "diff": "-a\n+b\n"},
            {"path": "/tmp/fake_b.txt", "kind": {"type": "add"},
             "diff": "+new\n"},
        ]
        notify("item/started", {
            "threadId": thread_id, "turnId": turn_id,
            "item": {"id": "f1", "type": "fileChange", "changes": changes,
                     "status": "inProgress"},
        })
        notify("item/completed", {
            "threadId": thread_id, "turnId": turn_id,
            "item": {"id": "f1", "type": "fileChange", "changes": changes,
                     "status": "completed"},
        })
        notify("item/started", {
            "threadId": thread_id, "turnId": turn_id,
            "item": {"id": "t1", "type": "mcpToolCall", "server": "nerve",
                     "tool": "memorize", "arguments": {"content": "x"},
                     "status": "inProgress"},
        })
        notify("item/completed", {
            "threadId": thread_id, "turnId": turn_id,
            "item": {"id": "t1", "type": "mcpToolCall", "server": "nerve",
                     "tool": "memorize",
                     "result": {"content": [{"type": "text",
                                             "text": "Memorized: x"}]},
                     "status": "completed"},
        })

    if MODE == "big_line":
        notify("turn/started", {"threadId": thread_id,
                                "turn": {"id": turn_id, "status": "inProgress", "items": []}})
        notify("item/started", {
            "threadId": thread_id, "turnId": turn_id,
            "item": {"id": "t1", "type": "mcpToolCall", "server": "nerve",
                     "tool": "task_read", "arguments": {"task_id": "big"},
                     "status": "inProgress"},
        })
        # The whole result rides ONE JSONL line — far past asyncio's
        # default 64 KiB StreamReader limit and past nerve's 1 MiB
        # stream limit, forcing the accumulation path.
        notify("item/completed", {
            "threadId": thread_id, "turnId": turn_id,
            "item": {"id": "t1", "type": "mcpToolCall", "server": "nerve",
                     "tool": "task_read", "result": "B" * 2_000_000,
                     "status": "completed"},
        })
        _usage(turn_id, thread_id)
        _completed(turn_id, thread_id)
        return

    if MODE == "big_stderr":
        notify("turn/started", {"threadId": thread_id,
                                "turn": {"id": turn_id, "status": "inProgress", "items": []}})
        sys.stderr.write("E" * 2_500_000 + "\n")
        sys.stderr.flush()
        notify("item/agentMessage/delta",
               {"threadId": thread_id, "turnId": turn_id, "itemId": "m1",
                "delta": "still here"})
        _usage(turn_id, thread_id)
        _completed(turn_id, thread_id)
        return

    if MODE == "close_stdout_mid_turn":
        notify("turn/started", {"threadId": thread_id,
                                "turn": {"id": turn_id, "status": "inProgress", "items": []}})
        notify("item/agentMessage/delta",
               {"threadId": thread_id, "turnId": turn_id, "itemId": "m1",
                "delta": "going deaf"})
        with _out_lock:
            sys.stdout.flush()
            os.close(1)
        time.sleep(30)  # stay alive — this is the zombie window
        return

    if MODE == "die_mid_turn":
        notify("turn/started", {"threadId": thread_id,
                                "turn": {"id": turn_id, "status": "inProgress", "items": []}})
        notify("item/agentMessage/delta",
               {"threadId": thread_id, "turnId": turn_id, "itemId": "m1",
                "delta": "about to die"})
        sys.stdout.flush()
        os._exit(1)

    if MODE == "interrupt":
        notify("turn/started", {"threadId": thread_id,
                                "turn": {"id": turn_id, "status": "inProgress", "items": []}})
        notify("item/agentMessage/delta",
               {"threadId": thread_id, "turnId": turn_id, "itemId": "m1",
                "delta": "working forever..."})
        _interrupted.wait(timeout=30)
        _usage(turn_id, thread_id)
        _completed(turn_id, thread_id, status="interrupted")
        return

    if MODE == "resume_usage":
        notify("thread/tokenUsage/updated", {
            "threadId": thread_id, "turnId": turn_id,
            "tokenUsage": _RESTORED_USAGE,
        })
        notify("thread/tokenUsage/updated", {
            "threadId": thread_id, "turnId": turn_id,
            "tokenUsage": {
                "total": _tokens(66_134_000, 64_131_000, 300_050),
                "last": _tokens(134_000, 131_000, 50),
                "modelContextWindow": 272000,
            },
        })
        _completed(turn_id, thread_id)
        return

    if MODE == "persistent":
        base = {"threadId": thread_id, "turnId": turn_id}

        def message(item_id: str, text: str, **fields) -> dict:
            return {**base, "item": {
                "id": item_id, "type": "agentMessage", "text": text, **fields,
            }}

        notify("turn/started", {"threadId": thread_id,
                                "turn": {"id": turn_id, "status": "inProgress", "items": []}})
        notify("item/started", message("m1", "", phase="commentary"))
        notify("item/agentMessage/delta", {**base, "itemId": "m1", "delta": "On it."})
        notify("item/completed", message("m1", "On it.", phase="commentary"))
        sent = message("call_1", "Half done.", phase="final_answer", delivery="async")
        notify("item/started", sent)
        notify("item/completed", sent)
        started_ms = int(time.time() * 1000)
        sleep = {"id": "call_2", "type": "sleep", "durationMs": 400,
                 "startedAtMs": started_ms, "completedAtMs": None}
        notify("item/started", {**base, "item": sleep, "startedAtMs": started_ms})
        time.sleep(0.4)
        ended_ms = int(time.time() * 1000)
        notify("item/completed", {
            **base, "item": {**sleep, "completedAtMs": ended_ms},
            "completedAtMs": ended_ms,
        })
        notify("item/started", message("m2", "", phase="final_answer"))
        notify("item/agentMessage/delta", {**base, "itemId": "m2", "delta": "All done."})
        notify("item/completed", message("m2", "All done.", phase="final_answer"))
        _usage(turn_id, thread_id)
        _completed(turn_id, thread_id)
        return

    if MODE in ("failed_turn", "cyber_refusal"):
        error = {"message": "model exploded"}
        if MODE == "cyber_refusal":
            error = {"message": "This request was refused under the cyber policy.",
                     "codexErrorInfo": "cyberPolicy", "additionalDetails": None}
        notify("error", {
            "threadId": thread_id, "turnId": turn_id,
            "error": error, "willRetry": False,
        })
        _usage(turn_id, thread_id)
        _completed(turn_id, thread_id, status="failed", error=error)
        return

    _usage(turn_id, thread_id)
    _completed(turn_id, thread_id)


def run_compact(thread_id: str, turn_id: str) -> None:
    """The turn of ``thread/compact/start`` as codex-cli 0.177.4 sends it:
    the usage of the thread again, the compact's own model call, then the
    estimate of the new context, which leaves ``total`` as it is."""
    ids = {"threadId": thread_id, "turnId": turn_id}
    item = {"id": "compact1", "type": "contextCompaction"}
    call = _tokens(134_000, 131_000, 500)

    def usage(total: dict, last: dict) -> None:
        notify("thread/tokenUsage/updated", {**ids, "tokenUsage": {
            "total": total, "last": last, "modelContextWindow": 272000,
        }})

    # The end of an earlier turn, late.
    _completed("turn_earlier", thread_id)
    notify("turn/started", {"threadId": thread_id, "turn": {
        "id": turn_id, "status": "inProgress", "items": [],
    }})
    notify("item/started", {**ids, "item": item})
    usage(_RESTORED_USAGE["total"], _RESTORED_USAGE["last"])
    if "interrupt" in MODE:
        _interrupted.wait(timeout=30)
        _completed(turn_id, thread_id, status="interrupted")
        return
    total = {k: _RESTORED_USAGE["total"][k] + call[k] for k in call}
    usage(total, call)
    usage(total, {**_tokens(0, 0, 0), "totalTokens": 11_000})
    notify("item/completed", {**ids, "item": item})
    _completed(turn_id, thread_id)


def main() -> None:
    threads_started = 0
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            msg = json.loads(line)
        except ValueError:
            continue

        # Response to one of OUR server requests (approval answer).
        if "method" not in msg and "id" in msg:
            _approval_decision.update(
                msg.get("result") if isinstance(msg.get("result"), dict) else {},
            )
            _pending_approval_answer.set()
            continue

        method = msg.get("method")
        req_id = msg.get("id")
        _log_request(method, msg.get("params"))

        if method == "initialize":
            respond(req_id, {
                "userAgent": "fake-codex/0.153.3",
                "_fake": {"configOverrides": _config_overrides(),
                          "env": {"CODEX_HOME": os.environ.get("CODEX_HOME", ""),
                                  "NERVE_MCP_TOKEN_SET": bool(os.environ.get("NERVE_MCP_TOKEN"))}},
            })
        elif method == "initialized":
            pass  # notification, no response
        elif method == "account/read":
            account_type = "apiKey" if MODE == "account_api_key" else "chatgpt"
            if any(o.startswith("model_provider=") for o in _config_overrides()):
                # A custom model provider: codex-cli 0.164 reports no
                # account, also with a login in CODEX_HOME.
                respond(req_id, {"account": None, "requiresOpenaiAuth": False})
            else:
                respond(req_id, {"account": {"type": account_type, "email": "fake@example.com"}})
        elif method == "account/login/start":
            home = os.environ.get("CODEX_HOME")
            if home:
                with open(os.path.join(home, "login_calls"), "a") as fh:
                    fh.write("login\n")
            respond(req_id, {"loginId": "fake-login"})
        elif method == "model/list":
            # Mirrors the real codex-cli 0.153 catalog shape: GPT-5.6 Sol
            # and the hidden, API-only GPT-6 Astra both advertise up to
            # "ultra"; a hidden internal preview stops at "high". Hidden
            # entries appear only with includeHidden.
            def _efforts(*names):
                return [{"reasoningEffort": n} for n in names]
            full = _efforts("low", "medium", "high", "xhigh", "max", "ultra")
            catalog = [
                {"id": "gpt-5.6-sol", "model": "gpt-5.6-sol", "hidden": False,
                 "supportedReasoningEfforts": full},
                {"id": "gpt-6-astra", "model": "gpt-6-astra", "hidden": True,
                 "supportedReasoningEfforts": full},
                {"id": "fake-internal-preview", "model": "fake-internal-preview",
                 "hidden": True,
                 "supportedReasoningEfforts": _efforts("low", "medium", "high")},
            ]
            if MODE == "persistent":
                catalog.append({
                    "id": "fake-long", "model": "fake-long", "hidden": False,
                    "supportedReasoningEfforts": full + _efforts("persistent"),
                })
            listed = {entry["id"] for entry in catalog}
            for entry in _catalog_file_entries():
                if entry["id"] not in listed:
                    catalog.append(entry)
            if not (msg.get("params") or {}).get("includeHidden"):
                catalog = [m for m in catalog if not m["hidden"]]
            for entry in catalog:
                if entry["id"] in ACCESS_PROGRAMS:
                    entry["availableAccessPrograms"] = ACCESS_PROGRAMS[entry["id"]]
            respond(req_id, {"data": catalog})
        elif method == "thread/read":
            if MODE == "resume_auth_fail":
                respond_error(req_id, 401, "authentication expired")
            elif MODE == "resume_fail":
                respond_error(req_id, -32600, "no rollout found for thread")
            else:
                respond(req_id, {"thread": {"id": msg["params"]["threadId"]}})
        elif method == "thread/start":
            threads_started += 1
            respond(req_id, {"thread": {"id": f"th_fake_{threads_started}"}})
        elif method in ("thread/resume", "thread/fork"):
            if MODE in ("resume_fail", "resume_gone"):
                respond_error(req_id, -32600, "no rollout found for thread")
            elif MODE == "resume_auth_fail":
                respond_error(req_id, 401, "authentication expired")
            elif method == "thread/fork" and msg["params"].get("ephemeral"):
                respond(req_id, {"thread": {"id": "th_side", "ephemeral": True}})
            elif method == "thread/fork" and msg["params"].get("lastTurnId"):
                respond(req_id, {
                    "thread": _resumed_thread("fork:" + msg["params"]["lastTurnId"]),
                })
            else:
                respond(req_id, {"thread": _resumed_thread(msg["params"]["threadId"])})
                if "resume_usage" in MODE and method == "thread/resume":
                    notify("thread/tokenUsage/updated", {
                        "threadId": msg["params"]["threadId"],
                        "turnId": "turn_old",
                        "tokenUsage": _RESTORED_USAGE,
                    })
        elif method == "turn/start":
            thread_id = msg["params"]["threadId"]
            turn_id = f"turn_{threads_started}_1"
            _active_turn.update({"threadId": thread_id, "turnId": turn_id})
            # Expose the received turn params to tests (effort clamping).
            home = os.environ.get("CODEX_HOME")
            if home:
                with open(os.path.join(home, "last_turn_params.json"), "w") as fh:
                    json.dump(msg["params"], fh)
            respond(req_id, {"turn": {"id": turn_id, "status": "inProgress",
                                      "items": []}})
            threading.Thread(
                target=run_turn, args=(thread_id, turn_id), daemon=True,
            ).start()
        elif method == "mcpServerStatus/list":
            names = os.environ.get("FAKE_CODEX_MCP_SERVERS", "")
            respond(req_id, {"data": [{"name": n} for n in names.split(",") if n]})
        elif method == "thread/compact/start":
            respond(req_id, {})
            threading.Thread(
                target=run_compact,
                args=(msg["params"]["threadId"], "turn_compact"),
                daemon=True,
            ).start()
        elif method == "turn/interrupt":
            home = os.environ.get("CODEX_HOME")
            if home:
                with open(os.path.join(home, "last_interrupt.json"), "w") as fh:
                    json.dump(msg["params"], fh)
            respond(req_id, {})
            _interrupted.set()
        elif method == "thread/metadata/update" and MODE == "metadata_update_fail":
            respond_error(req_id, -32600, "thread metadata cannot be updated")
        else:
            respond(req_id, {})


if __name__ == "__main__":
    main()

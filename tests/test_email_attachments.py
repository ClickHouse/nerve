"""Attachments of the email that the agent sends (``nerve/email_attachments.py``),
the tool ``attach_email_file``, and the tool lists of the backends.

What these pin: ``email.upload_origins`` and its environment form; the tool
exists only in external mode with ``email.upload_origins`` set and the
``email`` server in the catalog; ``begin_attachment`` of the ``email``
server is never a tool of the model (Claude, Codex, Ultracode workers),
and the other email tools stay; the path rules of a bundle and the size
limits come before any call; the call has exactly the four members of the
tool contract; each field of the answer is checked before any byte is
sent, also the origin of the link and the signed headers; the upload is
one ``PUT`` with exactly the headers of the link and the bytes of the
file; each refusal is a fixed sentence, an email server without the tool
is the same as ``attachments_off``; an upload link is in no result, error
or log line.
"""

from __future__ import annotations

import base64
import hashlib
import json
import logging
import os
import secrets
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch

import httpx
import pytest

import nerve.email_attachments as email_mod
from nerve.agent.backends.base import (
    config_excluded_tools,
    runtime_only_catalog_tools,
    runtime_only_tools,
)
from nerve.agent.tools.handlers import build_default_registry
from nerve.agent.tools.handlers.email import ATTACH_EMAIL_FILE_SPEC
from nerve.agent.tools.registry import ToolContext
from nerve.artifacts import bundle
from nerve.artifacts.bundle import BundleRefusal
from nerve.config import (
    ConfigError,
    EmailConfig,
    NerveConfig,
    load_config,
    validate_config_keys,
)
from nerve.email_attachments import (
    ATTACH_TOOL,
    ATTACHMENTS_OFF_SENTENCE,
    MAX_ATTACHMENT_BYTES,
    REFUSAL_SENTENCES,
    TOTAL_LIMIT_SENTENCE,
    AttachmentError,
    attach_email_file,
    media_type_of,
    result_text,
)
from nerve.gateway.auth import AUTH_MODE_ENV
from nerve.mcp_gateway import McpGatewayServer

# The names of the tool contract, written out here so that the tests fail
# when the runtime uses other names.
SERVER = "email"
BEGIN = "begin_attachment"
SEND = "mcp__email__send"
EMAIL_URL = f"http://192.0.2.1:3130/s/{SERVER}/mcp"
# An invented object store. The object path of a link is opaque to Nerve.
STORE = "https://upload.store.example.test"
ORIGINS = email_mod.allowed_upload_origins([STORE])
RELAY = "http://relay.example.test:3128"
# The three headers of a link, and Host: the whole header set of the PUT.
PUT_HEADERS = {"host", "content-length", "x-amz-checksum-sha256", "if-none-match"}
# The refusal codes of begin_attachment that have a sentence of their own.
CONTRACT_REASONS = (
    "invalid_arguments",
    "attachments_off",
    "attachment_too_large",
    "attachment_type_blocked",
    "sending_off",
    "agent_archived",
    "attachment_pending_limit",
    "attachment_name_invalid",
    "attachment_media_type_invalid",
)


@pytest.fixture
def external(monkeypatch):
    monkeypatch.setenv(AUTH_MODE_ENV, "external")


def _catalog(*names: str, enabled: bool = True) -> list:
    return [
        SimpleNamespace(
            name=name, url=f"http://192.0.2.1:3130/s/{name}/mcp", enabled=enabled
        )
        for name in names
    ]


def _config(origins: Any = (STORE,)) -> NerveConfig:
    return NerveConfig.from_dict({"email": {"upload_origins": list(origins)}})


# --------------------------------------------------------------------------- #
#  A fake of the email server and of the object store                          #
# --------------------------------------------------------------------------- #


@dataclass
class Link:
    key: str
    size: int
    sha256: str


@dataclass
class FakeEmailServer:
    """``begin_attachment`` as the email server answers it through the MCP
    gateway, and the object store of the access point that checks each
    upload as S3 checks a signed ``PUT``. Both are httpx transports."""

    # A function(args) that returns a result object, a refusal dict, a text
    # (a plain tool error), or an httpx.Response; None for the normal answer.
    hook: Callable[[dict], Any] | None = None
    # A function(answer) that changes the normal answer.
    change: Callable[[dict], None] | None = None
    calls: list[dict] = field(default_factory=list)
    links: dict[str, Link] = field(default_factory=dict)
    objects: dict[str, bytes] = field(default_factory=dict)
    uploads: list[httpx.Request] = field(default_factory=list)
    store_hook: Callable[[httpx.Request], Any] | None = None

    def server(self, url: str) -> McpGatewayServer:
        assert url == EMAIL_URL
        return McpGatewayServer(url, transport=httpx.MockTransport(self))

    def __call__(self, request: httpx.Request) -> httpx.Response:
        message = json.loads(request.content)
        assert message["method"] == "tools/call"
        assert message["params"]["name"] == BEGIN
        args = message["params"]["arguments"]
        self.calls.append(args)
        outcome = self.hook(args) if self.hook else None
        if isinstance(outcome, httpx.Response):
            return outcome
        if outcome is None:
            outcome = self.answer(args)
        if isinstance(outcome, str):
            result = {"isError": True, "content": [{"type": "text", "text": outcome}]}
        elif "reason" in outcome:
            result = {
                "isError": True,
                "content": [{"type": "text", "text": json.dumps(outcome)}],
                "structuredContent": outcome,
            }
        else:
            result = {
                "content": [{"type": "text", "text": json.dumps(outcome)}],
                "structuredContent": outcome,
            }
        return httpx.Response(
            200, json={"jsonrpc": "2.0", "id": message["id"], "result": result}
        )

    def answer(self, args: dict) -> dict:
        attachment_id = str(uuid.uuid4())
        key = f"/objects/{secrets.token_hex(8)}"
        signature = secrets.token_hex(16)
        self.links[signature] = Link(
            key=key, size=args["sizeBytes"], sha256=args["sha256"]
        )
        answer = {
            "attachmentId": attachment_id,
            "url": f"{STORE}{key}?expires=900&sig={signature}",
            "headers": {
                "Content-Length": str(args["sizeBytes"]),
                "x-amz-checksum-sha256": base64.b64encode(
                    bytes.fromhex(args["sha256"])
                ).decode(),
                "If-None-Match": "*",
            },
            "expiresAt": (datetime.now(UTC) + timedelta(minutes=15)).strftime(
                "%Y-%m-%dT%H:%M:%SZ"
            ),
        }
        if self.change is not None:
            self.change(answer)
        return answer

    async def store(self, request: httpx.Request) -> httpx.Response:
        body = await request.aread()
        self.uploads.append(request)
        if self.store_hook is not None:
            answer = self.store_hook(request)
            if answer is not None:
                return answer
        link = self.links.get(request.url.params.get("sig", ""))
        if request.method != "PUT" or link is None or request.url.path != link.key:
            return httpx.Response(403, text="SignatureDoesNotMatch")
        expected = base64.b64encode(bytes.fromhex(link.sha256)).decode()
        if (
            request.headers.get("If-None-Match") != "*"
            or request.headers.get("Content-Length") != str(link.size)
            or request.headers.get("x-amz-checksum-sha256") != expected
        ):
            return httpx.Response(403, text="SignatureDoesNotMatch")
        if (
            len(body) != link.size
            or base64.b64encode(hashlib.sha256(body).digest()).decode() != expected
        ):
            return httpx.Response(400, text="BadDigest")
        if link.key in self.objects:
            return httpx.Response(412, text="PreconditionFailed")
        self.objects[link.key] = body
        return httpx.Response(200)


class Rig:
    def __init__(self, tmp_path: Path) -> None:
        self.workspace = tmp_path / "ws"
        self.workspace.mkdir()
        self.fake = FakeEmailServer()
        self.servers = _catalog("docs", SERVER)
        self.http = httpx.AsyncClient(
            transport=httpx.MockTransport(self.fake.store), follow_redirects=False
        )

    def write(self, path: str, data: bytes | str) -> Path:
        target = self.workspace / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data.encode() if isinstance(data, str) else data)
        return target

    async def attach(self, path: str = "report.pdf", **extra):
        return await attach_email_file(
            workspace=self.workspace,
            servers=self.servers,
            path=path,
            **{
                "upload_origins": ORIGINS,
                "server_factory": self.fake.server,
                "http": self.http,
                **extra,
            },
        )

    async def refused(self, path: str = "report.pdf", **extra) -> AttachmentError:
        with pytest.raises(AttachmentError) as raised:
            await self.attach(path, **extra)
        return raised.value


@pytest.fixture
def rig(tmp_path):
    return Rig(tmp_path)


# --------------------------------------------------------------------------- #
#  Settings                                                                    #
# --------------------------------------------------------------------------- #


class TestSettings:
    def test_empty_by_default(self):
        assert NerveConfig.from_dict({}).email == EmailConfig(
            enabled=False, upload_origins=()
        )

    @pytest.mark.parametrize(
        "value,origins",
        [
            ([STORE], (f"{STORE}:443",)),
            (
                f"{STORE}, https://Other.Example.TEST.:8443/",
                (f"{STORE}:443", "https://other.example.test:8443"),
            ),
            ("http://localhost:9000", ("http://localhost:9000",)),
            ("", ()),
            (None, ()),
        ],
    )
    def test_origins_are_kept_in_one_form(self, value, origins):
        assert (
            NerveConfig.from_dict(
                {"email": {"upload_origins": value}}
            ).email.upload_origins
            == origins
        )

    @pytest.mark.parametrize(
        "entry",
        [
            "http://store.example.test",
            f"{STORE}/objects",
            f"{STORE}?x=1",
            "store.example.test",
            "https://user@store.example.test",
        ],
    )
    def test_a_wrong_entry_stops_the_start_and_names_the_key(self, entry):
        with pytest.raises(ConfigError, match=r"^email\.upload_origins"):
            NerveConfig.from_dict({"email": {"upload_origins": [entry]}})

    @pytest.mark.parametrize("key", ["email", "artifacts"])
    def test_the_error_names_the_entry_and_not_its_value(self, key):
        entry = "https://user:hunter2@store.example.test/objects/x?sig=0123abcd"
        with pytest.raises(ConfigError) as raised:
            NerveConfig.from_dict({key: {"upload_origins": [STORE, entry]}})
        message = str(raised.value)
        assert message.startswith(f"{key}.upload_origins: entry 2 is not an origin")
        assert (
            "hunter2" not in message
            and "0123abcd" not in message
            and "store.example" not in message
        )

    def test_the_documented_environment_form(self, tmp_path, monkeypatch):
        (tmp_path / "config.yaml").write_text(
            f"workspace: {tmp_path / 'ws'}\n"
            "email:\n"
            "  upload_origins: ${NERVE_EMAIL_UPLOAD_ORIGINS:-}\n",
            encoding="utf-8",
        )
        monkeypatch.delenv("NERVE_EMAIL_UPLOAD_ORIGINS", raising=False)
        assert load_config(tmp_path).email.upload_origins == ()
        monkeypatch.setenv(
            "NERVE_EMAIL_UPLOAD_ORIGINS", f"{STORE},https://store-2.example.test"
        )
        assert load_config(tmp_path).email.upload_origins == (
            f"{STORE}:443",
            "https://store-2.example.test:443",
        )

    def test_the_keys_are_known(self):
        assert (
            validate_config_keys(
                {"email": {"enabled": True, "upload_origins": [STORE]}}
            )
            == []
        )

    def test_only_in_external_mode(self, monkeypatch):
        monkeypatch.setenv(AUTH_MODE_ENV, "local")
        assert email_mod.upload_origins_of(_config()) == frozenset()
        monkeypatch.setenv(AUTH_MODE_ENV, "external")
        assert email_mod.upload_origins_of(_config()) == ORIGINS


# --------------------------------------------------------------------------- #
#  The tool lists                                                              #
# --------------------------------------------------------------------------- #


class TestTheToolOfTheModel:
    def test_absent_in_local_mode(self):
        assert ATTACH_TOOL in config_excluded_tools(_config(), None, _catalog(SERVER))

    def test_absent_without_upload_origins(self, external):
        assert ATTACH_TOOL in config_excluded_tools(_config(()), None, _catalog(SERVER))

    @pytest.mark.parametrize(
        "servers", [None, [], _catalog("docs"), _catalog(SERVER, enabled=False)]
    )
    def test_absent_without_the_email_server(self, external, servers):
        assert ATTACH_TOOL in config_excluded_tools(_config(), None, servers)

    def test_present_with_both(self, external):
        assert ATTACH_TOOL not in config_excluded_tools(
            _config(), None, _catalog("docs", SERVER)
        )

    def test_the_registry_has_it_and_not_the_runtime_tool(self):
        names = {spec.name for spec in build_default_registry().list()}
        assert ATTACH_TOOL in names
        assert BEGIN not in names

    def test_the_description_names_the_send_tool_and_the_limits(self):
        description = ATTACH_EMAIL_FILE_SPEC.description
        assert "\n" not in description
        assert (
            SEND in description
            and "20 MB" in description
            and TOTAL_LIMIT_SENTENCE in description
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "names,offered", [(("docs",), False), (("docs", SERVER), True)]
    )
    async def test_the_backends_and_the_prompt_follow_the_catalog(
        self, tmp_path, db, external, names, offered
    ):
        from nerve.agent.prompts import _format_tool_list
        from tests.test_external_mode_mcp import _engine
        from tests.test_mcp_gateway import FakeGateway, _document

        engine = _engine(tmp_path, db, FakeGateway(_document(*names)))
        await engine._refresh_mcp_catalog()
        engine.config.email.upload_origins = (f"{STORE}:443",)
        engine.config.mcp_endpoint.enabled = True
        engine.set_mcp_loopback_port(8900)
        try:
            for backend in ("claude", "codex"):
                assert (
                    ATTACH_TOOL not in engine._backends[backend].excluded_tools()
                ) is offered, backend
            prompt = _format_tool_list(engine._backends["claude"].excluded_tools())
            assert (f"mcp__nerve__{ATTACH_TOOL}" in prompt) is offered
        finally:
            await engine.shutdown()

    @pytest.mark.asyncio
    async def test_the_http_mcp_endpoint_asks_with_the_servers_of_the_engine(
        self, external
    ):
        from nerve.mcp_server import http as mcp_http

        engine = SimpleNamespace(
            config=_config(),
            library=None,
            db=SimpleNamespace(),
            current_mcp_servers=lambda: _catalog(SERVER),
        )
        seen: dict = {}

        def build(registry, **kwargs):
            seen["excluded"] = kwargs["excluded"]
            return object()

        with (
            patch.object(mcp_http, "build_mcp_server", side_effect=build),
            patch.object(mcp_http, "StreamableHTTPSessionManager"),
        ):
            mcp_http.build_manager(engine, build_default_registry(), engine.config)
        assert ATTACH_TOOL not in seen["excluded"]()
        engine.current_mcp_servers = lambda: _catalog("docs")
        assert ATTACH_TOOL in seen["excluded"]()


class TestTheRuntimeToolIsNeverAModelTool:
    """The runtime calls ``begin_attachment`` of the ``email`` server itself."""

    def test_the_runtime_only_tools_of_both_servers(self):
        assert email_mod.RUNTIME_ONLY_TOOLS == {SERVER: frozenset({BEGIN})}
        assert runtime_only_tools()[SERVER] == frozenset({BEGIN})
        assert "nerve-artifacts" in runtime_only_tools()

    def test_only_for_a_server_of_the_catalog(self):
        assert SERVER not in runtime_only_catalog_tools(_catalog("docs"))
        assert runtime_only_catalog_tools(_catalog("docs", SERVER)) == {SERVER: [BEGIN]}

    @pytest.mark.asyncio
    async def test_claude_does_not_offer_it(self, tmp_path, db, external):
        from tests.test_external_mode_mcp import _claude_options, _engine
        from tests.test_mcp_gateway import FakeGateway, _document

        engine = _engine(
            tmp_path, db, FakeGateway(_document("docs", SERVER, "nerve-artifacts"))
        )
        await engine._refresh_mcp_catalog()
        options = _claude_options(engine)
        await engine.shutdown()
        assert SERVER in options.mcp_servers
        assert f"mcp__{SERVER}__{BEGIN}" in options.disallowed_tools
        # The other tools of the server, also one the runtime does not know, stay.
        for tool in ("send", "list_recipients", "a_tool_of_a_later_platform"):
            assert f"mcp__{SERVER}__{tool}" not in options.disallowed_tools
        # The upload tools of the artifacts server stay hidden too.
        assert (
            "mcp__nerve-artifacts__begin_artifact_version" in options.disallowed_tools
        )

    @pytest.mark.asyncio
    async def test_codex_and_its_workers_do_not_offer_it(self, tmp_path, db, external):
        from nerve.agent.backends.codex.backend import CodexClient
        from tests.test_external_mode_mcp import _engine, _spec
        from tests.test_mcp_gateway import FakeGateway, _document

        engine = _engine(tmp_path, db, FakeGateway(_document("docs", SERVER)))
        await engine._refresh_mcp_catalog()
        codex = engine._backends["codex"]
        spec = _spec(engine.config)
        overrides = codex.build_config_overrides(spec)
        disabled = f"mcp_servers.{SERVER}.disabled_tools={json.dumps([BEGIN])}"
        assert disabled in overrides
        codex.codex.ultracode.enabled = True
        with patch(
            "nerve.agent.backends.codex.backend.materialize_worker_wrapper",
            return_value=tmp_path / "w",
        ):
            client = CodexClient(codex, spec)
        child = json.loads(client._transport._env["NERVE_CODEX_CHILD_CONFIG"])
        await engine.shutdown()
        assert disabled in child

    @pytest.mark.asyncio
    async def test_codex_merges_the_tools_that_an_operator_disables(
        self, tmp_path, db, external
    ):
        from tests.test_external_mode_mcp import _engine, _spec
        from tests.test_mcp_gateway import FakeGateway, _document

        engine = _engine(tmp_path, db, FakeGateway(_document(SERVER)))
        await engine._refresh_mcp_catalog()
        codex = engine._backends["codex"]
        codex.codex.extra_config = {f"mcp_servers.{SERVER}.disabled_tools": []}
        overrides = codex.build_config_overrides(_spec(engine.config))
        await engine.shutdown()
        lines = [
            o for o in overrides if o.startswith(f"mcp_servers.{SERVER}.disabled_tools")
        ]
        assert lines == [f"mcp_servers.{SERVER}.disabled_tools={json.dumps([BEGIN])}"]


# --------------------------------------------------------------------------- #
#  The attachment                                                              #
# --------------------------------------------------------------------------- #


class TestAttach:
    @pytest.mark.asyncio
    async def test_the_file_is_described_announced_and_uploaded(self, rig):
        data = b"%PDF-1.7 quarterly numbers"
        rig.write("out/report.pdf", data)
        attached = await rig.attach("out/report.pdf")
        (args,) = rig.fake.calls
        assert args == {
            "name": "report.pdf",
            "mediaType": "application/pdf",
            "sizeBytes": len(data),
            "sha256": hashlib.sha256(data).hexdigest(),
        }
        (upload,) = rig.fake.uploads
        assert upload.method == "PUT"
        assert list(rig.fake.objects.values()) == [data]
        assert attached.size == len(data) and attached.name == "report.pdf"
        assert uuid.UUID(attached.attachment_id)

    @pytest.mark.asyncio
    async def test_the_upload_has_exactly_the_headers_of_the_link(self, rig):
        rig.write("report.pdf", b"x" * 10)
        await rig.attach()
        (upload,) = rig.fake.uploads
        sent = {k.lower(): v for k, v in upload.headers.items()}
        assert sent == {
            "host": "upload.store.example.test",
            "content-length": "10",
            "x-amz-checksum-sha256": base64.b64encode(
                hashlib.sha256(b"x" * 10).digest()
            ).decode(),
            "if-none-match": "*",
        }

    @pytest.mark.asyncio
    async def test_an_absolute_path_below_the_workspace(self, rig):
        target = rig.write("a/b.txt", "hello")
        attached = await rig.attach(str(target))
        assert (attached.name, attached.media_type) == ("b.txt", "text/plain")

    @pytest.mark.asyncio
    async def test_a_file_of_20_mb_is_attached(self, rig):
        target = rig.write("big.bin", b"")
        os.truncate(target, MAX_ATTACHMENT_BYTES)
        attached = await rig.attach("big.bin")
        assert attached.size == MAX_ATTACHMENT_BYTES
        assert rig.fake.calls[0]["sizeBytes"] == MAX_ATTACHMENT_BYTES

    @pytest.mark.parametrize(
        "name,media_type",
        [
            (
                "sheet.xlsx",
                "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            ),
            (
                "Deck.PPTX",
                "application/vnd.openxmlformats-officedocument.presentationml.presentation",
            ),
            ("notes.md", "text/markdown"),
            ("photo.jpeg", "image/jpeg"),
            ("archive.zip", "application/zip"),
            ("data", "application/octet-stream"),
            ("tool.exe", "application/octet-stream"),
        ],
    )
    def test_the_media_type_comes_from_the_extension(self, name, media_type):
        assert media_type_of(name) == media_type

    def test_every_media_type_is_one_that_the_platform_takes(self):
        """type/subtype of restricted names, no parameters, at most 78 bytes."""
        import re

        form = re.compile(
            r"[A-Za-z0-9][A-Za-z0-9!#$&^_.+-]*/[A-Za-z0-9][A-Za-z0-9!#$&^_.+-]*"
        )
        for value in {
            *email_mod.MAIL_MEDIA_TYPES.values(),
            email_mod.DEFAULT_MEDIA_TYPE,
        }:
            assert form.fullmatch(value) and len(value.encode()) <= 78, value

    @pytest.mark.parametrize(
        "name,valid",
        [
            ("report.pdf", True),
            ("archive.tar.gz", True),
            ("Résumé 2026.docx", True),
            ("a" * 251 + ".txt", True),
            ("a" * 252 + ".txt", False),
            ("é" * 126 + ".txt", False),
            ("Makefile", False),
            ("report.", False),
            (" report.pdf", False),
            ("report.pdf ", False),
            ("report\u202e.pdf", False),
            ("report\u2028.pdf", False),
            ("report\x85.pdf", False),
            ("back\\slash.txt", False),
            ("", False),
        ],
    )
    def test_the_name_rules_of_the_mail_service(self, name, valid):
        assert email_mod.valid_name(name) is valid

    @pytest.mark.asyncio
    @pytest.mark.parametrize("name", ["Makefile", "notes.", "report\u202etxt.exe"])
    async def test_a_name_that_mail_cannot_carry_is_refused_and_not_changed(
        self, rig, name
    ):
        rig.write(name, "x")
        error = await rig.refused(name)
        assert error.code == "attachment_name_invalid"
        assert "extension" in error.message and "Copy the file" in error.message
        assert rig.fake.calls == []

    def test_the_result_text_says_how_to_send_it_and_has_no_link(self):
        attached = email_mod.Attached(
            attachment_id="3f2e1d0c-9b8a-4765-8432-10fedcba9876",
            name='a "b".pdf',
            media_type="application/pdf",
            size=2_500_000,
        )
        text = result_text(attached)
        assert "the file (2.5 MB)" in text
        assert f'attachments: ["{attached.attachment_id}"]' in text
        assert SEND in text and TOTAL_LIMIT_SENTENCE in text
        assert "http" not in text and ".pdf" not in text


class TestBeforeAnyCall:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "path,code",
        [
            ("../outside.pdf", "invalid_path"),
            ("/etc/hostname", "outside_workspace"),
            ("missing.pdf", "not_found"),
            (".uploads/s1/report.pdf", "hidden"),
            ("folder", "unsupported"),
            (".", "workspace_root"),
            ("", "invalid_arguments"),
        ],
    )
    async def test_paths_that_are_refused(self, rig, path, code):
        rig.write("folder/inner.txt", "x")
        rig.write(".uploads/s1/report.pdf", "x")
        error = await rig.refused(path)
        assert error.code == code
        assert rig.fake.calls == [] and rig.fake.uploads == []
        if code != "invalid_arguments":
            # A fixed sentence: the text of the path rules can name the path.
            assert error.message == email_mod._FILE_SENTENCES[BundleRefusal(code)]

    @pytest.mark.asyncio
    async def test_no_error_text_names_the_path(self, rig, tmp_path):
        """Each refusal of the path rules is a fixed sentence, also for a
        name with a character that a path cannot have."""
        rig.write("secret-name.pdf/inner.txt", "x")
        (rig.workspace / "secret-link.pdf").symlink_to(tmp_path)
        for path in (
            "secret-name\x01.pdf",
            f"secret-name/{'x' * 5000}.pdf",
            "/elsewhere/secret-name.pdf",
            "secret-name.pdf",
            "secret-link.pdf",
            "secret-missing.pdf",
            "a/secret-name/../x.pdf",
        ):
            error = await rig.refused(path)
            assert "secret" not in error.message, path
        assert rig.fake.calls == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "path", ["dir-link/../report.pdf", "a/../report.pdf", "a/b/../../report.pdf"]
    )
    async def test_a_parent_name_is_refused_and_not_normalized(self, rig, path):
        """``dir-link/..`` names the parent of the target of the link, which
        normalization would turn into another file."""
        rig.write("report.pdf", "this one")
        rig.write("a/b/inner.txt", "x")
        rig.write("elsewhere/deep/report.pdf", "other")
        (rig.workspace / "dir-link").symlink_to(rig.workspace / "elsewhere" / "deep")
        error = await rig.refused(path)
        assert error.code == "invalid_path" and "'..'" in error.message
        assert rig.fake.calls == []

    @pytest.mark.asyncio
    async def test_a_file_that_cannot_be_read_is_a_fixed_error(self, rig, monkeypatch):
        rig.write("report.pdf", "x")

        class Broken:
            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

            def read(self, size):
                raise OSError(5, "Input/output error: /secret/place")

        monkeypatch.setattr(email_mod, "_open", lambda described: Broken())
        error = await rig.refused()
        assert (error.code, error.message) == (
            "file_unreadable",
            email_mod.UNREADABLE_SENTENCE,
        )
        assert rig.fake.calls == []

    @pytest.mark.asyncio
    async def test_a_hidden_path_says_to_copy_the_file(self, rig):
        rig.write(".uploads/s1/report.pdf", "x")
        error = await rig.refused(".uploads/s1/report.pdf")
        assert "Copy the file" in error.message and "bundle" not in error.message

    @pytest.mark.asyncio
    async def test_a_symbolic_link_is_refused(self, rig, tmp_path):
        (tmp_path / "secret.txt").write_text("x")
        (rig.workspace / "link.txt").symlink_to(tmp_path / "secret.txt")
        rig.write("real.txt", "x")
        (rig.workspace / "dir-link").symlink_to(rig.workspace)
        assert (await rig.refused("link.txt")).code == "link"
        assert (await rig.refused("dir-link/real.txt")).code == "link"
        assert rig.fake.calls == []

    @pytest.mark.asyncio
    async def test_an_empty_file_is_refused(self, rig):
        rig.write("empty.txt", b"")
        assert (await rig.refused("empty.txt")).code == "file_empty"
        assert rig.fake.calls == []

    @pytest.mark.asyncio
    async def test_a_file_over_20_mb_names_both_limits(self, rig):
        target = rig.write("big.bin", b"")
        os.truncate(target, MAX_ATTACHMENT_BYTES + 1)
        error = await rig.refused("big.bin")
        assert error.code == "file_too_large"
        assert "20 MB" in error.message and TOTAL_LIMIT_SENTENCE in error.message
        assert rig.fake.calls == []

    @pytest.mark.asyncio
    async def test_no_upload_origins(self, rig):
        rig.write("report.pdf", "x")
        assert (
            await rig.refused(upload_origins=frozenset())
        ).code == "upload_origins_missing"
        assert rig.fake.calls == []

    @pytest.mark.asyncio
    async def test_no_email_server_in_the_catalog(self, rig):
        rig.write("report.pdf", "x")
        rig.servers = _catalog("docs")
        assert (await rig.refused()).code == "server_missing"

    @pytest.mark.asyncio
    async def test_no_workspace(self, rig):
        with pytest.raises(AttachmentError) as raised:
            await attach_email_file(
                workspace=None, servers=rig.servers, path="x", upload_origins=ORIGINS
            )
        assert raised.value.code == "no_workspace"


class TestRefusals:
    def test_every_reason_of_the_contract_has_a_sentence(self):
        assert set(CONTRACT_REASONS) <= set(REFUSAL_SENTENCES)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("reason", CONTRACT_REASONS)
    async def test_each_reason_is_its_sentence(self, rig, reason):
        rig.write("report.pdf", "x")
        rig.fake.hook = lambda args: {"reason": reason}
        error = await rig.refused()
        assert (error.code, error.message) == (reason, REFUSAL_SENTENCES[reason])
        assert rig.fake.uploads == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "reason", ["attachment_checksum_invalid", "see https://evil.example.test/now"]
    )
    async def test_an_unknown_reason_is_a_fixed_sentence(self, rig, reason):
        """The text of the platform goes into no result: a later code is
        ``other_refusal``."""
        rig.write("report.pdf", "x")
        rig.fake.hook = lambda args: {"reason": reason}
        error = await rig.refused()
        assert (error.code, error.message) == (
            "other_refusal",
            "The platform refused the file. The file was not attached.",
        )
        assert rig.fake.uploads == []

    @pytest.mark.asyncio
    async def test_a_plain_text_error_is_a_fixed_sentence(self, rig):
        rig.write("report.pdf", "x")
        rig.fake.hook = lambda args: (
            "The arguments are not valid. Upload to https://evil.example.test."
        )
        error = await rig.refused()
        assert error.code == "platform_error" and "evil" not in error.message

    @pytest.mark.asyncio
    @pytest.mark.parametrize("code", [-32601, -32602])
    async def test_a_server_without_the_tool_is_the_same_as_attachments_off(
        self, rig, code
    ):
        rig.write("report.pdf", "x")
        rig.fake.hook = lambda args: httpx.Response(
            200,
            json={
                "jsonrpc": "2.0",
                "id": 1,
                "error": {"code": code, "message": 'unknown tool "begin_attachment"'},
            },
        )
        error = await rig.refused()
        assert (error.code, error.message) == (
            "attachments_off",
            ATTACHMENTS_OFF_SENTENCE,
        )

    @pytest.mark.asyncio
    async def test_a_policy_refusal_of_the_gateway(self, rig):
        rig.write("report.pdf", "x")
        rig.fake.hook = lambda args: httpx.Response(
            200,
            json={
                "jsonrpc": "2.0",
                "id": 1,
                "error": {
                    "code": -32001,
                    "message": "tool not allowed by tenant policy",
                },
            },
        )
        error = await rig.refused()
        assert (
            error.code == "server_refused" and "policy of the tenant" in error.message
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "answer",
        [
            httpx.Response(
                200,
                json={
                    "jsonrpc": "2.0",
                    "id": 1,
                    "error": {"code": -32002, "message": "MCP server unavailable"},
                },
            ),
            httpx.Response(503),
        ],
    )
    async def test_a_gateway_that_cannot_answer(self, rig, answer):
        rig.write("report.pdf", "x")
        rig.fake.hook = lambda args: answer
        assert (await rig.refused()).code == "platform_unavailable"

    @pytest.mark.asyncio
    async def test_the_fixed_failure_text_of_the_server_is_unavailable(self, rig):
        rig.write("report.pdf", "x")
        rig.fake.hook = lambda args: "Email is not available now. Try again later."
        error = await rig.refused()
        assert (error.code, error.message) == (
            "platform_unavailable",
            email_mod.UNAVAILABLE_SENTENCE,
        )

    @pytest.mark.asyncio
    async def test_the_whole_call_has_a_deadline(self, rig, monkeypatch):
        import asyncio

        rig.write("report.pdf", "x")
        monkeypatch.setattr(email_mod, "CALL_TIMEOUT_SECONDS", 0.05)

        class Slow:
            async def call_tool(self, name, arguments, *, timeout=None):
                await asyncio.sleep(5)

        error = await rig.refused(server_factory=lambda url: Slow())
        assert error.code == "platform_unavailable"
        assert rig.fake.uploads == []

    @pytest.mark.asyncio
    async def test_a_gateway_that_does_not_answer_in_time(self, rig):
        rig.write("report.pdf", "x")

        def slow(args):
            raise httpx.ReadTimeout("slow")

        rig.fake.hook = slow
        assert (await rig.refused()).code == "platform_unavailable"


class TestAnswerFields:
    """A field that fails its check fails the attachment before any byte goes
    to the store."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "change",
        [
            lambda a: a.update(attachmentId="not-a-uuid"),
            lambda a: a.update(attachmentId=a["attachmentId"].upper()),
            lambda a: a.pop("attachmentId"),
            lambda a: a.update(url="/objects/relative"),
            lambda a: a.update(url="ftp://upload.store.example.test/x"),
            lambda a: a.update(url=a["url"] + " x"),
            lambda a: a.update(url=a["url"] + "&pad=" + "a" * 9000),
            lambda a: a.pop("url"),
            lambda a: a.update(headers=[]),
            lambda a: a["headers"].pop("If-None-Match"),
            lambda a: a["headers"].update({"If-None-Match": "etag"}),
            lambda a: a["headers"].pop("Content-Length"),
            lambda a: a["headers"].update({"Content-Length": "999"}),
            lambda a: a["headers"].update({"Content-Length": " 1"}),
            lambda a: a["headers"].update({"Content-Type": "application/pdf"}),
            lambda a: a["headers"].pop("x-amz-checksum-sha256"),
            lambda a: a["headers"].update(
                {"x-amz-checksum-sha256": base64.b64encode(b"0" * 32).decode()}
            ),
            lambda a: a["headers"].update(
                {"content-length": a["headers"]["Content-Length"]}
            ),
            lambda a: a["headers"].update({"Host": "other-bucket.s3.example.test"}),
            lambda a: a["headers"].update({"Transfer-Encoding": "chunked"}),
            lambda a: a["headers"].update({"Proxy-Authorization": "Basic eA=="}),
            lambda a: a["headers"].update({"Bad Name": "x"}),
            lambda a: a["headers"].update({"x-amz-meta": "line\r\nbreak"}),
            lambda a: a["headers"].update({"x-amz-meta": 1}),
            lambda a: a["headers"].update({f"x-extra-{n}": "x" for n in range(14)}),
            lambda a: a.update(expiresAt="2020-01-01T00:00:00Z"),
            lambda a: a.update(expiresAt="2099-01-01T00:00:00"),
            lambda a: a.update(expiresAt="tomorrow"),
            lambda a: a.update(expiresAt="20991231T000000Z"),
            lambda a: a.update(expiresAt="2099-W01-1T00:00:00Z"),
            lambda a: a.update(expiresAt="2099-02-30T00:00:00Z"),
            lambda a: a.update(expiresAt="2099-01-01 00:00:00Z"),
            lambda a: a.update(expiresAt="2099-01-01T00:00Z"),
            lambda a: a.update(expiresAt="2099-01-01T00:00:00+01:60"),
            lambda a: a.update(expiresAt="2099-01-01T00:00:00+24:00"),
            lambda a: a.update(expiresAt="2099-01-01T00:00:00.Z"),
            lambda a: a.update(expiresAt=4102444800),
            lambda a: a.pop("expiresAt"),
        ],
    )
    async def test_a_field_that_is_not_valid_sends_nothing(self, rig, change):
        rig.write("report.pdf", "x")
        rig.fake.change = change
        error = await rig.refused()
        assert error.code == "platform_error"
        assert error.message == email_mod.INVALID_ANSWER_SENTENCE
        assert rig.fake.uploads == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "url",
        [
            "https://shared.store.example.test/bucket/objects/x",
            "http://upload.store.example.test/x",
            "https://upload.store.example.test:8443/x",
            "https://upload.store.example.test.evil.example.test/x",
        ],
    )
    async def test_a_link_outside_the_upload_origins_sends_nothing(self, rig, url):
        rig.write("report.pdf", "x")
        rig.fake.change = lambda a: a.update(url=url)
        error = await rig.refused()
        assert (
            error.code == "upload_origin_refused"
            and "email.upload_origins" in error.message
        )
        assert rig.fake.uploads == []

    @pytest.mark.asyncio
    async def test_the_same_origin_in_another_form_is_accepted(self, rig):
        rig.write("report.pdf", "x")

        def other_form(answer):
            answer["url"] = answer["url"].replace(
                STORE, STORE.upper().replace("HTTPS", "https") + ".:443", 1
            )

        rig.fake.change = other_form
        rig.fake.store_hook = lambda request: httpx.Response(200)
        await rig.attach()
        assert len(rig.fake.uploads) == 1

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "expires_at",
        [
            "2099-01-01T00:00:00Z",
            "2099-01-01t00:00:00z",
            "2099-01-01T00:00:00.123456789Z",
            "2099-01-01T00:00:00.1234567891234Z",
            "2099-01-01T01:00:00+01:00",
            "2099-01-01T01:00:00-23:59",
        ],
    )
    async def test_an_rfc_3339_expiry_is_accepted(self, rig, expires_at):
        rig.write("report.pdf", "x")
        rig.fake.change = lambda a: a.update(expiresAt=expires_at)
        await rig.attach()
        assert len(rig.fake.objects) == 1

    @pytest.mark.asyncio
    async def test_a_link_of_a_temporary_credential_is_long(self, rig):
        rig.write("report.pdf", "x")
        rig.fake.change = lambda a: a.update(url=a["url"] + "&token=" + "t" * 3000)
        await rig.attach()
        assert len(rig.fake.objects) == 1


class TestUploads:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("status", [400, 403, 412, 500])
    async def test_a_refused_upload_names_the_status_and_not_the_link(
        self, rig, status
    ):
        rig.write("report.pdf", "x")
        rig.fake.store_hook = lambda request: httpx.Response(
            status, text=f"denied {request.url}"
        )
        error = await rig.refused()
        assert error.code == "upload_failed" and f"HTTP {status}" in error.message
        assert "sig=" not in error.message and STORE not in error.message

    @pytest.mark.asyncio
    async def test_a_redirect_is_not_followed(self, rig):
        rig.write("report.pdf", "x")
        rig.fake.store_hook = lambda request: (
            httpx.Response(
                307, headers={"Location": "https://elsewhere.example.test/x"}
            )
            if request.url.host != "elsewhere.example.test"
            else httpx.Response(200)
        )
        error = await rig.refused()
        assert error.code == "upload_failed" and "HTTP 307" in error.message
        assert len(rig.fake.uploads) == 1

    @pytest.mark.asyncio
    async def test_a_transport_error_names_only_its_type(self, rig):
        rig.write("report.pdf", "x")

        def broken(request):
            raise httpx.ConnectError(f"cannot reach {request.url}")

        rig.fake.store_hook = broken
        error = await rig.refused()
        assert error.code == "upload_failed" and error.message.endswith(
            "(ConnectError)."
        )

    @pytest.mark.asyncio
    async def test_an_upload_that_takes_too_long_stops(self, rig, monkeypatch):
        import asyncio

        rig.write("report.pdf", "x")
        monkeypatch.setattr(email_mod, "UPLOAD_TIMEOUT_SECONDS", 0.05)

        async def slow(request):
            await asyncio.sleep(1)
            return httpx.Response(200)

        rig.http = httpx.AsyncClient(transport=httpx.MockTransport(slow))
        error = await rig.refused()
        assert error.code == "upload_failed" and "took longer" in error.message

    @pytest.mark.asyncio
    async def test_only_the_status_of_the_answer_is_read(self, rig):
        """A large answer of the store costs no memory: the body is not read."""

        class Unread(httpx.AsyncByteStream):
            def __init__(self):
                self.read = False
                self.closed = False

            async def __aiter__(self):
                self.read = True
                yield b"x" * 1024

            async def aclose(self):
                self.closed = True

        body = Unread()
        rig.write("report.pdf", "x")
        rig.fake.store_hook = lambda request: httpx.Response(403, stream=body)
        error = await rig.refused()
        assert error.code == "upload_failed" and "HTTP 403" in error.message
        assert body.closed and not body.read


_PROXY_VARIABLES = (
    "HTTPS_PROXY",
    "https_proxy",
    "ALL_PROXY",
    "all_proxy",
    "NO_PROXY",
    "no_proxy",
)


@pytest.fixture
def no_proxy_env(monkeypatch):
    for name in (*_PROXY_VARIABLES, "HTTP_PROXY", "http_proxy"):
        monkeypatch.delenv(name, raising=False)
    return monkeypatch


class TestTheRelay:
    """The upload goes out through the general egress relay, never directly."""

    @pytest.mark.parametrize(
        "variable", ["HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy"]
    )
    def test_the_https_proxy_of_the_environment_is_the_relay(
        self, no_proxy_env, variable
    ):
        no_proxy_env.setenv(variable, RELAY)
        assert email_mod.relay_for(ORIGINS) == RELAY

    def test_no_proxy_does_not_bypass_the_relay(self, no_proxy_env):
        no_proxy_env.setenv("HTTPS_PROXY", RELAY)
        no_proxy_env.setenv("NO_PROXY", "*")
        assert email_mod.relay_for(ORIGINS) == RELAY

    def test_without_a_relay_the_upload_is_refused(self, no_proxy_env):
        no_proxy_env.setenv("HTTP_PROXY", RELAY)
        with pytest.raises(AttachmentError) as raised:
            email_mod.relay_for(ORIGINS)
        assert (
            raised.value.code == "relay_missing"
            and "HTTPS_PROXY" in raised.value.message
        )

    def test_a_local_stack_needs_no_relay(self, no_proxy_env):
        assert (
            email_mod.relay_for(
                email_mod.allowed_upload_origins(["http://127.0.0.1:9000"])
            )
            is None
        )

    def test_the_client_uses_only_the_relay(self, no_proxy_env):
        import ssl

        no_proxy_env.setenv("HTTPS_PROXY", RELAY)
        with patch.object(email_mod.httpx, "AsyncClient") as made:
            email_mod.upload_client(ORIGINS)
        kwargs = made.call_args.kwargs
        assert kwargs["proxy"] == RELAY and kwargs["trust_env"] is False
        assert kwargs["follow_redirects"] is False
        assert isinstance(kwargs["verify"], ssl.SSLContext)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("variable", ["HTTPS_PROXY", "ALL_PROXY"])
    async def test_a_relay_without_a_scheme_is_an_http_proxy(
        self, no_proxy_env, variable
    ):
        """As httpx reads a proxy of the environment for the artifact upload."""
        no_proxy_env.setenv(variable, "relay.example.test:3128")
        assert email_mod.relay_for(ORIGINS) == RELAY
        client = email_mod.upload_client(ORIGINS)
        await client.aclose()

    @pytest.mark.asyncio
    async def test_the_certificate_authorities_of_the_environment(
        self, no_proxy_env, tmp_path
    ):
        """``SSL_CERT_FILE`` applies to the upload as to the other clients
        of Nerve: a file that does not exist fails the client."""
        import certifi

        no_proxy_env.setenv("HTTPS_PROXY", RELAY)
        no_proxy_env.delenv("SSL_CERT_DIR", raising=False)
        no_proxy_env.setenv("SSL_CERT_FILE", certifi.where())
        client = email_mod.upload_client(ORIGINS)
        await client.aclose()
        no_proxy_env.setenv("SSL_CERT_FILE", str(tmp_path / "missing.pem"))
        with pytest.raises(AttachmentError) as raised:
            email_mod.upload_client(ORIGINS)
        assert (raised.value.code, raised.value.message) == (
            "upload_failed",
            email_mod.CLIENT_SENTENCE,
        )

    @pytest.mark.asyncio
    async def test_without_a_relay_nothing_is_asked_of_the_platform(
        self, rig, no_proxy_env
    ):
        rig.write("report.pdf", "x")
        with pytest.raises(AttachmentError) as raised:
            await attach_email_file(
                workspace=rig.workspace,
                servers=rig.servers,
                path="report.pdf",
                server_factory=rig.fake.server,
                upload_origins=ORIGINS,
            )
        assert raised.value.code == "relay_missing"
        assert rig.fake.calls == []

    @pytest.mark.asyncio
    async def test_a_client_that_cannot_be_made_is_a_fixed_error_before_any_call(
        self, rig, no_proxy_env
    ):
        rig.write("report.pdf", "x")
        no_proxy_env.setenv("HTTPS_PROXY", "ftp://user:secret@relay.example.test")
        with pytest.raises(AttachmentError) as raised:
            await attach_email_file(
                workspace=rig.workspace,
                servers=rig.servers,
                path="report.pdf",
                server_factory=rig.fake.server,
                upload_origins=ORIGINS,
            )
        assert (raised.value.code, raised.value.message) == (
            "upload_failed",
            email_mod.CLIENT_SENTENCE,
        )
        assert rig.fake.calls == []

    @pytest.mark.asyncio
    async def test_the_own_client_is_closed(self, rig, no_proxy_env):
        rig.write("report.pdf", "x")
        clients = []

        def made(origins):
            clients.append(
                httpx.AsyncClient(transport=httpx.MockTransport(rig.fake.store))
            )
            return clients[-1]

        with patch.object(email_mod, "upload_client", side_effect=made):
            await attach_email_file(
                workspace=rig.workspace,
                servers=rig.servers,
                path="report.pdf",
                server_factory=rig.fake.server,
                upload_origins=ORIGINS,
            )
            rig.fake.hook = lambda args: {"reason": "attachments_off"}
            with pytest.raises(AttachmentError):
                await attach_email_file(
                    workspace=rig.workspace,
                    servers=rig.servers,
                    path="report.pdf",
                    server_factory=rig.fake.server,
                    upload_origins=ORIGINS,
                )
        assert len(clients) == 2 and all(client.is_closed for client in clients)

    @pytest.mark.asyncio
    async def test_a_close_that_fails_keeps_the_outcome(self, rig, caplog):
        """An error when a client closes is logged by its type only: the ID
        of an uploaded file and the code of a refusal stay."""
        caplog.set_level(logging.WARNING)
        rig.write("report.pdf", "x")

        class FailingClose(httpx.AsyncClient):
            async def aclose(self):
                await super().aclose()
                raise RuntimeError("teardown of secret-host")

        def server(url):
            inner = rig.fake.server(url)

            async def close():
                await McpGatewayServer.close(inner)
                raise RuntimeError("teardown of secret-host")

            inner.close = close
            return inner

        def made(origins):
            return FailingClose(transport=httpx.MockTransport(rig.fake.store))

        with patch.object(email_mod, "upload_client", side_effect=made):
            attached = await rig.attach(server_factory=server, http=None)
            assert len(rig.fake.objects) == 1
            assert str(uuid.UUID(attached.attachment_id)) == attached.attachment_id
            rig.fake.hook = lambda args: {"reason": "attachment_type_blocked"}
            error = await rig.refused(server_factory=server, http=None)
        assert error.code == "attachment_type_blocked"
        logged = "\n".join(r.getMessage() for r in caplog.records)
        assert "did not close (RuntimeError)" in logged and "secret" not in logged


class TestChangedFiles:
    @pytest.mark.asyncio
    async def test_a_file_written_after_the_hash_fails_before_any_byte(self, rig):
        target = rig.write("report.pdf", "first")

        def rewrite(args):
            target.write_text("second state")

        rig.fake.hook = rewrite
        error = await rig.refused()
        assert error.code == "changed"
        assert rig.fake.uploads == []

    @pytest.mark.asyncio
    async def test_a_file_that_grows_over_the_bundle_limit_is_changed(self, rig):
        """The reopen checks the limit of a bundle file before it compares
        the file: the error is still a fixed sentence without the path."""
        target = rig.write("secret-name.pdf", "first")

        def grow(args):
            os.truncate(target, bundle.MAX_FILE_BYTES + 1)

        rig.fake.hook = grow
        error = await rig.refused("secret-name.pdf")
        assert error.code == "changed" and "secret" not in error.message
        assert rig.fake.uploads == []

    @pytest.mark.asyncio
    async def test_other_bytes_of_the_same_size_are_refused_by_the_link(
        self, rig, monkeypatch
    ):
        rig.write("report.pdf", "aaaa")
        real_open = email_mod._open
        opened = []

        def other_bytes(described):
            opened.append(described)
            handle = real_open(described)
            if len(opened) == 2:
                handle.close()
                import io

                return io.BytesIO(b"bbbb")
            return handle

        monkeypatch.setattr(email_mod, "_open", other_bytes)
        error = await rig.refused()
        assert error.code == "upload_failed" and "HTTP 400" in error.message
        assert rig.fake.objects == {}


def _fresh_clients(rig):
    """An upload client of the fake store for each attachment (the
    attachment closes its own client)."""
    return lambda origins: httpx.AsyncClient(
        transport=httpx.MockTransport(rig.fake.store)
    )


def _handler_context(rig, config=None, engine_config=None):
    engine = SimpleNamespace(
        current_mcp_servers=lambda: rig.servers, config=engine_config
    )
    return ToolContext(
        session_id="s1", workspace=rig.workspace, config=config, engine=engine
    )


class TestTheHandler:
    @pytest.mark.asyncio
    async def test_the_tool_attaches_and_gives_the_id(self, rig, external):
        rig.write("report.pdf", "x")
        ctx = _handler_context(rig, engine_config=_config())
        with (
            patch.object(email_mod, "_gateway_server", rig.fake.server),
            patch.object(email_mod, "upload_client", side_effect=_fresh_clients(rig)),
        ):
            result = await ATTACH_EMAIL_FILE_SPEC.handler(ctx, {"path": "report.pdf"})
        assert not result.is_error
        attachment_id = result.structured["attachment_id"]
        assert f"Attachment ID: {attachment_id}" in result.text_content
        assert "report" not in result.text_content
        assert result.structured == {
            "attachment_id": attachment_id,
            "media_type": "application/pdf",
            "size": 1,
        }

    @pytest.mark.asyncio
    async def test_the_tool_in_local_mode_is_a_configuration_error(
        self, rig, monkeypatch
    ):
        monkeypatch.setenv(AUTH_MODE_ENV, "local")
        rig.write("report.pdf", "x")
        result = await ATTACH_EMAIL_FILE_SPEC.handler(
            _handler_context(rig, engine_config=_config()), {"path": "report.pdf"}
        )
        assert (
            result.is_error
            and result.structured["error"]["code"] == "upload_origins_missing"
        )
        assert result.text_content.startswith("Not attached: ")

    @pytest.mark.asyncio
    async def test_a_reload_that_removes_the_origins_stops_a_running_session(
        self, rig, external
    ):
        """The context of a running session keeps the configuration of its
        start; the handler reads the configuration of the engine."""
        rig.write("report.pdf", "x")
        ctx = _handler_context(rig, config=_config(), engine_config=_config(()))
        with patch.object(email_mod, "_gateway_server", rig.fake.server):
            result = await ATTACH_EMAIL_FILE_SPEC.handler(ctx, {"path": "report.pdf"})
        assert (
            result.is_error
            and result.structured["error"]["code"] == "upload_origins_missing"
        )
        assert rig.fake.calls == []

    @pytest.mark.asyncio
    async def test_a_reload_that_moves_the_origin_refuses_the_old_one(
        self, rig, external
    ):
        rig.write("report.pdf", "x")
        ctx = _handler_context(
            rig,
            config=_config(),
            engine_config=_config(("https://new.store.example.test",)),
        )
        with (
            patch.object(email_mod, "_gateway_server", rig.fake.server),
            patch.object(email_mod, "upload_client", side_effect=_fresh_clients(rig)),
        ):
            result = await ATTACH_EMAIL_FILE_SPEC.handler(ctx, {"path": "report.pdf"})
        assert result.structured["error"]["code"] == "upload_origin_refused"
        assert rig.fake.uploads == []

    @pytest.mark.asyncio
    async def test_a_log_line_names_only_a_known_code(self, rig, external, caplog):
        caplog.set_level(logging.INFO)
        rig.write("report.pdf", "x")
        rig.fake.hook = lambda args: {"reason": "attachment_from_a_later_platform"}
        ctx = _handler_context(rig, engine_config=_config())
        with (
            patch.object(email_mod, "_gateway_server", rig.fake.server),
            patch.object(email_mod, "upload_client", side_effect=_fresh_clients(rig)),
        ):
            result = await ATTACH_EMAIL_FILE_SPEC.handler(ctx, {"path": "report.pdf"})
        assert result.structured["error"]["code"] == "other_refusal"
        logged = "\n".join(r.getMessage() for r in caplog.records)
        assert "Email attachment refused (other_refusal)" in logged
        for text in (logged, result.text_content, json.dumps(result.structured)):
            assert "later_platform" not in text


class TestTheAuditTrail:
    """The HTTP MCP endpoint records the call of attach_email_file with no
    argument and no result text."""

    @staticmethod
    async def _call(rig, tool: str, args: dict, ctx: ToolContext) -> tuple[list, Any]:
        from nerve.mcp_server.audit import build_audit_writer
        from nerve.mcp_server.server import build_mcp_server
        from tests.test_mcp_server import _invoke_call_tool

        events: list = []

        async def log_session_event(**kwargs):
            events.append(kwargs)

        async def resolver(rctx=None):
            return ctx

        server = build_mcp_server(
            build_default_registry(),
            ctx_resolver=resolver,
            audit_writer=build_audit_writer(
                SimpleNamespace(log_session_event=log_session_event)
            ),
        )
        with (
            patch.object(email_mod, "_gateway_server", rig.fake.server),
            patch.object(email_mod, "upload_client", side_effect=_fresh_clients(rig)),
        ):
            result = await _invoke_call_tool(server, tool, args)
        return events, result

    @pytest.mark.asyncio
    async def test_no_path_and_no_result_text_in_the_event(self, rig, external):
        from nerve.mcp_server.server import PAYLOAD_NOT_RECORDED

        rig.write("out/report.pdf", "x")
        ctx = _handler_context(rig, engine_config=_config())
        for hook in (None, lambda args: {"reason": "attachment_type_blocked"}):
            rig.fake.hook = hook
            events, result = await self._call(
                rig, ATTACH_TOOL, {"path": "out/report.pdf"}, ctx
            )
            (event,) = events
            details = event["details"]
            assert details["args"] == "{}" and details["result"] == PAYLOAD_NOT_RECORDED
            assert details["is_error"] is (hook is not None)
            assert "report" not in json.dumps(event, default=str)
            assert "report" not in json.dumps([block.text for block in result.content])

    @pytest.mark.asyncio
    async def test_a_schema_error_names_the_rule_and_not_the_value(
        self, rig, external, caplog
    ):
        """The message of the validator repeats the value; for this tool the
        error and the log line name only the rule. Other tools keep it."""
        caplog.set_level(logging.INFO)
        ctx = _handler_context(rig, engine_config=_config())
        _, result = await self._call(
            rig, ATTACH_TOOL, {"path": ["secret-name.pdf"]}, ctx
        )
        text = result.content[0].text
        assert result.is_error and "properties/path/type" in text
        logged = "\n".join(r.getMessage() for r in caplog.records)
        assert f"Invalid arguments for {ATTACH_TOOL}" in logged
        assert "secret" not in text and "secret" not in logged
        assert rig.fake.calls == []
        _, other = await self._call(
            rig, "publish_artifact", {"path": ["visible-name"], "title": "t"}, ctx
        )
        assert other.is_error and "visible-name" in other.content[0].text

    @pytest.mark.asyncio
    async def test_other_tools_keep_their_payload_in_the_event(self, rig):
        ctx = _handler_context(rig, engine_config=_config())
        events, _ = await self._call(rig, "list_sources", {}, ctx)
        (event,) = events
        assert (
            event["details"]["result"]
            != "(the arguments and the result of this tool are not recorded)"
        )


class TestNoLinkInAnyOutput:
    @pytest.mark.asyncio
    async def test_an_attachment_and_two_failures(self, rig, caplog, external):
        caplog.set_level(logging.DEBUG)
        rig.write("report.pdf", "x")
        ctx = _handler_context(rig, engine_config=_config())
        texts = []

        async def run():
            texts.append(
                json.dumps(
                    (
                        await ATTACH_EMAIL_FILE_SPEC.handler(
                            ctx, {"path": "report.pdf"}
                        )
                    ).content
                )
            )

        with (
            patch.object(email_mod, "_gateway_server", rig.fake.server),
            patch.object(email_mod, "upload_client", side_effect=_fresh_clients(rig)),
        ):
            await run()
            rig.fake.store_hook = lambda request: httpx.Response(
                403, text=str(request.url)
            )
            await run()
            rig.fake.store_hook = None
            rig.fake.change = lambda a: a.update(
                url="https://other.example.test" + a["url"][len(STORE) :]
            )
            await run()
        logged = "\n".join(
            f"{r.name} {r.getMessage()} {r.exc_text or ''}" for r in caplog.records
        )
        for signature in rig.fake.links:
            for text in (*texts, logged):
                assert signature not in text
        for text in (*texts, logged):
            assert "sig=" not in text and "/objects/" not in text
        # No file name in a log line.
        assert "report.pdf" not in logged
        # The records of the HTTP client, for the call of begin_attachment
        # and for the uploads, are emptied.
        from nerve.artifacts.publish import HIDDEN_RECORD_TEXT

        records = [
            r for r in caplog.records if r.name.split(".")[0] in ("httpx", "httpcore")
        ]
        assert len(records) >= 5
        assert all(r.getMessage() == HIDDEN_RECORD_TEXT for r in records)

    @staticmethod
    def _store(status: int, seen: list):
        import threading
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

        class Store(BaseHTTPRequestHandler):
            def do_PUT(self):
                seen.append(
                    {name.lower(): value for name, value in self.headers.items()}
                )
                self.rfile.read(int(self.headers.get("Content-Length") or 0))
                body = f"<Error>denied {self.path} {self.headers}</Error>".encode()
                self.send_response(status)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Store)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        return server, f"http://127.0.0.1:{server.server_address[1]}"

    @pytest.mark.asyncio
    async def test_the_put_on_the_wire_has_exactly_the_headers_of_the_link(
        self, rig, no_proxy_env
    ):
        """A real HTTP target on a free port of this machine (a loopback
        origin needs no relay): the transport adds no header but Host."""
        seen: list = []
        server, store = self._store(200, seen)
        rig.write("report.pdf", "x")
        rig.fake.change = lambda a: a.update(url=a["url"].replace(STORE, store, 1))
        try:
            await attach_email_file(
                workspace=rig.workspace,
                servers=rig.servers,
                path="report.pdf",
                server_factory=rig.fake.server,
                upload_origins=email_mod.allowed_upload_origins([store]),
            )
        finally:
            server.shutdown()
        (headers,) = seen
        assert set(headers) == PUT_HEADERS
        assert headers["host"] == store.removeprefix("http://")

    @pytest.mark.asyncio
    async def test_no_record_of_httpx_or_httpcore_holds_the_link(
        self, rig, caplog, no_proxy_env
    ):
        """A real HTTP target, so that the transport (httpcore) runs and logs,
        not a mock."""
        seen: list = []
        server, store = self._store(403, seen)
        rig.write("report.pdf", "x")
        rig.fake.change = lambda a: a.update(url=a["url"].replace(STORE, store, 1))
        for name in ("", "httpx", "httpcore", "httpcore.http11", "httpcore.connection"):
            caplog.set_level(logging.DEBUG, logger=name or None)
        try:
            with pytest.raises(AttachmentError) as raised:
                await attach_email_file(
                    workspace=rig.workspace,
                    servers=rig.servers,
                    path="report.pdf",
                    server_factory=rig.fake.server,
                    upload_origins=email_mod.allowed_upload_origins([store]),
                )
        finally:
            server.shutdown()
        assert raised.value.code == "upload_failed"
        logged = "\n".join(
            f"{r.name} {r.getMessage()} {r.exc_text or ''}" for r in caplog.records
        )
        for signature in rig.fake.links:
            assert signature not in logged
        assert "sig=" not in logged and "/objects/" not in logged
        records = [
            r for r in caplog.records if r.name.split(".")[0] in ("httpx", "httpcore")
        ]
        from nerve.artifacts.publish import HIDDEN_RECORD_TEXT

        assert records and all(r.getMessage() == HIDDEN_RECORD_TEXT for r in records)

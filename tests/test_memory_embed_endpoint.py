"""memory.embed_base_url / memory.embed_api_key: the memU embeddings endpoint."""

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from nerve.config import ConfigError, MemoryConfig, NerveConfig


def _config(memory: dict, **top) -> NerveConfig:
    return NerveConfig.from_dict({"memory": memory, **top})


def test_defaults_are_openai_and_the_top_level_key():
    cfg = _config({}, openai_api_key="sk-openai")
    assert cfg.embedding_base_url == "https://api.openai.com/v1"
    assert cfg.embedding_api_key == "sk-openai"


def test_explicit_endpoint_and_key_win():
    cfg = _config(
        {"embed_base_url": "https://gw.example.com/v1/", "embed_api_key": "gw-key"},
        openai_api_key="sk-openai",
    )
    assert cfg.embedding_base_url == "https://gw.example.com/v1"
    assert cfg.embedding_api_key == "gw-key"


def test_endpoint_key_alone_turns_embeddings_on():
    cfg = _config({"embed_base_url": "https://gw.example.com/v1", "embed_api_key": "gw-key"})
    assert cfg.embedding_api_key == "gw-key"


def test_no_key_means_no_embeddings():
    assert _config({}).embedding_api_key == ""


@pytest.mark.parametrize("url", ["ftp://gw.example.com", "https://user:pw@gw.example.com/v1", "not a url"])
def test_invalid_endpoint_is_refused(url):
    with pytest.raises(ConfigError):
        MemoryConfig.from_dict({"embed_base_url": url})


class _EmbedRecorder(BaseHTTPRequestHandler):
    seen: list[tuple[str, str]] = []

    def do_POST(self) -> None:  # noqa: N802 - the http.server name
        body = json.loads(self.rfile.read(int(self.headers.get("content-length", "0"))))
        type(self).seen.append((self.path, self.headers.get("authorization", "")))
        n = len(body["input"]) if isinstance(body["input"], list) else 1
        data = json.dumps({
            "object": "list", "model": body["model"],
            "data": [{"object": "embedding", "index": i, "embedding": [0.1, 0.2]} for i in range(n)],
            "usage": {"prompt_tokens": 1, "total_tokens": 1},
        }).encode()
        self.send_response(200)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *args) -> None:
        pass


@pytest.fixture
def embed_endpoint(monkeypatch):
    for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"):
        monkeypatch.delenv(name, raising=False)
    _EmbedRecorder.seen = []
    server = ThreadingHTTPServer(("127.0.0.1", 0), _EmbedRecorder)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_address[1]}/gw/v1"
    finally:
        server.shutdown()


@pytest.mark.asyncio
async def test_memu_embedding_client_sends_to_the_endpoint_with_its_key(embed_endpoint):
    from memu.llm.openai_sdk import OpenAISDKClient

    cfg = _config(
        {"embed_base_url": embed_endpoint, "embed_api_key": "gw-key",
         "embed_model": "text-embedding-3-small"},
        openai_api_key="sk-openai",
    )
    # The base URL and key the memU bridge gives its embedding profile.
    client = OpenAISDKClient(
        base_url=cfg.embedding_base_url, api_key=cfg.embedding_api_key,
        chat_model="m", embed_model=cfg.memory.embed_model,
    )
    vectors, _ = await client.embed(["hello"])
    assert vectors == [[0.1, 0.2]]
    assert _EmbedRecorder.seen == [("/gw/v1/embeddings", "Bearer gw-key")]


def test_memu_bridge_decides_embeddings_from_the_resolved_key():
    """The bridge reads the embeddings key only through ``embedding_api_key``:
    a direct ``openai_api_key`` check would ignore ``memory.embed_api_key``."""
    source = (Path(__file__).parent.parent / "nerve/memory/memu_bridge.py").read_text()
    assert "openai_api_key" not in source
    assert "api.openai.com" not in source


def test_onboarding_text_names_the_embeddings_endpoint():
    from nerve.onboarding_environment import _memory_text

    cfg = _config({"embed_base_url": "https://gw.example.com/v1", "embed_api_key": "gw-key"})
    assert _memory_text(cfg, {}).startswith("memU; embeddings on (through gw.example.com)")
    assert "embeddings off" in _memory_text(_config({"embed_base_url": "https://gw.example.com/v1"}), {})
    key_alone = _config({"embed_api_key": "gw-key"}, openai_api_key="sk-openai")
    assert _memory_text(key_alone, {}).startswith("memU; embeddings on (key memory.embed_api_key)")


def test_doctor_reports_the_endpoint_and_warns_on_a_half_configuration(tmp_path):
    from nerve.cli import doctor_report

    def report(memory, **top):
        return doctor_report(_config(memory, workspace=str(tmp_path), **top))

    ok = report({"embed_base_url": "https://gw.example.com/v1", "embed_api_key": "gw-key-1234"})
    assert "[OK] Embeddings: https://gw.example.com/v1, memory.embed_api_key ...1234" in ok
    assert "[WARN] memory.embed_api_key is set without memory.embed_base_url" in report(
        {"embed_api_key": "gw-key-1234"})
    assert "[WARN] memory.embed_base_url is set but no embeddings key" in report(
        {"embed_base_url": "https://gw.example.com/v1"})

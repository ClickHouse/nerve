"""memory.embed_base_url / memory.embed_api_key: the memU embeddings endpoint."""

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

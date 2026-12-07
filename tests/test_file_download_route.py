"""``GET /api/files/download`` sends a workspace file as an attachment.

The chat shows an image that the agent sends in an ``<img>`` element, where
an SVG file runs no script. The same URL opened in a browser tab must not
show the SVG as a document of the panel's origin, where a script in it could
read the session token from ``localStorage``. ``Content-Disposition:
attachment`` makes the browser save the file.
"""

from __future__ import annotations

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import nerve.config as cfg
from nerve.config import NerveConfig

_SVG = '<svg xmlns="http://www.w3.org/2000/svg"><script>alert(1)</script></svg>\n'


@pytest.fixture
def ws(tmp_path, monkeypatch):
    ws = tmp_path / "ws"
    ws.mkdir()
    monkeypatch.setattr(cfg, "_config", NerveConfig(workspace=ws))
    return ws


@pytest.fixture
def client(ws, bypass_auth):
    from nerve.gateway.routes.files import router

    app = FastAPI()
    app.include_router(router)
    bypass_auth(app)
    return TestClient(app)


def test_an_svg_file_is_an_attachment(client, ws):
    (ws / "shots").mkdir()
    (ws / "shots" / "chart.svg").write_text(_SVG)

    r = client.get("/api/files/download", params={"path": str(ws / "shots" / "chart.svg")})

    assert r.status_code == 200
    assert r.headers["content-type"].startswith("image/svg+xml")
    disposition = r.headers["content-disposition"]
    assert disposition.split(";")[0].strip() == "attachment"
    assert 'filename="chart.svg"' in disposition
    assert r.text == _SVG


def test_an_excluded_file_is_not_found(client, ws, monkeypatch):
    from nerve.config import FilesConfig

    cfg._config.files = FilesConfig(exclude=["secrets"])
    (ws / "secrets").mkdir()
    (ws / "secrets" / "token.txt").write_text("x")
    (ws / "notes.txt").write_text("y")
    (ws / ".git").mkdir()
    (ws / ".git" / "config").write_text("z")

    assert client.get("/api/files/download", params={"path": str(ws / "secrets" / "token.txt")}).status_code == 404
    assert client.get("/api/files/download", params={"path": str(ws / ".git" / "config")}).status_code == 404
    assert client.get("/api/files/download", params={"path": str(ws / "notes.txt")}).status_code == 200


def test_a_symlink_to_an_excluded_file_is_not_found(client, ws):
    from nerve.config import FilesConfig

    cfg._config.files = FilesConfig(exclude=["secrets"])
    (ws / "secrets").mkdir()
    (ws / "secrets" / "token.txt").write_text("x")
    (ws / "link.txt").symlink_to(ws / "secrets" / "token.txt")

    assert client.get("/api/files/download", params={"path": str(ws / "link.txt")}).status_code == 404


def test_a_symlink_before_dotdot_cannot_reach_an_excluded_file(client, ws):
    from nerve.config import FilesConfig

    cfg._config.files = FilesConfig(exclude=["secrets"])
    (ws / "secrets" / "sub").mkdir(parents=True)
    (ws / "secrets" / "token.txt").write_text("x")
    (ws / "token.txt").write_text("decoy")
    (ws / "L").symlink_to(ws / "secrets" / "sub")

    # Lexically <ws>/token.txt, but it resolves to secrets/token.txt.
    r = client.get("/api/files/download", params={"path": f"{ws}/L/../token.txt"})
    assert r.status_code == 404
    assert client.get("/api/files/download", params={"path": str(ws / "token.txt")}).text == "decoy"


def test_configured_workspace_symlink_keeps_excluded_request_name(client, ws):
    from nerve.config import FilesConfig

    configured = ws.with_name("workspace-link")
    configured.symlink_to(ws, target_is_directory=True)
    cfg._config.workspace = configured
    cfg._config.files = FilesConfig(exclude=["hidden/"])

    allowed = ws / "allowed"
    allowed.mkdir()
    (allowed / "image.png").write_bytes(b"image")
    (ws / "hidden").symlink_to(allowed, target_is_directory=True)

    for root in (configured, ws):
        rejected = client.get("/api/files/download", params={"path": str(root / "hidden" / "image.png")})
        assert rejected.status_code == 404

        available = client.get("/api/files/download", params={"path": str(root / "allowed" / "image.png")})
        assert available.status_code == 200
        assert available.content == b"image"

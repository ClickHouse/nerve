"""``GET /api/files/download`` keeps files attached unless a raster preview is requested.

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


@pytest.mark.parametrize("inline", [False, True])
def test_an_svg_file_is_an_attachment(client, ws, inline):
    (ws / "shots").mkdir()
    (ws / "shots" / "chart.svg").write_text(_SVG)

    r = client.get(
        "/api/files/download", params={"path": str(ws / "shots" / "chart.svg"), "inline": inline},
    )

    assert r.status_code == 200
    assert r.headers["content-type"].startswith("image/svg+xml")
    disposition = r.headers["content-disposition"]
    assert disposition.split(";")[0].strip() == "attachment"
    assert 'filename="chart.svg"' in disposition
    assert r.text == _SVG


def test_an_image_can_be_opened_inline_or_downloaded_as_an_attachment(client, ws):
    image = ws / "chart.png"
    image.write_bytes(b"\x89PNG\r\n\x1a\n")
    params = {"path": str(image)}

    preview = client.get("/api/files/download", params={**params, "inline": "1"})
    assert preview.status_code == 200 and preview.content == image.read_bytes()
    assert preview.headers["content-type"] == "image/png"
    assert preview.headers["content-disposition"] == 'inline; filename="chart.png"'
    assert preview.headers["x-content-type-options"] == "nosniff"
    assert "sandbox" in preview.headers["content-security-policy"]

    download = client.get("/api/files/download", params=params)
    assert download.headers["content-disposition"] == 'attachment; filename="chart.png"'


def test_an_image_alias_uses_its_visible_name_for_inline_preview(client, ws):
    image = ws / "asset"
    image.write_bytes(b"\x89PNG\r\n\x1a\n")
    alias = ws / "chart.png"
    alias.symlink_to(image)

    response = client.get("/api/files/download", params={"path": str(alias), "inline": "1"})
    assert response.status_code == 200 and response.content == image.read_bytes()
    assert response.headers["content-type"] == "image/png"
    assert response.headers["content-disposition"] == 'inline; filename="chart.png"'
    assert response.headers["x-content-type-options"] == "nosniff"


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

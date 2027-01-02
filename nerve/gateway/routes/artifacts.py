"""Artifact routes: the Publish button of the Preview tab, and the list of
what this agent published.

``POST /api/artifacts/publish`` publishes the bundle of a workspace path
for the person who clicks. It runs the handler of the tool
``publish_artifact`` through the registry, with the person as the actor
and the cause, so the button and the tool have one code path
(``nerve/artifacts/publish.py``).

``GET /api/artifacts`` lists the artifacts that this handler published, with
the path of each one. The platform does not know the paths, and Nerve does not
know when an artifact is removed on the platform.

The router is registered only in external mode with ``artifacts.publish``
on; the web UI learns of it from ``GET /api/auth/me`` (``artifacts``).
Errors are ``{"detail": {"code": "<code>", "message": "<sentence>"}}``.
No answer has an upload link.
"""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field

from nerve.artifacts.bundle import BundleError, bundle_path
from nerve.artifacts.publish import (
    INVALID_ARGUMENTS,
    PLATFORM_BUSY,
    PLATFORM_ERROR,
    PLATFORM_UNAVAILABLE,
    PUBLISH_TOOL,
    SERVER_MISSING,
    SERVER_REFUSED,
    UPLOAD_FAILED,
    UPLOAD_ORIGIN_REFUSED,
    UPLOAD_ORIGINS_MISSING,
)
from nerve.config import get_config
from nerve.gateway.auth import require_auth
from nerve.gateway.routes._deps import build_route_tool_context, get_deps, get_tool_registry
from nerve.gateway.routes.tasks import Refused, RefusedOrText
from nerve.identity import Actor

router = APIRouter()

# The HTTP status of a publish that did not end, by its code. A refusal of
# the bundle is always 422 (also its ``not_found``: a path that does not
# exist); 404 ``not_found`` is the platform's word for an unknown artifact.
# Every other code (a refusal of the platform) is 422.
_STATUS = {
    INVALID_ARGUMENTS: 400,
    SERVER_MISSING: 409,
    SERVER_REFUSED: 409,
    PLATFORM_BUSY: 503,
    PLATFORM_UNAVAILABLE: 503,
    PLATFORM_ERROR: 502,
    UPLOAD_FAILED: 502,
    UPLOAD_ORIGIN_REFUSED: 502,
    UPLOAD_ORIGINS_MISSING: 409,
    "not_found": 404,
}


def publish_error_status(code: str, bundle: bool) -> int:
    """The HTTP status of a publish that did not end, by its code: 422 for
    every refusal of the bundle."""
    return 422 if bundle else _STATUS.get(code, 422)


class PublishRequest(BaseModel):
    path: str
    title: str
    artifact_id: str | None = None


class ArtifactRefusal(BaseModel):
    """Why a preview or a publish is not possible."""

    code: str = Field(description="The codes are in docs/api.md. The platform can add one")
    message: str = Field(description="A sentence for a person")


class PublishFault(BaseModel):
    type: str
    loc: list[str | int]
    msg: str
    ctx: dict[str, Any] | None = None


class PublishInvalid(BaseModel):
    detail: ArtifactRefusal | list[PublishFault] = Field(
        description="A list when the body does not have the fields of the request",
    )


class PublishedArtifact(BaseModel):
    artifact_id: str
    version: int
    viewer_url: str
    expires_at: str
    title: str
    changed_after: bool = Field(
        description="A file changed after the publish read it: the version has the earlier state",
    )


class Artifact(BaseModel):
    """The highest version of an artifact that this agent published."""

    artifact_id: str
    path: str = Field(description="The path of the bundle, relative to the workspace")
    title: str
    version: int
    viewer_url: str
    expires_at: str
    published_at: str
    session_id: str | None = Field(
        description="The session that published it, null for the Publish button. It can be deleted",
    )


class ArtifactList(BaseModel):
    artifacts: list[Artifact]


@router.get("/api/artifacts", responses={200: {"model": ArtifactList}})
async def list_artifacts(path: str | None = None, actor: Actor = Depends(require_auth)):
    """The artifacts that this agent published, the last publish first, or
    only those of the bundle of ``path``. An artifact past its end date is not
    in the list. One that was removed on the platform can be.

    The route exists only in external mode with ``artifacts.publish`` on."""
    if path is not None:
        try:
            path = bundle_path(get_config().workspace, path)
        except BundleError:  # no artifact can come from this path
            return {"artifacts": []}
    return {"artifacts": await get_deps().db.list_published_artifacts(path)}


@router.post("/api/artifacts/publish", responses={
    200: {"model": PublishedArtifact},
    400: {"model": RefusedOrText[ArtifactRefusal]},
    404: {"model": Refused[ArtifactRefusal]},
    409: {"model": Refused[ArtifactRefusal]},
    422: {"model": PublishInvalid},
    502: {"model": Refused[ArtifactRefusal]},
    503: {"model": RefusedOrText[ArtifactRefusal]},
})
async def publish(body: PublishRequest, actor: Actor = Depends(require_auth)):
    """Publish the bundle of ``path`` with ``title`` (a new version of
    ``artifact_id`` when it is given).

    The route exists only in external mode with ``artifacts.publish`` on."""
    spec = get_tool_registry().get(PUBLISH_TOOL)
    if spec is None:  # pragma: no cover - the registry always has the tool
        raise HTTPException(status_code=404, detail={"code": "not_found", "message": "Publish is off."})
    args = {"path": body.path, "title": body.title}
    if body.artifact_id:
        args["artifact_id"] = body.artifact_id
    result = await spec.handler(build_route_tool_context(actor=actor), args)
    structured = result.structured or {}
    if result.is_error:
        error = structured.get("error") or {}
        code = str(error.get("code") or PLATFORM_ERROR)
        message = str(error.get("message") or "The publish did not end.")
        status = publish_error_status(code, error.get("bundle") is True)
        raise HTTPException(status_code=status, detail={"code": code, "message": message})
    return structured

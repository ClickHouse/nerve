"""Chat share routes: share a chat, or one answer of it, as an artifact.

``GET /api/sessions/{session_id}/shares`` lists the shares of a chat,
``POST /api/sessions/{session_id}/shares/prepare`` tells the person what a
share holds, and ``POST /api/sessions/{session_id}/shares`` makes the share:
a new artifact, or a new version of the artifact of the earlier share of the
same chat or answer (``nerve/artifacts/chat_share.py``).

The router is registered only where the Publish button exists: external
mode with ``artifacts.publish`` on. Any member of the agent may share any
chat; only a person shares (a system or MCP token gets 403
``person_required``). The person is the actor and the publisher. The body
of a share is read only up to ``MAX_SHARE_BODY_BYTES``, the body of a
prepare up to ``MAX_PREPARE_BODY_BYTES``, and only after the person check.
Errors are
``{"detail": {"code": "<code>", "message": "<sentence>"}}``.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator, Hashable
from contextlib import asynccontextmanager
from typing import Any, TypeVar

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from pydantic import BaseModel, ValidationError

from nerve.artifacts import chat_share
from nerve.artifacts.chat_share import (
    MAX_PICTURE_BYTES,
    MAX_SHARE_PICTURE_TOTAL_BYTES,
    MAX_SHARE_PICTURES,
    PERSON_REQUIRED,
    PERSON_REQUIRED_SENTENCE,
    TOO_LARGE,
    ShareError,
    prepare_share,
    publish_share,
)
from nerve.artifacts.bundle import MIB
from nerve.artifacts.publish import PublishError, publish_settings
from nerve.gateway.auth import require_auth
from nerve.gateway.routes._deps import get_deps
from nerve.gateway.routes.artifacts import publish_error_status
from nerve.identity import Actor

router = APIRouter()


class _KeyedLocks:
    """One lock for each key, kept while a request holds or waits for it."""

    def __init__(self) -> None:
        self._locks: dict[Hashable, tuple[asyncio.Lock, int]] = {}

    @asynccontextmanager
    async def hold(self, key: Hashable) -> AsyncIterator[None]:
        lock, users = self._locks.get(key) or (asyncio.Lock(), 0)
        self._locks[key] = (lock, users + 1)
        try:
            async with lock:
                yield
        finally:
            lock, users = self._locks[key]
            if users == 1:
                del self._locks[key]
            else:
                self._locks[key] = (lock, users - 1)


# One share at a time for each chat or answer: a second request waits.
_share_locks = _KeyedLocks()


class PrepareBody(BaseModel):
    message_id: int | None = None


class PictureBody(BaseModel):
    kind: str
    source: str
    svg: str


class ShareBody(BaseModel):
    message_id: int | None = None
    title: str
    pictures: list[PictureBody] = []


def _error(code: str, message: str, status: int) -> HTTPException:
    return HTTPException(status_code=status, detail={"code": code, "message": message})


def _share_error(e: ShareError) -> HTTPException:
    return _error(e.code, e.message, e.status)


def _require_person(actor: Actor) -> None:
    if not actor.is_human:
        raise _error(PERSON_REQUIRED, PERSON_REQUIRED_SENTENCE, 403)


#: The largest body of a prepare: a message id in JSON.
MAX_PREPARE_BODY_BYTES = 64 * 1024

_Body = TypeVar("_Body", bound=BaseModel)


def _body_too_large(limit: int) -> HTTPException:
    size = f"{limit // MIB} MiB" if limit >= MIB else f"{limit // 1024} KiB"
    return _error(TOO_LARGE, f"The request is larger than {size}. A share takes at most that.", 413)


async def _bounded_body(request: Request, limit: int, model: type[_Body]) -> _Body:
    """The JSON body of a request as ``model``: refused with 413 by its
    ``Content-Length`` before any byte is read, and read only up to
    ``limit`` bytes when it has no length (a chunked body)."""
    try:
        length = int(request.headers.get("content-length", ""))
    except ValueError:
        length = None
    if length is not None and length > limit:
        raise _body_too_large(limit)
    chunks: list[bytes] = []
    size = 0
    async for chunk in request.stream():
        size += len(chunk)
        if size > limit:
            raise _body_too_large(limit)
        chunks.append(chunk)
    try:
        value: Any = json.loads(b"".join(chunks))
    except (ValueError, RecursionError):
        raise _error("invalid_arguments", "The body is not valid JSON.", 400) from None
    try:
        return model.model_validate(value)
    except ValidationError as e:
        raise RequestValidationError(e.errors(include_url=False, include_context=False)) from None


def _existing(record: dict | None) -> dict | None:
    if record is None:
        return None
    return {key: record[key] for key in ("artifact_id", "version", "viewer_url", "title")}


@router.get("/api/sessions/{session_id}/shares")
async def list_shares(session_id: str, actor: Actor = Depends(require_auth)):
    """The shares of a chat: the share of the whole chat (``message_id``
    null) and the shares of answers, each with its artifact and last
    version."""
    db = get_deps().db
    if await db.get_session(session_id) is None:
        raise _error("session_not_found", "The chat does not exist.", 404)
    return {"shares": [
        {key: share[key] for key in ("message_id", "artifact_id", "version", "viewer_url", "title", "updated_at")}
        for share in await db.list_chat_shares(session_id)
    ]}


@router.post("/api/sessions/{session_id}/shares/prepare")
async def prepare(session_id: str, request: Request, actor: Actor = Depends(require_auth)):
    """What a share of the chat (``message_id`` null) or of one answer
    holds: the default title, the earlier share, the counts, what is left
    out, the names that people see, what looks like a credential, and the
    diagrams and charts for the browser to draw (the body of
    :class:`PrepareBody`)."""
    _require_person(actor)
    body = await _bounded_body(request, MAX_PREPARE_BODY_BYTES, PrepareBody)
    deps = get_deps()
    try:
        prepared = await prepare_share(
            deps.db, workspace=deps.engine.config.workspace, session_id=session_id,
            message_id=body.message_id, shared_by=actor.actor_id, exclude=deps.engine.config.files.patterns,
        )
    except ShareError as e:
        raise _share_error(e) from None
    return {
        "title": prepared.title,
        "existing": _existing(await deps.db.get_chat_share(session_id, body.message_id)),
        "counts": prepared.counts,
        "left_out": prepared.left_out,
        "names": prepared.names,
        "warnings": prepared.warnings,
        "pictures": [{"kind": f.kind, "source": f.source} for f in prepared.pictures],
        "limits": {
            "max_pictures": MAX_SHARE_PICTURES, "max_picture_bytes": MAX_PICTURE_BYTES,
            "max_picture_total_bytes": MAX_SHARE_PICTURE_TOTAL_BYTES,
        },
    }


@router.post("/api/sessions/{session_id}/shares")
async def share(session_id: str, request: Request, actor: Actor = Depends(require_auth)):
    """Share the chat (``message_id`` null) or one answer with ``title``
    and the pictures that the browser drew (the body of :class:`ShareBody`).
    The export runs again now. With an earlier share, a new version of its
    artifact; when the platform does not know that artifact any more, a new
    artifact (``new_artifact``)."""
    _require_person(actor)
    body = await _bounded_body(request, chat_share.MAX_SHARE_BODY_BYTES, ShareBody)
    deps = get_deps()
    engine = deps.engine
    async with _share_locks.hold((session_id, body.message_id)):
        record = await deps.db.get_chat_share(session_id, body.message_id)
        try:
            shared = await publish_share(
                deps.db,
                workspace=engine.config.workspace,
                session_id=session_id,
                message_id=body.message_id,
                title=body.title,
                pictures=body.pictures,
                shared_by=actor.actor_id,
                artifact_id=record["artifact_id"] if record else None,
                servers=engine.current_mcp_servers(),
                upload_origins=publish_settings(engine.config).upload_origins,
                exclude=engine.config.files.patterns,
            )
        except ShareError as e:
            raise _share_error(e) from None
        except PublishError as e:
            raise _error(e.code, e.message, publish_error_status(e.code, e.bundle)) from None
        published = shared.published
        saved = await deps.db.save_chat_share(
            session_id, body.message_id, artifact_id=published.artifact_id, version=published.version,
            viewer_url=published.viewer_url, title=published.title, shared_by=actor.actor_id,
        )
    if not saved:
        raise _error("session_not_found", "The chat does not exist.", 404)
    return {
        "message_id": body.message_id,
        "artifact_id": published.artifact_id,
        "version": published.version,
        "viewer_url": published.viewer_url,
        "expires_at": published.expires_at,
        "title": published.title,
        "changed_after": published.changed_after,
        "new_artifact": shared.new_artifact,
    }

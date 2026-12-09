"""Chat share routes: share a chat, or one answer of it, as an artifact.

``GET /api/sessions/{session_id}/shares`` lists the shares of a chat,
``POST /api/sessions/{session_id}/shares/prepare`` tells the person what a
share holds, and ``POST /api/sessions/{session_id}/shares`` makes the share:
a new artifact, or a new version of the artifact of the earlier share of the
same chat or answer (``nerve/artifacts/chat_share.py``).

The router is registered only where the Publish button exists: external
mode with ``artifacts.publish`` on. Any member of the agent may share any
chat. The person is the actor and the publisher. Errors are
``{"detail": {"code": "<code>", "message": "<sentence>"}}``.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Hashable
from contextlib import asynccontextmanager

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel

from nerve.artifacts.chat_share import (
    MAX_PICTURE_BYTES,
    MAX_SHARE_PICTURES,
    ShareError,
    prepare_share,
    publish_share,
)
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
async def prepare(session_id: str, body: PrepareBody, actor: Actor = Depends(require_auth)):
    """What a share of the chat (``message_id`` null) or of one answer
    holds: the default title, the earlier share, the counts, what is left
    out, the names that people see, what looks like a credential, and the
    diagrams and charts for the browser to draw."""
    deps = get_deps()
    try:
        prepared = await prepare_share(
            deps.db, workspace=deps.engine.config.workspace, session_id=session_id,
            message_id=body.message_id, shared_by=actor.actor_id,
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
        "limits": {"max_pictures": MAX_SHARE_PICTURES, "max_picture_bytes": MAX_PICTURE_BYTES},
    }


@router.post("/api/sessions/{session_id}/shares")
async def share(session_id: str, body: ShareBody, actor: Actor = Depends(require_auth)):
    """Share the chat (``message_id`` null) or one answer with ``title``
    and the pictures that the browser drew. The export runs again now. With
    an earlier share, a new version of its artifact; when the platform does
    not know that artifact any more, a new artifact (``new_artifact``)."""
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

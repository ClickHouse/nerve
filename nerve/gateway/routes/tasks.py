"""Task routes."""

from __future__ import annotations

import asyncio
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field, RootModel, StrictInt

from nerve.agent.plan_service import TaskNotFound, TaskStartRefused, start_task
from nerve.agent.session_options import SessionOptionsError
from nerve.agent.streaming import emit_task_event
from nerve.agent.tools.handlers.tasks import INVALID_RELATION
from nerve.config import ensure_path_not_tracked_config, get_config
from nerve.db.task_relations import RelationRefused
from nerve.db.task_statuses import STATUS_NAME_RE, TERMINAL_STATUS, normalize_color
from nerve.db.tasks import KEEP
from nerve.gateway.auth import require_auth
from nerve.gateway.routes._deps import (
    build_route_tool_context,
    get_deps,
    get_tool_registry,
)
from nerve.identity import Actor, attribution_for
from nerve.tasks.files import write_task_file
from nerve.tasks.links import pull_requests
from nerve.tasks.locks import task_mutation

router = APIRouter(dependencies=[Depends(require_auth)])

# ``task_events.actor`` for a change made through these routes: the origin of
# the change. The person who made it is in ``task_events.actor_id``.
_ROUTE_ORIGIN = "web"


class TaskCreateRequest(BaseModel):
    title: str
    content: str = ""
    source: str = "manual"
    source_url: str = ""
    deadline: str = ""
    tags: str = ""
    status: str = ""
    confirm_duplicate: bool = False
    parent: str = ""
    waits_for: list[str] = []


class TaskUpdateRequest(BaseModel):
    """Partial task edit.

    ``deadline`` and ``tags`` are ``None``-by-default rather than
    ``""``-by-default: the handler reads them by *presence*, so omitting
    the key leaves the field alone while sending an empty string clears
    it. The remaining fields keep truthiness semantics — there is no
    meaningful "clear" for a title, a status, or an appended note.
    ``parent`` and ``waits_for`` are read by presence too: ``""`` removes the
    parent, and ``waits_for`` is the full list.

    With ``expect_revision``, the edit is written only while the row still
    has that ``revision``.
    """

    status: str = ""
    note: str = ""
    content: str = ""
    title: str = ""
    deadline: str | None = None
    tags: str | None = None
    parent: str | None = None
    waits_for: list[str] | None = None
    expect_revision: StrictInt | None = None


class TaskMoveRequest(BaseModel):
    """Place a task in a lane, relative to its new neighbours.

    ``before_id`` is the card that ends up directly above the moved task,
    ``after_id`` the one directly below; omit both to append to the lane.
    Ranks are resolved server-side from these anchors — see
    :meth:`nerve.db.tasks.TaskStore.move_task`.
    """

    status: str | None = None
    before_id: str | None = None
    after_id: str | None = None


class TaskStartRequest(BaseModel):
    """``backend`` and ``model``: both or neither, as for a plan approval."""

    backend: str | None = None
    model: str | None = None
    note: str = ""


class TaskCommentRequest(BaseModel):
    body: str


class TaskStatusCreateRequest(BaseModel):
    name: str
    label: str = ""
    color: str = ""
    description: str = ""


class TaskStatusUpdateRequest(BaseModel):
    label: str | None = None
    color: str | None = None
    description: str | None = None
    sort_order: int | None = None


# The answers. The routes name them with ``responses``, not ``response_model``:
# FastAPI then writes them into docs/openapi.json and leaves the answer as it
# is. tests/conftest.py checks that each answer fits its model.


class TaskPullRequest(BaseModel):
    """A pull request as Nerve read it from GitHub the last time, at ``seen_at``."""

    url: str
    repo: str
    number: int
    state: Literal["draft", "open", "merged", "closed"] | None
    review: Literal["approved", "changes_requested", "review_required"] | None
    checks_failed: int
    checks_running: int
    seen_at: str | None
    error: Literal["no_access", "gh_unavailable"] | None


class TaskLink(TaskPullRequest):
    title: str | None
    role: Literal["closes", "related"] | None
    found_by: Literal["note", "source", "chat", "tool", "old"]


class TaskWait(BaseModel):
    """The task waits for another task to be done."""

    task_id: str
    title: str


class TaskPullRequestWait(BaseModel):
    """The task waits for the merge of a pull request."""

    url: str
    repo: str
    number: int
    state: Literal["draft", "open", "merged", "closed"] | None
    error: Literal["no_access", "gh_unavailable"] | None


class TaskRelative(BaseModel):
    id: str
    title: str
    status: str


class Task(BaseModel):
    """The row of a task. The text is only in ``TaskDetail``.

    ``pull_requests`` are the ones that the task ends with, by number.
    ``waits_for`` has the waits that are not over, the oldest first.
    """

    id: str
    file_path: str
    title: str
    status: str
    source: str | None
    source_url: str | None
    deadline: str | None
    created_at: str
    updated_at: str
    escalation_level: int
    last_reminded_at: str | None
    tags: str
    position: float
    revision: int
    comment_count: int
    created_session_id: str | None
    created_session_title: str | None
    pull_requests: list[TaskPullRequest]
    parent_id: str | None
    subtasks_done: int
    subtasks_total: int
    waits_for: list[TaskWait | TaskPullRequestWait]


class TaskSession(BaseModel):
    id: str
    title: str
    relation: Literal["created", "implemented", "updated"]


class TaskDetail(Task):
    content: str
    sessions: list[TaskSession]
    links: list[TaskLink]
    parent: TaskRelative | None
    subtasks: list[TaskRelative]
    created_by_actor_id: str | None


class TaskStatus(BaseModel):
    name: str
    label: str
    color: str
    description: str
    is_system: int
    sort_order: int
    created_at: str | None


class TaskLane(BaseModel):
    status: str
    total: int
    tasks: list[Task]


class TaskBoard(BaseModel):
    statuses: list[TaskStatus]
    lanes: list[TaskLane]
    status_since: dict[str, str]


class SimilarTask(BaseModel):
    id: str
    title: str
    status: str
    deadline: str
    similarity: float
    shared: list[str]
    shared_identifiers: list[str]
    same_source: bool
    distinct_by: str


class TaskCreated(BaseModel):
    task: Task
    message: str
    related: list[SimilarTask]


class TaskUpdated(BaseModel):
    task: Task
    task_id: str
    updated: bool


class TaskStarted(BaseModel):
    task: Task
    session_id: str


class TaskComment(BaseModel):
    id: int
    task_id: str
    body: str
    actor_id: str | None
    caused_by_actor_id: str | None
    created_at: str


class TaskCommentList(BaseModel):
    comments: list[TaskComment]


class TaskCommentAdded(BaseModel):
    comment: TaskComment


class TaskCommentDeleted(BaseModel):
    id: int
    deleted: bool


class TaskEvent(BaseModel):
    id: int
    task_id: str
    from_status: str | None
    to_status: str
    actor: str
    created_at: str
    actor_id: str | None
    caused_by_actor_id: str | None


class TaskEventList(BaseModel):
    events: list[TaskEvent]


class TaskCreateRefusal(BaseModel):
    message: str
    reason: Literal["duplicate", "refused"]
    duplicates: list[SimilarTask]
    related: list[SimilarTask]


class TaskUpdateRefusal(BaseModel):
    message: str
    reason: Literal["revision_conflict"]
    task: Task


class TaskStartRefusal(BaseModel):
    message: str
    reason: Literal["done", "invalid_status", "plan_pending", "working"]
    plan_id: str | None = Field(None, description="Only with the reason plan_pending")
    session_id: str | None = Field(None, description="Only with the reason working")


class Refused[Refusal](BaseModel):
    detail: Refusal


class RefusedText(BaseModel):
    """A refusal of the sign-in, of a body that cannot be decoded, or of a turn
    in a session that closes."""

    detail: str
    reason: Literal["archived", "deleted"] | None = Field(
        None, description="Only when the session is archived or deleted at that moment",
    )


class RefusedOrText[Refusal](RootModel[Refused[Refusal] | RefusedText]):
    pass


_ALLOWED_SORTS = {"deadline", "updated_at", "created_at", "position"}

# Per-lane page size for the board. Done accumulates without bound and is
# collapsed by default in the UI, so it gets a tighter cap — every lane
# reports its true ``total`` so the column can offer "+N more".
_BOARD_LANE_LIMIT = 100
_BOARD_DONE_LANE_LIMIT = 25


@router.get("/api/tasks")
async def list_tasks(
    status: str = "",
    tag: str = "",
    sort: str = "deadline",
    limit: int = 50,
    offset: int = 0,
):
    deps = get_deps()
    # Clamp inputs to sensible bounds; silently fall back on unknown sorts.
    limit = max(1, min(limit, 200))
    offset = max(0, offset)
    if sort not in _ALLOWED_SORTS:
        sort = "deadline"

    status_filter = status or None
    tag_filter = tag.strip().lower() or None
    tasks = await deps.db.list_tasks(
        status=status_filter, tag=tag_filter, sort=sort, limit=limit, offset=offset,
    )
    total = await deps.db.count_tasks(status=status_filter, tag=tag_filter)
    return {"tasks": tasks, "total": total, "limit": limit, "offset": offset}


@router.get("/api/tasks/search")
async def search_tasks(q: str, status: str = ""):
    deps = get_deps()
    # Search is relevance-ranked (BM25); pagination would fight the ranking,
    # so we return up to 100 hits and let the UI hide pagination when active.
    tasks = await deps.db.search_tasks(query=q, status=status or None, limit=100)
    return {"tasks": tasks, "total": len(tasks), "limit": len(tasks), "offset": 0}


# ── Board ────────────────────────────────────────────────────────────────
#
# NOTE: /board and /tags must stay above /{task_id} — FastAPI matches in
# declaration order, so a dynamic segment declared first would swallow both.


@router.get("/api/tasks/board", responses={200: {"model": TaskBoard}})
async def task_board(
    limit: int = _BOARD_LANE_LIMIT,
    tag: str = "",
    q: str = "",
):
    """Every lane in one round trip: statuses + their ordered tasks.

    The board needs one page of each configured status plus that status's
    full count. Fetching it here rather than as N filtered calls keeps the
    client from having to know the status list before it can start fetching.
    The lanes are read one after the other, so a task that moves in that
    time can be in two of them, or in none.

    ``q`` searches server-side, per lane. It has to happen here rather than
    as a client-side filter over the loaded cards: a lane is paginated, so
    filtering what the client holds would silently miss matches deeper in
    the lane and report "no results" for tasks that exist. Hits keep their
    lane order rather than FTS relevance order — the board is spatial, and
    reordering cards under a search would move them away from where the
    person looking already knows they are.
    """
    deps = get_deps()
    limit = max(1, min(limit, 200))
    tag_filter = tag.strip().lower() or None

    query = q.strip()

    statuses = await deps.db.list_task_statuses()
    # One GROUP BY covers every lane's total; a tag filter (which the grouped
    # count can't express) or a search needs the per-lane path instead.
    counts = {} if (tag_filter or query) else await deps.db.count_tasks_by_status()

    lanes = []
    for status_def in statuses:
        name = status_def["name"]
        lane_limit = (
            min(limit, _BOARD_DONE_LANE_LIMIT) if name == TERMINAL_STATUS else limit
        )
        if query:
            tasks = await deps.db.search_tasks(
                query=query, status=name, tag=tag_filter, limit=lane_limit,
            )
            # search_tasks ranks by relevance; the board wants lane order.
            tasks.sort(key=lambda t: (t.get("position") or 0.0, t["id"]))
            # No count query for a search: the lane holds every hit unless it
            # hit the cap, in which case "+N more" would be a guess anyway.
            total = len(tasks)
        else:
            tasks = await deps.db.list_tasks(
                status=name, tag=tag_filter, sort="position", limit=lane_limit,
            )
            total = (
                await deps.db.count_tasks(status=name, tag=tag_filter)
                if tag_filter
                else counts.get(name, 0)
            )
        lanes.append({"status": name, "total": total, "tasks": tasks})

    # When each visible card last entered its current status — one query
    # for the whole board rather than one per card. Tasks whose last
    # transition predates task_events are simply absent, so the UI shows
    # no age rather than a wrong one.
    visible = [t["id"] for lane in lanes for t in lane["tasks"]]
    status_since = await deps.db.get_status_entry_times(visible)

    return {"statuses": statuses, "lanes": lanes, "status_since": status_since}


@router.get("/api/tasks/tags")
async def list_task_tags(include_done: bool = False):
    """Tag facets for the board filter bar, most-used first."""
    deps = get_deps()
    return {"tags": await deps.db.distinct_task_tags(include_done=include_done)}


@router.post("/api/tasks", responses={
    200: {"model": TaskCreated},
    409: {"model": Refused[TaskCreateRefusal]},
})
async def create_task(req: TaskCreateRequest, actor: Actor = Depends(require_auth)):
    # Route into the unified handler surface via the live registry — no
    # behavior duplication between the REST and MCP paths.
    result = await get_tool_registry().invoke(
        "task_create",
        build_route_tool_context(_ROUTE_ORIGIN, actor=actor),
        {
            "title": req.title,
            "content": req.content,
            "source": req.source,
            "source_url": req.source_url,
            "deadline": req.deadline,
            "tags": req.tags,
            "status": req.status,
            "confirm_duplicate": req.confirm_duplicate,
            "parent": req.parent,
            "waits_for": req.waits_for,
        },
    )

    # The handler reports its outcome as data as well as prose; branch on
    # that rather than on the wording of the message.
    outcome = result.structured or {}
    message = result.text_content
    if not outcome.get("created"):
        # The duplicate guard is a refusal, not a success — say so with a
        # status code instead of a 200 carrying an apology. The body keeps
        # the near-matches so the client can offer "create anyway".
        #
        # An unknown status is the other way this refuses, and it is a bad
        # field rather than a collision: offering "create anyway" cannot fix
        # it. Give it the 422 that /move already returns for the same
        # mistake, so a client can tell the two apart by status code.
        reason = outcome.get("reason", "refused")
        raise HTTPException(
            status_code=422 if reason in ("invalid_status", INVALID_RELATION) else 409,
            detail={
                "message": message,
                "reason": reason,
                "duplicates": outcome.get("duplicates", []),
                "related": outcome.get("related", []),
            },
        )

    deps = get_deps()
    task = await deps.db.get_task(outcome["task_id"])
    # Look-alikes that did not block the create, for a client that wants to
    # offer "link" or "merge" next to the new card.
    return {"task": task, "message": message, "related": outcome.get("related", [])}


@router.post("/api/tasks/{task_id}/move")
async def move_task(
    task_id: str, req: TaskMoveRequest, actor: Actor = Depends(require_auth),
):
    """Reorder a task within a lane, or move it to another one."""
    # One lock for the status change and the rank: a change that lands
    # between them could move the file while the rank write keeps a status.
    async with task_mutation(task_id):
        return await _move_task(task_id, req, actor)


async def _move_task(task_id: str, req: TaskMoveRequest, actor: Actor) -> dict:
    deps = get_deps()
    task = await deps.db.get_task(task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")

    target = (req.status or "").strip().lower() or task["status"]
    if target not in await deps.db.task_status_names():
        raise HTTPException(status_code=422, detail=f"Unknown status: '{target}'")

    # A lane change is more than a column write — `done` owns its own
    # directory on disk. Hand the status flip to task_update, which routes
    # to task_done / task_reopen so the markdown travels with the status,
    # then stamp the rank on top of whatever it left behind.
    if target != task["status"]:
        result = await get_tool_registry().invoke(
            "task_update",
            # "web" rather than the default "system" sentinel: this string
            # lands in task_events.actor, and the point of that column is
            # telling a person dragging a card from the agent moving it.
            build_route_tool_context(_ROUTE_ORIGIN, actor=actor),
            {"task_id": task_id, "status": target},
        )
        if result.is_error:
            raise HTTPException(status_code=409, detail=result.text_content)

    moved = await deps.db.move_task(
        task_id, status=target, before_id=req.before_id, after_id=req.after_id,
        actor=_ROUTE_ORIGIN, attribution=attribution_for(actor),
    )
    if not moved:
        raise HTTPException(status_code=404, detail="Task not found")

    await emit_task_event(moved, "moved")
    return {"task": moved}


@router.post("/api/tasks/{task_id}/start", responses={
    200: {"model": TaskStarted},
    409: {"model": Refused[TaskStartRefusal]},
})
async def start_task_route(
    task_id: str,
    req: TaskStartRequest | None = None,
    actor: Actor = Depends(require_auth),
):
    """Start a new chat that works on the task."""
    deps = get_deps()
    req = req or TaskStartRequest()
    try:
        return await start_task(
            deps.db, deps.engine, task_id, actor=actor,
            backend=req.backend, model=req.model, note=req.note,
        )
    except TaskNotFound:
        raise HTTPException(status_code=404, detail="Task not found")
    except TaskStartRefused as exc:
        raise HTTPException(status_code=409, detail=exc.detail) from exc
    except SessionOptionsError as exc:
        raise HTTPException(status_code=exc.status, detail=str(exc)) from exc


@router.get("/api/sessions/{session_id}/tasks")
async def list_session_tasks(session_id: str):
    """The tasks that a session created, implemented or updated."""
    deps = get_deps()
    if not await deps.db.get_session(session_id):
        raise HTTPException(status_code=404, detail="Session not found")
    return {"tasks": await deps.db.list_session_tasks(session_id)}


@router.get("/api/tasks/{task_id}/events", responses={200: {"model": TaskEventList}})
async def list_task_events(task_id: str, limit: int = 200):
    """A task's status history, oldest first."""
    deps = get_deps()
    limit = max(1, min(limit, 500))
    return {"events": await deps.db.list_task_events(task_id, limit=limit)}


@router.get("/api/tasks/{task_id}/comments", responses={200: {"model": TaskCommentList}})
async def list_task_comments(task_id: str):
    """A task's comments, oldest first."""
    deps = get_deps()
    if not await deps.db.get_task(task_id):
        raise HTTPException(status_code=404, detail="Task not found")
    return {"comments": await deps.db.list_task_comments(task_id)}


@router.post("/api/tasks/{task_id}/comments", status_code=201, responses={
    201: {"model": TaskCommentAdded},
})
async def add_task_comment(
    task_id: str, req: TaskCommentRequest, actor: Actor = Depends(require_auth),
):
    """Add a comment as the person who sends the request."""
    result = await get_tool_registry().invoke(
        "task_comment",
        build_route_tool_context(_ROUTE_ORIGIN, actor=actor),
        {"task_id": task_id, "body": req.body},
    )
    outcome = result.structured or {}
    if result.is_error:
        raise HTTPException(
            status_code=404 if outcome.get("reason") == "not_found" else 422,
            detail=result.text_content,
        )
    return {"comment": outcome["comment"]}


@router.delete("/api/tasks/{task_id}/comments/{comment_id}", responses={
    200: {"model": TaskCommentDeleted},
})
async def delete_task_comment(
    task_id: str, comment_id: int, actor: Actor = Depends(require_auth),
):
    """Delete a comment. Only its author can.

    Accounts have no roles, so no person can delete the words of another.
    """
    deps = get_deps()
    comment = await deps.db.get_task_comment(comment_id)
    if not comment or comment["task_id"] != task_id:
        raise HTTPException(status_code=404, detail="Comment not found")
    if comment["actor_id"] != actor.actor_id:
        raise HTTPException(
            status_code=403, detail="Only the author of a comment can delete it",
        )
    if not await deps.db.delete_task_comment(task_id, comment_id):
        raise HTTPException(status_code=404, detail="Comment not found")
    await emit_task_event(await deps.db.get_task(task_id), "comment_deleted")
    return {"id": comment_id, "deleted": True}


@router.get("/api/tasks/{task_id}", responses={200: {"model": TaskDetail}})
async def get_task(task_id: str):
    deps = get_deps()
    # Under the task's lock: some changes write the row before the file. A
    # client sends the ``revision`` back as ``expect_revision`` with its edit
    # of the ``content``, so it must not be newer than that text.
    async with task_mutation(task_id):
        task = await deps.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail="Task not found")
        # Include markdown file content
        config = get_config()
        file_path = config.workspace / task["file_path"]
        content = ""
        if file_path.exists():
            content = await asyncio.to_thread(file_path.read_text, encoding="utf-8")
    sessions = await deps.db.list_task_sessions(task_id)
    # The actor that created the task. Its kind and name come from
    # GET /api/actors, as for the creator of a session.
    creator = await deps.db.get_task_creator(task_id)
    return {
        **dict(task), "content": content, "sessions": sessions,
        "links": await deps.db.list_task_links(task_id),
        **await deps.db.get_task_family(task_id),
        "created_by_actor_id": creator,
    }


@router.post("/api/tasks/{task_id}/links/refresh", responses={200: {"model": TaskDetail}})
async def refresh_task_links(task_id: str):
    """Read the pull requests of the task from GitHub now, and return the task."""
    await pull_requests.refresh(get_deps().db, task_id)
    return await get_task(task_id)


@router.patch("/api/tasks/{task_id}", responses={
    200: {"model": TaskUpdated},
    409: {"model": Refused[TaskUpdateRefusal]},
})
async def update_task(
    task_id: str, req: TaskUpdateRequest, actor: Actor = Depends(require_auth),
):
    # One lock for the content save and the field and status changes, from
    # the first read of the row: the file this request writes is the file
    # that the row names when the request ends.
    async with task_mutation(task_id):
        return await _update_task(task_id, req, actor)


def _invalid_relation(message: str) -> HTTPException:
    return HTTPException(
        status_code=422, detail={"message": message, "reason": INVALID_RELATION},
    )


async def _update_task(task_id: str, req: TaskUpdateRequest, actor: Actor) -> dict:
    deps = get_deps()
    task = await deps.db.get_task(task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    # A plain comparison is enough: the tools and the task routes change the text
    # under the lock that this request holds. A comment is not in the text.
    if req.expect_revision is not None and req.expect_revision != task["revision"]:
        raise HTTPException(status_code=409, detail={
            "message": (
                f"The task changed after revision {req.expect_revision}; "
                "nothing was written."
            ),
            "reason": "revision_conflict",
            "task": task,
        })
    # task_update refuses it too, but only after the content is written.
    status = req.status.strip().lower()
    if status and status not in await deps.db.task_status_names():
        raise HTTPException(status_code=400, detail=f"Unknown status: '{status}'")

    relations = {
        key: value for key in ("parent", "waits_for") if (value := getattr(req, key)) is not None
    }
    if relations:
        try:
            await deps.db.set_task_relations(task_id, **relations, dry_run=True)
        except RelationRefused as e:
            raise _invalid_relation(str(e)) from None

    # Write content FIRST — before status changes that may move/delete the file
    # (task_done moves the file to done/ and deletes the source)
    if req.content:
        config = get_config()
        file_path = config.workspace / task["file_path"]
        # file_path comes from the DB row, which the task indexer only ever fills
        # from a glob of tasks/ — but it is still a stored path being joined to
        # the workspace and written to, so it gets the same guard as every other
        # caller-influenced write.
        ensure_path_not_tracked_config(file_path, "write")
        if not file_path.exists():
            raise HTTPException(status_code=400, detail=(
                f"Task {task_id} has no task file to write, so its content "
                "cannot be applied; nothing was written."
            ))
        await asyncio.to_thread(write_task_file, file_path, req.content)
        # Re-sync title from markdown to SQLite
        from nerve.tasks.models import (
            parse_task_frontmatter,
            parse_task_title,
            parse_tags_string,
            tags_to_string,
        )
        new_title = parse_task_title(req.content)
        fields = parse_task_frontmatter(req.content)
        # Only the columns the saved markdown carries. The rest keep their
        # stored values, so nothing is read back off ``task`` here.
        edits: dict = {}
        if fields.get("deadline"):
            edits["deadline"] = fields["deadline"]
        if fields.get("tags"):
            edits["tags"] = tags_to_string(parse_tags_string(fields["tags"]))
        # KEEP, not ``req.status`` or the status read above: a status
        # change goes through task_update below, which moves the file
        # into or out of done/ and records the transition once, for this
        # person. A move by somebody else after the read is kept.
        await deps.db.upsert_task(
            task_id=task_id,
            file_path=KEEP,
            title=new_title,
            status=KEEP,
            content=req.content,
            actor=_ROUTE_ORIGIN,
            attribution=attribution_for(actor),
            **edits,
        )

    # Update status/note/deadline/tags/title via the unified handler (may
    # move the file for "done" — the handler routes to task_done in that
    # case, and to task_reopen on the way back out, so the FTS index and
    # the file's directory stay consistent).
    #
    # Fields are added by presence, not truthiness: the handler reads
    # deadline/tags that way, so forwarding an unset field as "" would turn
    # "don't touch this" into "clear this".
    payload: dict = {"task_id": task_id}
    if req.status:
        payload["status"] = req.status
    if req.note:
        payload["note"] = req.note
    if req.title:
        payload["title"] = req.title
    if req.deadline is not None:
        payload["deadline"] = req.deadline
    if req.tags is not None:
        payload["tags"] = req.tags
    payload.update(relations)

    if len(payload) > 1:
        result = await get_tool_registry().invoke(
            "task_update", build_route_tool_context(_ROUTE_ORIGIN, actor=actor), payload,
        )
        # Previously swallowed: an unknown status returned {"updated": true}
        # while nothing had changed. Surface the handler's own message.
        if result.is_error and (result.structured or {}).get("reason") == INVALID_RELATION:
            raise _invalid_relation(result.text_content)
        if result.is_error:
            raise HTTPException(status_code=400, detail=result.text_content)

    updated = await deps.db.get_task(task_id)
    await emit_task_event(updated, "updated")
    await pull_requests.task_changed(updated)
    # ``task_id``/``updated`` are kept for existing callers; ``task`` is the
    # full post-write row so an optimistic client can reconcile without a
    # follow-up GET.
    return {"task": updated, "task_id": task_id, "updated": True}


# ── Configurable task statuses ───────────────────────────────────────────


@router.get("/api/task-statuses")
async def list_task_statuses():
    deps = get_deps()
    return {"statuses": await deps.db.list_task_statuses()}


@router.post("/api/task-statuses")
async def create_task_status(
    req: TaskStatusCreateRequest, actor: Actor = Depends(require_auth),
):
    deps = get_deps()
    name = (req.name or "").strip().lower()
    if not STATUS_NAME_RE.match(name):
        raise HTTPException(
            status_code=422,
            detail="Status name must be lowercase letters, digits, and "
                   "underscores, starting with a letter or digit.",
        )
    if await deps.db.get_task_status_def(name):
        raise HTTPException(status_code=409, detail=f"Status '{name}' already exists")

    label = (req.label or "").strip() or name.replace("_", " ").title()
    color = normalize_color((req.color or "").strip())
    created = await deps.db.create_task_status(
        name=name, label=label, color=color,
        description=(req.description or "").strip(),
        attribution=attribution_for(actor),
    )
    return created


class TaskStatusReorderRequest(BaseModel):
    """The full desired column order, outermost first."""

    names: list[str]


@router.post("/api/task-statuses/reorder")
async def reorder_task_statuses(
    req: TaskStatusReorderRequest, actor: Actor = Depends(require_auth),
):
    """Set board column order in one write.

    Declared above /{name} so "reorder" isn't captured as a status name.
    """
    deps = get_deps()
    statuses = await deps.db.reorder_task_statuses(
        req.names, attribution=attribution_for(actor),
    )
    return {"statuses": statuses}


@router.patch("/api/task-statuses/{name}")
async def update_task_status(
    name: str, req: TaskStatusUpdateRequest, actor: Actor = Depends(require_auth),
):
    deps = get_deps()
    existing = await deps.db.get_task_status_def(name)
    if not existing:
        raise HTTPException(status_code=404, detail="Status not found")

    await deps.db.update_task_status_def(
        name,
        label=req.label.strip() if req.label is not None else None,
        color=req.color if req.color is not None else None,
        description=req.description if req.description is not None else None,
        sort_order=req.sort_order,
        attribution=attribution_for(actor),
    )
    return await deps.db.get_task_status_def(name)


@router.delete("/api/task-statuses/{name}")
async def delete_task_status(name: str, actor: Actor = Depends(require_auth)):
    deps = get_deps()
    existing = await deps.db.get_task_status_def(name)
    if not existing:
        raise HTTPException(status_code=404, detail="Status not found")
    if existing.get("is_system"):
        raise HTTPException(
            status_code=400,
            detail=f"'{name}' is a protected status and cannot be deleted",
        )
    in_use = await deps.db.count_tasks_with_status(name)
    if in_use > 0:
        raise HTTPException(
            status_code=409,
            detail=f"{in_use} task(s) use the '{name}' status. "
                   "Reassign them before deleting it.",
        )
    await deps.db.delete_task_status_def(name, attribution=attribution_for(actor))
    return {"name": name, "deleted": True}

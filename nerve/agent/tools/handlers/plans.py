"""Plan tool handlers — plan_propose, plan_update, plan_list, plan_read,
plan_approve, plan_decline, plan_revise.

``plan_propose`` and ``plan_update`` attribute the change to the current
session (via ``ctx.session_id``), which is how plan_service.py routes
revisions back to the proposer. Cross-domain calls into task handlers
are direct function imports (per design decision); no registry round-trip.

Each pending plan that ``plan_propose`` or ``plan_update`` writes also moves
its task to ``plan_review`` (see :func:`_move_to_plan_review`) and sends one
notification that names the plan and the task (see :func:`_notify_plan_ready`).
"""

from __future__ import annotations

import logging
import uuid

from nerve.agent.plan_service import plan_link
from nerve.agent.spawn_policy import is_spawned_session
from nerve.agent.tools.registry import ToolContext, ToolResult, ToolSpec
from nerve.agent.tools.schemas import (
    PLAN_APPROVE_SCHEMA,
    PLAN_DECLINE_SCHEMA,
    PLAN_LIST_ALL,
    PLAN_LIST_SCHEMA,
    PLAN_PROPOSE_SCHEMA,
    PLAN_READ_SCHEMA,
    PLAN_REVISE_SCHEMA,
    PLAN_STATUSES,
    PLAN_SUMMARY_MAX_CHARS,
    PLAN_UPDATE_SCHEMA,
)

# Direct cross-domain imports — handlers in this file can call task
# handlers without going through the registry. This is the chosen pattern
# for intra-package coupling (see plan-a217db3c "Cross-handler calls").
from nerve.agent.tools.handlers.tasks import task_update_handler
from nerve.db.plans import CLOSED_WITH_TASK
from nerve.db.task_statuses import PLAN_REVIEW_FROM, PLAN_REVIEW_STATUS
from nerve.tasks.locks import task_mutation

logger = logging.getLogger(__name__)

# A decision lost to a concurrent one: the plan stopped being pending after
# the handler read it.
_NO_LONGER_PENDING = (
    "Plan {plan_id} is no longer pending; another decision was made first."
)


async def _move_to_plan_review(ctx: ToolContext, task_id: str) -> bool:
    """Move the task to ``plan_review`` if its status is in ``PLAN_REVIEW_FROM``.

    A task in a custom status stays there. The write names the revision that
    was read, so a status that another writer set in the meantime stays too.
    Returns True when the task moved.
    """
    task = await ctx.db.get_task(task_id)
    if not task or task.get("status") not in PLAN_REVIEW_FROM:
        return False
    result = await task_update_handler(ctx, {
        "task_id": task_id,
        "status": PLAN_REVIEW_STATUS,
        "expect_revision": task["revision"],
    })
    return not result.is_error


async def _notify_plan_ready(
    ctx: ToolContext, task: dict, plan_id: str, version: int,
) -> bool:
    """Tell the user that a plan waits for review. Returns True when sent.

    The notification stores the plan id and the task id, so the web UI and
    Telegram can open the plan from it. It replaces the task's earlier plan
    notifications. During quiet hours the fan-out sends it without sound.
    """
    if not ctx.notification_service:
        return False
    try:
        await ctx.db.dismiss_plan_notifications(task["id"], attribution=ctx.attribution)
        await ctx.notification_service.send_notification(
            session_id=ctx.session_id,
            title=f"Plan ready for review: {task['title']}",
            body=f"Version {version} of plan {plan_id} waits for your decision.",
            priority="high",
            metadata={"plan_id": plan_id, "task_id": task["id"]},
        )
    except Exception:
        logger.exception("Could not send the notification for plan %s", plan_id)
        return False
    return True


def _plan_summary(args: dict) -> tuple[str | None, bool]:
    """The ``summary`` argument, trimmed, and whether it had to be clipped.

    ``None`` for an empty summary. A summary longer than
    ``PLAN_SUMMARY_MAX_CHARS`` is clipped to that length, with an ellipsis.
    """
    summary = (args.get("summary", "") or "").strip()
    if len(summary) <= PLAN_SUMMARY_MAX_CHARS:
        return summary or None, False
    return summary[:PLAN_SUMMARY_MAX_CHARS - 1].rstrip() + "…", True


def _review_summary(moved: bool, notified: bool, clipped: bool = False) -> str:
    """The lines of a plan tool result that say what else happened."""
    lines = []
    if clipped:
        lines.append(f"The summary was clipped to {PLAN_SUMMARY_MAX_CHARS} characters.")
    if moved:
        lines.append(f"Task moved to {PLAN_REVIEW_STATUS}.")
    if notified:
        lines.append(
            "The user got a notification with a link to the plan. "
            "Do not send another notification about this plan."
        )
    return "\n".join(lines)


async def plan_propose_handler(ctx: ToolContext, args: dict) -> ToolResult:
    task_id = args["task_id"]
    content = args["content"]
    plan_type = (args.get("plan_type", "") or "").strip()
    summary, clipped = _plan_summary(args)

    if not ctx.db:
        return ToolResult.text("Database not available.")

    task = await ctx.db.get_task(task_id)
    if not task:
        return ToolResult.text(f"Task not found: {task_id}")

    # Auto-detect plan_type from task source if not explicitly provided
    if not plan_type:
        task_source = task.get("source", "")
        if task_source == "skill-extractor":
            plan_type = "skill-create"
        elif task_source == "skill-reviser":
            plan_type = "skill-update"
        else:
            plan_type = "generic"

    existing = await ctx.db.get_pending_plan_task_ids()
    if task_id in existing:
        return ToolResult.text(
            f"Task {task_id} already has a pending or implementing plan. Skip it."
        )

    existing_plans = await ctx.db.get_plans_for_task(task_id)
    version = max((p.get("version", 0) for p in existing_plans), default=0) + 1

    # Supersede prior pending plan if any
    for p in existing_plans:
        if p.get("status") == "pending":
            await ctx.db.compare_and_update_plan(
                p["id"], expect_status="pending", status="superseded",
            )

    plan_id = f"plan-{str(uuid.uuid4())[:8]}"

    # A rule that closes the task sees the new plan, or ends before it is written.
    async with task_mutation(task_id):
        await ctx.db.create_plan(
            plan_id=plan_id,
            task_id=task_id,
            content=content,
            session_id=ctx.session_id,  # Attribution: which agent proposed this plan
            model="",
            version=version,
            plan_type=plan_type,
            # Written by the system actor for the session's cause.
            attribution=ctx.attribution,
            summary=summary,
        )

    moved = await _move_to_plan_review(ctx, task_id)
    await task_update_handler(ctx, {
        "task_id": task_id,
        "note": f"Plan proposed: {plan_link(plan_id)} (v{version})",
    })
    if await _closed_meanwhile(ctx, plan_id):
        return ToolResult.text(_CLOSED_MEANWHILE.format(plan_id=plan_id, version=version))
    notified = await _notify_plan_ready(ctx, task, plan_id, version)

    return ToolResult.text(
        f"Plan proposed: {plan_id} (v{version}) for task '{task['title']}'. "
        "Awaiting human review.\n" + _review_summary(moved, notified, clipped)
    )


# A plan is written before the task's lock is taken for the note, so the task
# can be closed in between, and the close takes the new plan with it.
_CLOSED_MEANWHILE = (
    "Plan {plan_id} (v{version}) was written, but its task was closed at the same "
    "moment and the plan was closed with it, undecided. No notification was sent. "
    "The plan is in review again when the user reopens the task; once the task is "
    "open, it can also be proposed again."
)


async def _closed_meanwhile(ctx: ToolContext, plan_id: str) -> bool:
    """Whether the plan that this call just wrote was closed with its task."""
    plan = await ctx.db.get_plan(plan_id)
    return plan is not None and plan.get("status") == CLOSED_WITH_TASK


async def plan_update_handler(ctx: ToolContext, args: dict) -> ToolResult:
    """Supersede a pending plan with a new version.

    Creates a new plan record (v+1) linked to the old one via
    ``parent_plan_id`` and marks the old plan ``superseded``. The argument
    ``feedback`` is what the agent changed: it goes to ``change_note`` of the
    new version, and the old plan keeps the reviewer's words in its own
    ``feedback``. Used instead of the decline→propose dance when refining
    your own plan.
    """
    plan_id = args["plan_id"]
    content = args["content"]
    change_note = (args.get("feedback", "") or "").strip() or None
    # The new version's own summary: the old one may no longer match.
    summary, clipped = _plan_summary(args)

    if not ctx.db:
        return ToolResult.text("Database not available.")

    old_plan = await ctx.db.get_plan(plan_id)
    if not old_plan:
        return ToolResult.text(f"Plan not found: {plan_id}")

    if old_plan["status"] != "pending":
        return ToolResult.text(
            f"Plan is '{old_plan['status']}' — only pending plans can be updated."
        )

    # The planner replaces its own plan. That is not a review decision, so
    # the reviewer columns and the feedback keep who asked for the revision
    # and what they asked, if anyone did. The new version records who wrote
    # it and what changed. Under the lock, a rule that closes the task never
    # sees it between the two versions, without a plan in review.
    async with task_mutation(old_plan["task_id"]):
        if not await ctx.db.compare_and_update_plan(
            plan_id, expect_status="pending", status="superseded",
        ):
            return ToolResult.text(_NO_LONGER_PENDING.format(plan_id=plan_id))

        new_plan_id = f"plan-{str(uuid.uuid4())[:8]}"
        new_version = int(old_plan.get("version", 1)) + 1
        await ctx.db.create_plan(
            plan_id=new_plan_id,
            task_id=old_plan["task_id"],
            content=content,
            session_id=ctx.session_id,
            model="",
            version=new_version,
            parent_plan_id=plan_id,
            plan_type=old_plan.get("plan_type", "generic"),
            attribution=ctx.attribution,
            summary=summary,
            change_note=change_note,
        )

    task_id = old_plan["task_id"]
    note = f"Plan updated: {plan_link(plan_id)} → {plan_link(new_plan_id)} (v{new_version})"
    if change_note:
        note += f": {change_note}"
    moved = await _move_to_plan_review(ctx, task_id)
    await task_update_handler(ctx, {"task_id": task_id, "note": note})
    if await _closed_meanwhile(ctx, new_plan_id):
        return ToolResult.text(
            _CLOSED_MEANWHILE.format(plan_id=new_plan_id, version=new_version)
        )
    task = await ctx.db.get_task(task_id)
    notified = bool(task) and await _notify_plan_ready(ctx, task, new_plan_id, new_version)

    return ToolResult.text(
        f"Plan {plan_id} superseded by {new_plan_id} (v{new_version}). "
        "The new version is pending review.\n"
        + _review_summary(moved, notified, clipped)
    )


# The most plans that plan_list shows for one status, or for all.
_PLAN_LIST_LIMIT = 100


async def plan_list_handler(ctx: ToolContext, args: dict) -> ToolResult:
    if not ctx.db:
        return ToolResult.text("Database not available.")

    raw_status = (args.get("status", "") or "").strip().lower()

    clipped = False
    if raw_status == PLAN_LIST_ALL:
        plans = await ctx.db.list_plans(limit=_PLAN_LIST_LIMIT)
        clipped = len(plans) == _PLAN_LIST_LIMIT
    elif raw_status in PLAN_STATUSES:
        plans = await ctx.db.list_plans(status=raw_status, limit=_PLAN_LIST_LIMIT)
        clipped = len(plans) == _PLAN_LIST_LIMIT
    elif raw_status:
        return ToolResult.text(
            f"Unknown plan status: '{raw_status}'. Use one of "
            + ", ".join(f"'{s}'" for s in PLAN_STATUSES)
            + f"; '{PLAN_LIST_ALL}' for every plan; or no status for pending "
            "and implementing plans.",
            is_error=True,
        )
    else:
        pending = await ctx.db.list_plans(status="pending")
        implementing = await ctx.db.list_plans(status="implementing")
        plans = pending + implementing

    if not plans:
        return ToolResult.text("No plans found.")

    lines = []
    for p in plans:
        task_title = p.get("task_title", p.get("task_id", "?"))
        lines.append(
            f"- [{p['status']}] {task_title} — plan {p['id']} v{p['version']} ({p['created_at'][:10]})"
        )

    header = f"Found {len(plans)} plan(s):"
    if clipped:
        header = f"The newest {len(plans)} plans (there can be more):"
    return ToolResult.text(header + "\n" + "\n".join(lines))


async def plan_read_handler(ctx: ToolContext, args: dict) -> ToolResult:
    plan_id = args["plan_id"]

    if not ctx.db:
        return ToolResult.text("Database not available.")

    plan = await ctx.db.get_plan(plan_id)
    if not plan:
        return ToolResult.text(f"Plan not found: {plan_id}")

    task_title = plan.get("task_title", plan.get("task_id", "?"))
    header = (
        f"**Plan {plan['id']}** v{plan['version']} [{plan['status']}]\n"
        f"Task: {task_title} ({plan['task_id']})\n"
        f"Type: {plan.get('plan_type', 'generic')} | Created: {plan['created_at'][:10]}"
    )
    if plan.get("summary"):
        header += f"\nSummary: {plan['summary']}"
    if plan.get("change_note"):
        header += f"\nWhat changed: {plan['change_note']}"
    if plan.get("feedback"):
        header += f"\nFeedback: {plan['feedback']}"
    if plan.get("impl_session_id"):
        header += f"\nImpl session: {plan['impl_session_id']}"

    return ToolResult.text(f"{header}\n\n---\n\n{plan['content']}")


def _reviewer(ctx: ToolContext):
    """The actor of a decision through a plan tool: the actor of the call,
    or the system actor for a context that names none."""
    return ctx.actor or ctx.db.system_actor


async def plan_approve_handler(ctx: ToolContext, args: dict) -> ToolResult:
    """Wrapper around the shared ``plan_service.approve_plan`` helper.

    The helper holds the validation + session-spawn logic shared with the
    HTTP route and the Telegram ``/plans`` command. Exceptions are mapped
    here to user-facing text.
    """
    from nerve.agent.engine import NotAcceptingTurnsError
    from nerve.agent.plan_service import (
        PlanNotFound,
        PlanNotPending,
        TaskNotFound,
        approve_plan,
    )

    plan_id = args["plan_id"]

    if not ctx.db:
        return ToolResult.text("Database not available.")
    if await is_spawned_session(ctx.db, ctx.session_id):
        # An approval starts paid work outside the caller's limits.
        return ToolResult.text(
            "plan_approve is not available in a session that another session "
            "started.",
            is_error=True,
        )
    if args.get("implement_here"):
        return await _record_plan_approval(ctx, plan_id)
    if not ctx.engine:
        return ToolResult.text("Engine not available — cannot spawn implementation session.")

    try:
        result = await approve_plan(
            db=ctx.db, engine=ctx.engine, plan_id=plan_id,
            # The caller approves, for the cause of the calling session: the
            # system actor when the agent calls the tool, the person when a
            # person's MCP client calls it.
            actor=_reviewer(ctx), cause=ctx.cause_id,
            caller_session_id=ctx.session_id or "system",
        )
    except PlanNotFound:
        return ToolResult.text(f"Plan not found: {plan_id}")
    except TaskNotFound:
        return ToolResult.text("Task not found for this plan.")
    except (PlanNotPending, NotAcceptingTurnsError) as exc:
        return ToolResult.text(str(exc))

    return ToolResult.text(
        f"Plan {result['plan_id']} approved. "
        f"Implementation session started: {result['impl_session_id']}"
    )


async def _record_plan_approval(ctx: ToolContext, plan_id: str) -> ToolResult:
    """``plan_approve`` with ``implement_here``: record, start nothing."""
    from nerve.agent.plan_service import (
        PlanNotFound,
        PlanNotPending,
        TaskNotFound,
        record_plan_approval,
    )

    if not ctx.session_id:
        return ToolResult.text(
            "implement_here needs a calling session. Approve without it to "
            "start an implementation session."
        )
    try:
        result = await record_plan_approval(
            db=ctx.db, engine=ctx.engine, plan_id=plan_id,
            session_id=ctx.session_id,
            # As for approve: the caller records the approval.
            actor=_reviewer(ctx), cause=ctx.cause_id,
        )
    except PlanNotFound:
        return ToolResult.text(f"Plan not found: {plan_id}")
    except TaskNotFound:
        return ToolResult.text("Task not found for this plan.")
    except PlanNotPending as exc:
        return ToolResult.text(str(exc))

    task_text = (
        "The task moved from plan_review to in_progress. "
        if result["task_started"] else "The task status did not change. "
    )
    return ToolResult.text(
        f"Plan {result['plan_id']} approved and linked to this session "
        f"(plan status: {result['status']}). No new session started. "
        f"{task_text}Update the task status with task_update as the work goes on."
    )


async def plan_decline_handler(ctx: ToolContext, args: dict) -> ToolResult:
    """Wrapper around the shared ``plan_service.decline_plan`` helper."""
    from nerve.agent.plan_service import (
        PlanNotFound,
        PlanNotPending,
        TaskNotFound,
        decline_plan,
    )

    plan_id = args["plan_id"]
    feedback = (args.get("feedback", "") or "").strip()

    if not ctx.db:
        return ToolResult.text("Database not available.")

    try:
        result = await decline_plan(
            db=ctx.db, engine=ctx.engine, plan_id=plan_id, feedback=feedback,
            actor=ctx.actor, cause=ctx.cause_id,
            caller_session_id=ctx.session_id or "system",
        )
    except PlanNotFound:
        return ToolResult.text(f"Plan not found: {plan_id}")
    except TaskNotFound:
        return ToolResult.text("Task not found for this plan.")
    except PlanNotPending as exc:
        return ToolResult.text(str(exc))

    fb = result.get("feedback")
    return ToolResult.text(
        f"Plan {plan_id} declined and task moved to done."
        + (f" Feedback: {fb}" if fb else "")
    )


async def plan_revise_handler(ctx: ToolContext, args: dict) -> ToolResult:
    """Wrapper around the shared ``plan_service.request_plan_revision`` helper.

    The helper holds the actual validation + dispatch logic shared between
    the MCP tool surface and the HTTP route. Exceptions are mapped here to
    user-facing text; the HTTP layer maps them to status codes.
    """
    from nerve.agent.engine import NotAcceptingTurnsError
    from nerve.agent.plan_service import (
        PlanNotFound,
        PlanNotPending,
        TaskNotFound,
        request_plan_revision,
    )

    plan_id = args["plan_id"]
    if await is_spawned_session(ctx.db, ctx.session_id):
        # A revision runs a turn of the planner, outside the caller's limits.
        return ToolResult.text(
            "plan_revise is not available in a session that another session "
            "started.",
            is_error=True,
        )
    feedback = (args.get("feedback", "") or "").strip()

    if not ctx.db:
        return ToolResult.text("Database not available.")
    if not ctx.engine:
        return ToolResult.text("Engine not available — cannot send revision to planner.")
    if not feedback:
        return ToolResult.text("Feedback is required for revision requests.")

    try:
        result = await request_plan_revision(
            db=ctx.db, engine=ctx.engine, plan_id=plan_id, feedback=feedback,
            actor=ctx.actor, cause=ctx.cause_id,
        )
    except PlanNotFound:
        return ToolResult.text(f"Plan not found: {plan_id}")
    except TaskNotFound:
        return ToolResult.text("Task not found for this plan.")
    except (PlanNotPending, NotAcceptingTurnsError) as exc:
        return ToolResult.text(str(exc))

    return ToolResult.text(
        f"Revision requested for {result['plan_id']}. "
        f"Feedback sent to planner session ({result['session_id']})."
    )


PLAN_PROPOSE_SPEC = ToolSpec(
    name="plan_propose",
    description=(
        "Propose an implementation plan for a task. The plan will be reviewed and approved by "
        "the user asynchronously — it is NOT executed immediately. Use this when you have "
        "analyzed a task and want to suggest how to implement it. A task has at most one "
        "pending plan. A pending, backlog or in_progress task moves to plan_review, and the "
        "user gets a notification with a link to the plan, so send no notify about it. In "
        "the web UI, link a plan as [plan-<id>](/plans/plan-<id>)."
    ),
    input_schema=PLAN_PROPOSE_SCHEMA,
    handler=plan_propose_handler,
)

PLAN_UPDATE_SPEC = ToolSpec(
    name="plan_update",
    description=(
        "Update a pending plan with revised content. Creates a new version (v+1), marks the "
        "old version as superseded, and links them via parent_plan_id. Prefer this over "
        "plan_decline + plan_propose when you're refining your own plan based on feedback — "
        "the task stays open and the version history is preserved. The task moves and the "
        "user is notified as for plan_propose."
    ),
    input_schema=PLAN_UPDATE_SCHEMA,
    handler=plan_update_handler,
)

PLAN_LIST_SPEC = ToolSpec(
    name="plan_list",
    description="List existing plans. Use this to check which tasks already have pending plans before proposing new ones.",
    input_schema=PLAN_LIST_SCHEMA,
    handler=plan_list_handler,
)

PLAN_READ_SPEC = ToolSpec(
    name="plan_read",
    description="Read the full content of a plan. Use this to review a plan's details before approving, declining, or revising it.",
    input_schema=PLAN_READ_SCHEMA,
    handler=plan_read_handler,
)

PLAN_APPROVE_SPEC = ToolSpec(
    name="plan_approve",
    description=(
        "Approve a pending plan and spawn an implementation session (impl-<id>); the "
        "task moves to in_progress. Use when the user "
        "approves a proposed plan. When the user approved it in this conversation and "
        "this session does the work, set implement_here=true: the plan is recorded as "
        "approved and linked to this session, and no new session starts."
    ),
    input_schema=PLAN_APPROVE_SCHEMA,
    handler=plan_approve_handler,
)

PLAN_DECLINE_SPEC = ToolSpec(
    name="plan_decline",
    description=(
        "Decline a pending plan. Optionally provide feedback explaining why. "
        "This also moves the task to done."
    ),
    input_schema=PLAN_DECLINE_SCHEMA,
    handler=plan_decline_handler,
)

PLAN_REVISE_SPEC = ToolSpec(
    name="plan_revise",
    description=(
        "Request revision of a pending plan. Sends feedback to the planner session, "
        "which answers with plan_update."
    ),
    input_schema=PLAN_REVISE_SCHEMA,
    handler=plan_revise_handler,
)


PLAN_SPECS = [
    PLAN_PROPOSE_SPEC,
    PLAN_UPDATE_SPEC,
    PLAN_LIST_SPEC,
    PLAN_READ_SPEC,
    PLAN_APPROVE_SPEC,
    PLAN_DECLINE_SPEC,
    PLAN_REVISE_SPEC,
]

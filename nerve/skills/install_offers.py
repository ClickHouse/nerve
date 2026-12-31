"""Offers to install a library skill that wait on the Notifications page.

``library_offer_install`` shows its card in the web chat and waits for the
answer. Where nobody can answer a card (a scheduled run, a hook, Telegram,
Slack), it sends each skill as an ``approval`` notification of the kind
:data:`TARGET_KIND`, whose ``target_id`` is the id of the skill. The
notification does not expire, and the answer does not go to the session.

On **Install**, :func:`dispatcher` installs the skill in the name of the
person who answered; the control plane checks that person's rights. A person
who installs the skill in another place answers the offer with it
(:func:`settle`).
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any
from urllib.parse import quote

from nerve.config import is_locked
from nerve.identity import Actor
from nerve.links import link_stays_whole, markdown_link, web_url
from nerve.notifications.handlers import Dispatcher, DispatchResult, dispatch_error
from nerve.skills.descriptions import shown_description
from nerve.skills.library import (
    REASON_AGENT_REQUEST_LIMIT,
    REASON_ITEM_NOT_AVAILABLE,
    REASON_ITEM_REQUIRED,
    REASON_LIMIT_EXCEEDED,
    REASON_NO_LIBRARY,
    REASON_NOT_TURNED_ON,
    REASON_PRINCIPAL_REFUSED,
    REASON_UNAVAILABLE,
    REASON_WRITE_RATE_LIMITED,
    LibraryWriteError,
)

if TYPE_CHECKING:
    from nerve.agent.engine import AgentEngine
    from nerve.db import Database
    from nerve.notifications.service import NotificationService
    from nerve.skills.library_browse import BrowseItem

logger = logging.getLogger(__name__)

#: ``target_kind`` of the notification of an offer.
TARGET_KIND = "library-install"
INSTALL = "approve"
DECLINE = "decline"
OPTIONS = [
    {"value": INSTALL, "label": "Install"},
    {"value": DECLINE, "label": "Don't install"},
]

#: Why a skill is not offered again (``left_out[].why`` of the tool).
WHY_WAITING = "waiting"
WHY_OFFERED_BEFORE = "offered_before"

#: The sentence of a failed install for each reason, for the person and the
#: agent. A reason that is not here gives :data:`INSTALL_FAILED_SENTENCE`.
INSTALL_FAILED_SENTENCE = "The library is not available now. Try again later."
INSTALL_SENTENCES: dict[str, str] = {
    REASON_NO_LIBRARY: "This agent has no skills library now.",
    REASON_PRINCIPAL_REFUSED: (
        "The organization does not let the person who clicked change the skills of this agent."
    ),
    REASON_ITEM_NOT_AVAILABLE: "The organization does not offer this skill to this agent now.",
    REASON_ITEM_REQUIRED: "The organization requires this skill, so the agent gets it already.",
    REASON_LIMIT_EXCEEDED: (
        "This agent has the most library skills that it can have. A person removes one on the "
        "Skills page first."
    ),
    REASON_WRITE_RATE_LIMITED: "The library took too many changes at once. Try again in a minute.",
    REASON_AGENT_REQUEST_LIMIT: "The library took too many requests at once. Try again in a minute.",
    REASON_NOT_TURNED_ON: (
        "The skill is installed, but Nerve could not turn it on. A person turns it on on the Skills page."
    ),
    REASON_UNAVAILABLE: INSTALL_FAILED_SENTENCE,
}
LOCKED_SENTENCE = "This instance is locked, so no library skill can be installed on it."
NO_PERSON_SENTENCE = (
    "Nerve cannot tell who answered here, so it installed nothing. Install the skill on the Skills "
    "page of Nerve."
)


@dataclass(frozen=True)
class InstallOutcome:
    """What an install did. ``problem``: the sentence for the person, empty
    when the skill is installed and on."""

    installed: bool
    problem: str = ""


async def install_item(engine: AgentEngine, item_id: str, principal: str) -> InstallOutcome:
    """Install a library skill in the name of the person ``principal``."""
    try:
        await engine.install_library_item(item_id, principal)
    except LibraryWriteError as e:
        logger.info("Library install of %s from an offer refused (%s)", item_id, e.reason)
        return InstallOutcome(
            # The install is done; only the switch of the skill is off.
            installed=e.reason == REASON_NOT_TURNED_ON,
            problem=INSTALL_SENTENCES.get(e.reason, INSTALL_FAILED_SENTENCE),
        )
    except Exception:  # noqa: BLE001 - the person gets a sentence
        logger.exception("Library install of %s from an offer failed", item_id)
        return InstallOutcome(installed=False, problem=INSTALL_FAILED_SENTENCE)
    return InstallOutcome(installed=True)


def clicker(actor: Actor | None) -> str | None:
    """The principal of an install: the id of the person who answered, as
    the Skills page names the person of its request. ``None`` when no
    person answered."""
    if actor is None or not actor.is_human or not actor.actor_id:
        return None
    return actor.actor_id


async def earlier_offer(db: Database, item_id: str) -> str | None:
    """Why ``item_id`` is not offered again: an offer waits, or the person
    answered one. An offer whose install failed does not count."""
    row = await db.get_latest_approval_for_target(TARGET_KIND, item_id)
    if row is None:
        return None
    if row["status"] == "pending":
        return WHY_WAITING
    if row["status"] == "expired" or dispatch_error(row):
        return None
    return WHY_OFFERED_BEFORE


async def send(service: NotificationService, session_id: str, item: BrowseItem, reason: str) -> str:
    """Send the offer of ``item`` and return the id of its notification. The
    name and the description are the library's own, not the agent's words."""
    # No Markdown link in the text of the library.
    description = " ".join(shown_description(item.description).split()).replace("[", "(").replace("]", ")")
    body = f"{reason}\n\n> {description}\n\n" if description else f"{reason}\n\n"
    url = web_url(service.config, f"/library?item={quote(item.id, safe='')}")
    link = markdown_link(f"View {item.id} in the library", url) if url else ""
    body += link if link and link_stays_whole(body, link) else item.id
    result = await service.propose_action(
        session_id=session_id, target_kind=TARGET_KIND, target_id=item.id,
        title=f"Install the skill {item.name}?", body=body, options=OPTIONS,
        priority="normal", expires=False,
    )
    return result["notification_id"]


async def settle(service: NotificationService | None, item_id: str, actor: Actor | None) -> None:
    """Answer the waiting offer of ``item_id``, which ``actor`` installed in
    another place."""
    if service is None:
        return
    try:
        row = await service.db.get_latest_approval_for_target(TARGET_KIND, item_id)
        if row is not None and row["status"] == "pending":
            await service.handle_answer(row["id"], INSTALL, answered_by="web", answerer=actor)
    except Exception:  # noqa: BLE001 - the install is done; only the offer stays open
        logger.exception("The waiting offer of %s could not be answered", item_id)


def dispatcher(engine: AgentEngine) -> Dispatcher:
    """The dispatcher of :data:`TARGET_KIND` (``nerve.notifications.handlers``)."""

    async def dispatch(
        notification: dict[str, Any], target_id: str, decision: str, config: Any,
        *, actor: Actor | None = None,
    ) -> DispatchResult:
        problem = await _install(engine, target_id, actor) if decision == INSTALL else ""
        return DispatchResult(
            ok=not problem,
            error=problem,
            audit_event={
                "event": "approval-acted",
                "notification_id": notification.get("id", ""),
                "target_kind": TARGET_KIND,
                "target_id": target_id,
                "decision": decision,
                "ok": not problem,
                **({"error": problem} if problem else {}),
            },
        )

    return dispatch


async def _install(engine: AgentEngine, item_id: str, actor: Actor | None) -> str:
    """Install the skill of an offer. The problem, empty when it is on the
    agent and on."""
    if engine.library is None:
        return INSTALL_SENTENCES[REASON_NO_LIBRARY]
    if await engine.library_item_on(item_id):
        return ""
    if is_locked():
        return LOCKED_SENTENCE
    principal = clicker(actor)
    if principal is None:
        return NO_PERSON_SENTENCE
    return (await install_item(engine, item_id, principal)).problem

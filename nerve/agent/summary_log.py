"""The stored messages of a chat as numbered events, for the model that
writes the summary (:mod:`nerve.agent.session_summaries`).

An event is one message of the person, one text or tool call of the agent,
or one machine message. It knows its place in the stored chat and the range
of places that belong to it: a block that gives no line (thinking, the mark
of a turn that started on its own) belongs to the event after it, and at the
end of the chat to the last event. So the ranges of all events follow each
other without a gap.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

#: A message ID, and the index of a block in the stored ``blocks``, or
#: ``None`` for a message without blocks.
Place = tuple[int, int | None]


def position(message_id: int, block: int | None) -> str:
    """The name of a place in a stored chat, as the API gives it."""
    return str(message_id) if block is None else f"{message_id}:{block}"


MAX_PERSON_CHARS = 6_000
MAX_AGENT_CHARS = 6_000
MAX_MACHINE_CHARS = 1_500
MAX_PLAN_CHARS = 3_000
MAX_QUESTION_CHARS = 2_000
MAX_INPUT_CHARS = 200
MAX_RESULT_CHARS = 220
MAX_REPORT_CHARS = 900
MAX_ADDRESS_CHARS = 300
#: A tool result with more pull requests than this is a list, and its pull
#: requests say nothing about the chat.
MAX_LINKS_OF_A_RESULT = 3
#: Only this much at each end of a tool result is read.
_RESULT_SCAN_CHARS = 200_000

_ADDRESS = re.compile(r"https?://[^\s<>\"'`()\[\]{}|\\]+")
PULL_ADDRESS = re.compile(r"https://github\.com/[A-Za-z0-9-]+/[A-Za-z0-9._-]+/pull/[1-9][0-9]*(?![\w-])")
#: A plan of this Nerve. The same path behind a host is a page of another one.
PLAN_ADDRESS = re.compile(r"(?<![\w./:-])/plans/plan-[0-9a-f]{8}(?![\w-])")
_PLAN_ID = re.compile(r"(?<![\w-])plan-[0-9a-f]{8}(?![\w-])")

#: The inputs of a tool call that tell what it does, the most telling first.
_INPUTS = (
    "description", "title", "summary", "to", "target", "file_path", "path", "url", "command", "query",
    "pattern", "task_id", "plan_id", "status", "name", "message", "body", "text", "note", "prompt",
    "question", "skill", "content",
)
_MAX_INPUTS = 3
_QUESTION_TOOLS = ("AskUserQuestion", "mcp__nerve__ask_user", "mcp__nerve__ask_form")
_PLAN_TOOLS = ("ExitPlanMode", "mcp__nerve__plan_propose", "mcp__nerve__plan_update")
#: The tools whose result is the answer of the person.
_DECISION_TOOLS = ("AskUserQuestion", "mcp__nerve__ask_form", "ExitPlanMode")
_HELPER_TOOLS = ("Agent", "Task")
#: How a stored answer of the person and the start of an approved plan begin,
#: in messages that Nerve writes. A note of Nerve can stand before the plan.
_ANSWER_MARK = "[Answer to: "
_APPROVED_PLAN = re.compile(r"(?:\[nerve:[^\]\n]*\]\n)?You are implementing an approved plan\b")


@dataclass(slots=True)
class Event:
    """``place`` is the message or block that the event shows; ``start`` and
    ``end`` are the first and the last place that belong to it. ``at`` is the
    time of its message (ISO 8601, UTC), ``links`` the addresses that a
    summary may name from it, and ``questions`` the questions that a question
    tool put to the person. ``by_agent``: the agent says it to the person in
    its own words. ``decides``: it holds words or a decision of the person."""

    start: Place
    place: Place
    end: Place
    at: str
    text: str
    links: tuple[str, ...] = ()
    questions: tuple[str, ...] = ()
    by_agent: bool = False
    decides: bool = False


@dataclass(slots=True)
class Log:
    """The events after a place, and ``before``: the last event up to that
    place, as the text that the new events answer."""

    events: list[Event]
    before: str


def read_log(messages: list[dict], through: Place | None) -> Log:
    """The events of stored messages after ``through``. The first message is
    the one that ``through`` names (see ``messages_to_summarize``)."""
    events: list[Event] = []
    before = ""
    start: Place | None = None  # of skipped blocks that wait for an event
    for message in messages:
        covered = through is not None and message["id"] == through[0]
        at = _iso(message["created_at"])
        new = False
        for block, item in _items(message):
            place = (message["id"], block)
            event = _event(message, item, place, at)
            if covered and (through[1] is None or block is None or block <= through[1]):
                before = event.text if event else before
                continue
            new = True
            if event is None:
                start = start or place
                continue
            event.start = start or place
            events.append(event)
            start = None
        end = (message["id"], _last_block(message))
        if new and (notice := _notice(message)):
            if events and events[-1].place[0] == message["id"]:
                events[-1].text += f"\n{notice}"
            else:
                events.append(Event(start or end, end, end, at, notice))
                start = None
        if start and events:
            events[-1].end = end
            start = None
    return Log(events, before)


def pieces(events: list[Event], limit: int) -> Iterable[list[Event]]:
    """The events cut into runs of at most ``limit`` characters of text. An
    event is never cut."""
    piece: list[Event] = []
    size = 0
    for event in events:
        if piece and size + len(event.text) > limit:
            yield piece
            piece, size = [], 0
        piece.append(event)
        size += len(event.text)
    if piece:
        yield piece


def render(events: list[Event]) -> str:
    """The events as text, numbered from 1. Each event starts a line with its
    number, and its further lines are indented, so that no text in the chat
    can look like another event."""
    lines: list[str] = []
    at = ""
    for number, event in enumerate(events, 1):
        if event.at != at:
            at = event.at
            lines.append(f"--- {at[:10]} {at[11:16]} UTC ---")
        lines.append(f"[{number}] " + indent(event.text))
    return "\n".join(lines)


def indent(text: str) -> str:
    return "\n    ".join(text.splitlines())


def _iso(created_at: str) -> str:
    at = datetime.fromisoformat(created_at)
    return (at if at.tzinfo else at.replace(tzinfo=timezone.utc)).isoformat()


def _blocks(message: dict) -> list[dict]:
    """The stored blocks of a message, parsed once."""
    blocks = message["blocks"]
    if not isinstance(blocks, list):
        blocks = message["blocks"] = json.loads(blocks) if blocks else []
    return blocks


def _last_block(message: dict) -> int | None:
    blocks = _blocks(message)
    return len(blocks) - 1 if blocks and message["role"] == "assistant" else None


def _items(message: dict) -> list[tuple[int | None, dict | None]]:
    if message["role"] == "assistant" and (blocks := _blocks(message)):
        return list(enumerate(blocks))
    return [(None, None)]


def _event(message: dict, block: dict | None, place: Place, at: str) -> Event | None:
    """The event of a message or of one of its blocks, or ``None`` for a
    block that gives no event."""
    def event(text: str, links: tuple[str, ...] = (), **marks) -> Event:
        return Event(place, place, place, at, text, links, **marks)

    if message["role"] != "assistant":
        content = (message["content"] or "").strip()
        if message["actor_kind"] == "agent":
            return event("OTHER AGENT: " + _cut(content, MAX_PERSON_CHARS), _addresses(content))
        if message["actor_kind"] == "system" and not content.startswith(_ANSWER_MARK):
            # An approved plan is what the person wants: it gets the limit of a text of the person.
            approved = _APPROVED_PLAN.match(content) is not None
            limit = MAX_PERSON_CHARS if approved else MAX_MACHINE_CHARS
            return event("MACHINE: " + _cut(content, limit), decides=approved)
        text = _cut(content, MAX_PERSON_CHARS) or "(a file without text)"
        return event("PERSON: " + text, _addresses(content), decides=True)
    if block is None or block.get("type") == "text":
        content = ((block or message).get("content") or "").strip()
        if not content:
            return None
        return event("AGENT: " + _cut(content, MAX_AGENT_CHARS), _addresses(content), by_agent=True)
    if block.get("type") == "tool_call":
        text, links = _tool_line(block)
        tool = block.get("tool")
        return event(
            text, links, questions=_questions(block), by_agent=tool in _QUESTION_TOOLS + _PLAN_TOOLS,
            decides=tool in _DECISION_TOOLS and bool(block.get("result")) and not block.get("is_error"),
        )
    return None


def _notice(message: dict) -> str:
    """What the stored text of an answer says and its blocks do not: that the
    turn was stopped, or how it failed."""
    blocks = _blocks(message) if message["role"] == "assistant" else []
    rest = (message["content"] or "") if blocks else ""
    for block in blocks:
        if block.get("type") == "text" and (said := (block.get("content") or "").strip()):
            rest = rest.replace(said, "", 1)
    rest = rest.strip()
    return "MACHINE: " + _cut(rest, MAX_MACHINE_CHARS) if rest else ""


def _tool_line(block: dict) -> tuple[str, tuple[str, ...]]:
    tool = str(block.get("tool") or "tool")
    given = block.get("input") if isinstance(block.get("input"), dict) else {}
    result = _result_text(block.get("result"))
    limit = MAX_RESULT_CHARS
    if tool in _QUESTION_TOOLS:
        line = "AGENT ASKS THE PERSON: " + _cut(json.dumps(given, ensure_ascii=False), MAX_QUESTION_CHARS)
        limit = MAX_QUESTION_CHARS
    elif tool in _PLAN_TOOLS:
        plan = "\n".join(str(given[name]) for name in ("summary", "content", "plan") if given.get(name))
        line = "AGENT PROPOSES A PLAN: " + _cut(plan, MAX_PLAN_CHARS)
    elif tool in _HELPER_TOOLS:
        line = "HELPER STARTED: " + _inputs(given)
        limit = MAX_REPORT_CHARS
    else:
        name = tool.removeprefix("mcp__").replace("__", " ")
        line = f"{'HELPER STEP ' if block.get('agent_id') else ''}{name}: {_inputs(given)}"
    short = _cut(" ".join(result.split()), limit)
    if block.get("is_error"):
        line += f"\n-> FAILED: {short}"
    elif short:
        line += f"\n-> {short}"
    links = dict.fromkeys(PULL_ADDRESS.findall(result))
    if tool in _PLAN_TOOLS:
        links.update(dict.fromkeys(f"/plans/{plan}" for plan in _PLAN_ID.findall(result)))
    if len(links) > MAX_LINKS_OF_A_RESULT:
        return line, ()
    hidden = [link for link in links if link not in short]
    return line + (f"\n-> names {' '.join(hidden)}" if hidden else ""), tuple(links)


def _questions(block: dict) -> tuple[str, ...]:
    """What a question tool asks, one text for each question."""
    if block.get("tool") not in _QUESTION_TOOLS or not isinstance(block.get("input"), dict):
        return ()
    given = block["input"]
    asked = [given.get("title")]
    if isinstance(given.get("questions"), list):
        asked += [question.get("question") for question in given["questions"] if isinstance(question, dict)]
    return tuple(text for text in asked if isinstance(text, str) and text)


def _inputs(given: dict[str, Any]) -> str:
    found = [
        _cut(" ".join(given[name].split()), MAX_INPUT_CHARS)
        for name in _INPUTS
        if isinstance(given.get(name), str) and given[name].strip()
    ]
    return " | ".join(found[:_MAX_INPUTS])


def _result_text(result: Any) -> str:
    """The text of a stored tool result: plain text, or the JSON of the
    content blocks of an MCP tool."""
    text = result if isinstance(result, str) else ""
    if len(text) <= _RESULT_SCAN_CHARS and text.startswith(('[{"type"', '{"content": [{"type"')):
        try:
            parts = json.loads(text)
            parts = parts["content"] if isinstance(parts, dict) else parts
            return "\n".join(str(part.get("text") or "") for part in parts)
        except (ValueError, AttributeError, TypeError):
            return text
    if len(text) > 2 * _RESULT_SCAN_CHARS:
        text = text[:_RESULT_SCAN_CHARS] + "\n" + text[-_RESULT_SCAN_CHARS:]
    return text


def _addresses(text: str) -> tuple[str, ...]:
    """The addresses in a text. An address below a pull request is the
    address of the pull request."""
    found = []
    for address in _ADDRESS.findall(text):
        if len(address) > MAX_ADDRESS_CHARS:
            continue
        pull = PULL_ADDRESS.match(address)
        found.append(pull[0] if pull else address.rstrip(".,;:!?*_~"))
    return tuple(dict.fromkeys(found + PLAN_ADDRESS.findall(text)))


def _cut(text: str, limit: int) -> str:
    """At most ``limit`` characters: the start and the end, with a mark for
    what is left out between them."""
    if len(text) <= limit:
        return text
    head = limit * 2 // 3
    return f"{text[:head]} [... {len(text) - limit} characters left out ...] {text[head - limit:]}"

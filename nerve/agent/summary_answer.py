"""Checks the answer of the model that writes the summary of a chat, and
makes the new summary from it (:mod:`nerve.agent.session_summaries`).

The model does not write again what stays: a part, a waiting point or a note
of the old summary is its ID alone. It gives only the first event of a new
part. The code sets where each part ends, so the parts cover the chat
without a gap.
"""

from __future__ import annotations

import re
from typing import Any
from urllib.parse import urlsplit

from nerve.agent.summary_log import PLAN_ADDRESS, PULL_ADDRESS, Event, position

KINDS = ("assumption", "chose", "unchecked", "open", "wrong", "decided", "changed")
MAX_PARTS = 12
MAX_WAITS = 12
MAX_NOTES = 30
MAX_LINKS = 5
#: Characters. The prompt asks for less, in words.
MAX_WORK = 90
MAX_NOW = 320
MAX_TITLE = 110
MAX_SUMMARY = 700
MAX_NOTE = 260
MAX_WAIT = 260
MAX_CONTEXT = 500
MAX_LABEL = 40
MAX_REPLY = 1_200
#: The share of common words that makes a waiting point and a question of the
#: agent the same.
SAME_QUESTION = 0.5

#: A point with one of these words is not undoable, whatever the model says.
_NOT_UNDOABLE = re.compile(
    r"\b(merg|publish|releas|deploy|send|post|e-?mail|delet|remov|drop|push|clos|pay|buy|order|revok|rotat)",
    re.IGNORECASE,
)
#: The short name of a pull request: ``#7``, ``repo#7`` or ``owner/repo#7``.
_PULL_NAME = re.compile(r"(?:(?:([\w.-]+)/)?([\w.-]+))?#([1-9][0-9]*)")


class Refused(Exception):
    """The answer cannot be used. The text tells the model why."""


def next_summary(
    answer: Any, old: dict | None, events: list[Event], links: list[str], last_id: int, *, mend: bool,
) -> tuple[dict, int]:
    """The new summary and the new ``last_id``. ``links`` are the addresses
    that the summary may name. With ``mend``, what is wrong in the answer is
    repaired or left out; without it, :class:`Refused` names every problem."""
    if not isinstance(answer, dict):
        raise Refused("The answer is not a JSON object.")
    for name in ("parts", "waits", "notes"):
        if not isinstance(answer.get(name), list):
            raise Refused(f"The list \"{name}\" is missing.")
    reader = _Reader(old or {"work": "", "now": "", "parts": [], "waits": [], "notes": []}, events, links, last_id)
    summary = reader.read(answer)
    if reader.problems and not mend:
        raise Refused("\n".join(reader.problems))
    texts = [summary["work"], summary["now"], *(part[name] for part in summary["parts"] for name in ("title", "summary"))]
    if not reader.has_part or not all(texts):
        raise Refused("The answer has no part, or a text is empty.")
    return summary, reader.last_id


class _Reader:
    def __init__(self, old: dict, events: list[Event], links: list[str], last_id: int):
        self.old = old
        self.events = events
        self.links = dict.fromkeys(links)
        self.last_id = last_id
        self.problems: list[str] = []
        # Whether the answer names a part: one that it keeps, or a new one.
        self.has_part = False

    def read(self, answer: dict) -> dict:
        return {
            "work": self._text(answer, "work", MAX_WORK, self.old["work"] or None),
            "now": self._text(answer, "now", MAX_NOW, self.old["now"] or None),
            "parts": self._parts(answer.get("parts")),
            "waits": self._waits(answer.get("waits")),
            "notes": self._notes(answer.get("notes"), answer.get("gone")),
        }

    # -- Parts -------------------------------------------------------------

    def _parts(self, given: Any) -> list[dict]:
        old = self.old["parts"]
        kept: dict[str, dict] = {}
        rewritten: set[str] = set()
        new: list[tuple[int, dict]] = []
        for known, item in self._items(given, old):
            if known:
                part = kept[known["id"]] = dict(known)
                if "title" in item or "summary" in item:
                    rewritten.add(known["id"])
                    part.update(self._part_texts(item, known))
            elif item:
                number = self._event_number(item.get("from"))
                if number is None:
                    self.problems.append(f"The new part \"{item.get('title')}\" has no valid \"from\".")
                else:
                    new.append((number, self._part_texts(item, {})))
        self.has_part = bool(kept or new)
        parts: list[dict] = []
        for part in old:
            if part["id"] in kept:
                parts.append(kept[part["id"]])
            elif parts and parts[-1]["id"] in rewritten:
                parts[-1]["to"] = part["to"]
            else:
                self.problems.append(
                    f"Part {part['id']} is missing. Keep it by its id, or write the part before it again so that it"
                    " tells both.",
                )
                parts.append(dict(part))
        return self._place(parts, new)

    def _place(self, parts: list[dict], new: list[tuple[int, dict]]) -> list[dict]:
        """``parts`` and the new parts, with the events divided between them."""
        new = sorted(new, key=lambda item: item[0])
        if len({number for number, _ in new}) < len(new):
            self.problems.append("Two new parts start at the same event.")
            new = list(dict(new).items())
        if new and not parts and new[0][0] != 1:
            self.problems.append("The first part must start at event 1.")
            new[0] = (1, new[0][1])
        ends = [number - 1 for number, _ in new] + [len(self.events)]
        if parts and ends[0]:
            parts[-1]["to"] = position(*self.events[ends[0] - 1].end)
        for (number, texts), end in zip(new, ends[1:]):
            first = self.events[number - 1]
            parts.append({
                "id": self._new_id("p"), "from": position(*first.start), "to": position(*self.events[end - 1].end),
                "at": first.at, **texts,
            })
        if len(parts) > MAX_PARTS:
            self.problems.append(f"There are {len(parts)} parts, and at most {MAX_PARTS} are allowed. Join old ones.")
        while len(parts) > MAX_PARTS:
            shortest = min(range(len(parts) - 1), key=lambda i: len(parts[i]["summary"]) + len(parts[i + 1]["summary"]))
            parts[shortest:shortest + 2] = [_joined(*parts[shortest:shortest + 2])]
        return parts

    def _part_texts(self, item: dict, old: dict) -> dict:
        return {
            "title": self._text(item, "title", MAX_TITLE, old.get("title")),
            "summary": self._text(item, "summary", MAX_SUMMARY, old.get("summary")),
            "links": self._links(item["links"]) if "links" in item else old.get("links", []),
        }

    # -- Waiting points ----------------------------------------------------

    def _waits(self, given: Any) -> list[dict]:
        waits = []
        for known, item in self._items(given, [wait for wait in self.old["waits"] if not wait["settled"]]):
            if known and len(item) == 1:
                waits.append(known)
                continue
            if not item:
                continue
            old = known or {}
            text = self._text(item, "text", MAX_WAIT, old.get("text"))
            if not text:
                continue
            advice = self._advice(item["advice"]) if "advice" in item else old.get("advice")
            context = self._text(item, "context", MAX_CONTEXT, old.get("context", ""))
            ref, by_agent = self._wait_place(text, advice, self._event_number(item.get("ref")), known)
            waits.append({
                "id": old.get("id") or self._new_id("w"),
                "text": text,
                "ref": ref,
                "context": context,
                "if_waiting": self._text(item, "if_waiting", MAX_WAIT, old.get("if_waiting", "")),
                "advice": advice,
                # Only what the agent itself put to the person: an advice that
                # comes from a page or a file that it read is never undoable.
                "undoable": item.get("undoable") is True and by_agent and advice is not None
                and not _NOT_UNDOABLE.search(f"{text} {context} {advice['label']} {advice['reply']}"),
                "links": self._wait_links(item["links"]) if "links" in item else old.get("links", []),
                "settled": None,
            })
        if len(waits) > MAX_WAITS:
            self.problems.append(f"There are {len(waits)} waiting points, and at most {MAX_WAITS} are allowed.")
            newest = sorted(waits, key=lambda wait: int(wait["id"][1:]))[-MAX_WAITS:]
            waits = [wait for wait in waits if wait in newest]
        return waits

    def _wait_place(
        self, text: str, advice: dict | None, number: int | None, known: dict | None,
    ) -> tuple[str | None, bool]:
        """The place of a point, and whether the agent said there what the
        point says. An old point moves only when a question tool asks it
        again, or when the agent says it with another text or advice. What
        the old place holds is not known here, so it counts as the agent's
        only when it did before, and for the same advice."""
        if asked := self._question_place(text, number):
            return asked, True
        if number:
            by_agent = self.events[number - 1].by_agent
            moves = not known or by_agent and (text, advice) != (known["text"], known["advice"])
            return self._place_of(number) if moves else known["ref"], by_agent
        return (known["ref"], known["undoable"] and advice == known["advice"]) if known else (None, False)

    def _question_place(self, text: str, number: int | None) -> str | None:
        """The call of a question tool that asks what a point says, also when
        the answer names a later text that says it again."""
        if number and self.events[number - 1].questions:
            return self._place_of(number)
        words = _words(text)
        best, found = 0.0, None
        for event in self.events:
            for asked in map(_words, event.questions):
                same = len(words & asked)
                share = same / min(len(words), len(asked)) if same >= 2 else 0.0
                if share >= SAME_QUESTION and share >= best:
                    best, found = share, position(*event.place)
        return found

    def _advice(self, given: Any) -> dict | None:
        """The advice, or ``None`` when there is none. A reply goes to the
        chat as it is, so a reply that is too long is never cut."""
        if not isinstance(given, dict):
            return None
        label, reply = _clean(given.get("label")), str(given.get("reply") or "").strip()
        if not label or not reply:
            return None
        if len(reply) > MAX_REPLY:
            self.problems.append("A \"reply\" is too long.")
            return None
        if len(label) > MAX_LABEL:
            self.problems.append(f"The label \"{label}\" is too long: at most 4 words.")
        return {"label": _cut(label, MAX_LABEL), "reply": reply}

    # -- Notes -------------------------------------------------------------

    def _notes(self, given: Any, gone: Any) -> list[dict]:
        notes: list[dict] = []
        for known, item in self._items(given, self.old["notes"]):
            if known and len(item) == 1:
                notes.append(known)
                continue
            if not item:
                continue
            old = known or {}
            text = self._text(item, "text", MAX_NOTE, old.get("text"))
            kind = item.get("kind", old.get("kind"))
            number = self._event_number(item.get("ref"))
            if old.get("kind") == "decided" and number and not self.events[number - 1].decides:
                notes.append(known)  # Only the person changes a decision.
                continue
            if number and (kind, text) == (old.get("kind"), old.get("text")):
                number = None  # The old place is where it was said.
            if kind not in KINDS:
                self.problems.append(f"The note \"{text}\" has an unknown \"kind\".")
            elif number is None and not known:
                self.problems.append(f"The note \"{text}\" has no valid \"ref\".")
            elif kind == "decided" and not self._is_decision(number, known):
                self.problems.append(
                    f"The note \"{text}\" is \"decided\", but its \"ref\" is no PERSON event and no answer to a question."
                    " Give the event where the person decides, or another \"kind\".",
                )
                notes += [known] if known else []
            elif text:
                notes.append({
                    "id": old.get("id") or self._new_id("n"), "kind": kind, "text": text,
                    "ref": self._place_of(number) if number else old["ref"],
                    "checked": item.get("checked", old.get("checked")) is True,
                })
        told = {note["id"] for note in notes} | {name for name in _list(gone) if isinstance(name, str)}
        notes += [note for note in self.old["notes"] if note["id"] not in told]
        if len(notes) > MAX_NOTES:
            self.problems.append(
                f"There are {len(notes)} notes, and at most {MAX_NOTES} are allowed. Put the least important ones"
                " into \"gone\", or join them.",
            )
            # The decisions of the person go last.
            for note in [n for n in reversed(notes) if n["kind"] != "decided"][:len(notes) - MAX_NOTES]:
                notes.remove(note)
        return notes[:MAX_NOTES]

    def _is_decision(self, number: int | None, known: dict | None) -> bool:
        """Whether the person decides at the place of a note."""
        if number:
            return self.events[number - 1].decides
        return known is not None and known["kind"] == "decided"

    # -- Values ------------------------------------------------------------

    def _items(self, given: Any, old: list[dict]) -> list[tuple[dict | None, dict]]:
        """Each item of a list with the old thing that it keeps or writes
        again: an ID alone, or an object. An ID that the old summary does not
        have names nothing."""
        by_id = {thing["id"]: thing for thing in old}
        items: list[tuple[dict | None, dict]] = []
        for item in _list(given):
            item = {"id": item} if isinstance(item, str) else item
            if not isinstance(item, dict):
                continue
            known = by_id.pop(item.get("id"), None) if isinstance(item.get("id"), str) else None
            if known is None:
                item = {name: value for name, value in item.items() if name != "id"}
            items.append((known, item))
        return items

    def _event_number(self, value: Any) -> int | None:
        return value if type(value) is int and 1 <= value <= len(self.events) else None

    def _place_of(self, number: int) -> str:
        return position(*self.events[number - 1].place)

    def _text(self, item: dict, name: str, limit: int, old: str | None) -> str:
        text = _clean(item[name]) if name in item else old or ""
        if len(text) > limit:
            self.problems.append(f"The \"{name}\" that starts with \"{text[:40]}\" is too long.")
        if not text and old is None:
            self.problems.append(f"A \"{name}\" is empty.")
        return _cut(text, limit)

    def _links(self, given: Any) -> list[dict]:
        """The addresses that the chat has, with a label. Others are left out."""
        found = dict.fromkeys(link for value in _list(given) if (link := self._link(value)))
        return [{"url": url, "label": _label(url)} for url in list(found)[:MAX_LINKS]]

    def _wait_links(self, given: Any) -> list[dict]:
        """The links of a point. The point is settled as soon as all of them
        are, so there are none when one would be left out."""
        found = [self._link(value) for value in _list(given)]
        return [] if None in found or len(set(found)) > MAX_LINKS else self._links(found)

    def _link(self, value: Any) -> str | None:
        if not isinstance(value, str) or value in self.links:
            return value if isinstance(value, str) else None
        if not (name := _PULL_NAME.fullmatch(value)):
            return None
        same = []
        for link in filter(PULL_ADDRESS.fullmatch, self.links):
            owner, repo, _, number = link.rsplit("/", 4)[1:]
            if (name[1] or owner, name[2] or repo, name[3]) == (owner, repo, number):
                same.append(link)
        return same[0] if len(same) == 1 else None

    def _new_id(self, letter: str) -> str:
        self.last_id += 1
        return f"{letter}{self.last_id}"


def _list(value: Any) -> list:
    return value if isinstance(value, list) else []


def _joined(first: dict, second: dict) -> dict:
    """Two parts that follow each other as one."""
    links = {link["url"]: link for link in [*first["links"], *second["links"]]}
    return {
        **first, "to": second["to"],
        "title": _cut(f"{first['title']}; {second['title']}", MAX_TITLE),
        "summary": _cut(f"{first['summary']} {second['summary']}", MAX_SUMMARY),
        "links": list(links.values())[:MAX_LINKS],
    }


def _words(text: str) -> set[str]:
    """The words that tell what a text is about: numbers, and words of four
    letters or more."""
    return {word for word in re.findall(r"\w+", text.lower()) if len(word) > 3 or word.isdigit()}


def _clean(value: Any) -> str:
    return " ".join(value.replace("**", "").split()) if isinstance(value, str) else ""


def _cut(text: str, limit: int) -> str:
    return text if len(text) <= limit else text[:limit - 1].rstrip() + "…"


def _label(url: str) -> str:
    if PULL_ADDRESS.fullmatch(url):
        _, repo, _, number = url.rsplit("/", 3)
        return f"{repo} #{number}"
    if PLAN_ADDRESS.fullmatch(url):
        return "Plan"
    return (urlsplit(url).hostname or url).removeprefix("www.")

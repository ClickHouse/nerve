"""The result of a cron run in one line.

A run's text is everything the agent wrote during it: notes between tool
calls, then the answer. A list that names runs needs the answer only, and
of the answer its first sentence. :func:`final_text` takes the answer from
the blocks of the run's last message, :func:`one_line` its first sentence
as plain words.
"""

from __future__ import annotations

import json
import re
from typing import Any

#: The longest summary. A list row shows fewer characters and cuts the rest
#: itself; the tooltip of the row shows all of them.
MAX_SUMMARY_CHARS = 160

# The sentence is looked for in this much of a line. A line can be a whole
# page without a break, and the patterns below must not read all of it.
_MAX_LINE_CHARS = 2000

# Markers in front of a line: headings, quotes, list bullets and numbers.
_LEADING = re.compile(r"^(?:(?:#{1,6}|>|[-*+]|\d{1,3}[.)])\s+)+")
# A line with no words: blank, a rule, the rule of a table, a code fence.
_NO_WORDS = re.compile(r"^[\s\-=_*#`|:~]*$")
# A line that is one bold span, with or without a colon: a title, like a
# heading, unless what is in it ends as a sentence does.
_BOLD_LINE = re.compile(r"^(\*\*|__)((?:(?!\1).)+)\1:?$")
# A title is short: a longer line is not looked at.
_MAX_TITLE_CHARS = 200
_LINK = re.compile(r"!?\[([^\]]*)\]\([^)]*\)")
_CODE = re.compile(r"`([^`]+)`")
_EMPHASIS = re.compile(r"(\*\*|__|~~)(.+?)\1")
# The end of a sentence: the marks at the end of a word, before a space. The
# look-behind starts a match only at the first of several marks.
_SENTENCE_END = re.compile(r"(?<![.!?])[.!?]+(?=\s)|[。！？]")
# The words before a full stop that end no sentence.
_ABBREVIATION = re.compile(r"(?:^|[^\w.])(?:e\.g|i\.e|vs|cf|approx)$", re.IGNORECASE)
# A code span while the marks around it are removed: its text has marks of
# its own (``__init__.py``), which are no emphasis.
_KEPT = "\ue000"
_KEPT_END = "\ue001"
_KEPT_SPAN = re.compile(f"{_KEPT}(\\d+){_KEPT_END}")
# What a new sentence can start with after the space, apart from a capital
# letter: a quote, a bracket, a mark of emphasis, a code span.
_OPENERS = "\"'“‘([*" + _KEPT


def final_text(blocks: Any) -> str:
    """The text that a message ends with: its text blocks after the last tool call.

    ``blocks`` is the stored list of a message, or its JSON. Anything else
    gives an empty string.
    """
    if isinstance(blocks, str):
        try:
            blocks = json.loads(blocks)
        except ValueError:
            return ""
    if not isinstance(blocks, list):
        return ""
    parts: list[str] = []
    for block in reversed(blocks):
        if not isinstance(block, dict):
            continue
        kind = block.get("type")
        if kind == "tool_call":
            break
        if kind == "text" and isinstance(block.get("content"), str):
            parts.append(block["content"])
    return "".join(reversed(parts)).strip()


def _first_sentence(line: str) -> str:
    for match in _SENTENCE_END.finditer(line):
        rest = line[match.end():].lstrip()
        if not rest or match.group()[-1] in "。！？":
            return line[:match.end()]
        if match.group() == "." and _ABBREVIATION.search(line[max(0, match.start() - 8):match.start()]):
            continue
        # "v1.2 is out", "about 3. 5 of them" and "(no. #12)" are no ends:
        # a sentence starts with a capital letter. A text that is cut too
        # late reads better than one that is cut in the middle.
        if rest[0].isupper() or rest[0] in _OPENERS:
            return line[:match.end()]
    return line


def _is_title(line: str) -> bool:
    """Whether ``line`` names what follows it: a heading, or one bold span
    that is no sentence itself (``**Summary**``, not ``**All sent.**``)."""
    if line.startswith("#"):
        return True
    match = _BOLD_LINE.match(line) if len(line) <= _MAX_TITLE_CHARS else None
    return bool(match) and not match.group(2).rstrip(": ").endswith((".", "!", "?", "。", "！", "？"))


def one_line(text: str) -> str:
    """The first sentence of ``text`` as plain words, without its final
    full stop, at most :data:`MAX_SUMMARY_CHARS` long. Empty when ``text``
    starts with no sentence (nothing, a code block or a table). A title (a
    heading, or a line that is one bold span) is passed over when a sentence
    follows it; with a table, a code block or nothing under it, the title is
    all the words there are."""
    line = ""
    for candidate in text.splitlines():
        candidate = candidate.strip()
        if candidate.startswith(("```", "~~~", "|")):
            break  # a code block or a table: no sentence, at most a title above it
        if _NO_WORDS.match(candidate):
            continue
        line = candidate
        if not _is_title(candidate):
            break  # a title: the sentence is under it, if anything is
    if not line:
        return ""
    line = line[:_MAX_LINE_CHARS].replace(_KEPT, "").replace(_KEPT_END, "")
    line = _LEADING.sub("", line)
    line = _LINK.sub(r"\1", line)
    code: list[str] = []

    def keep(match: re.Match[str]) -> str:
        code.append(match.group(1))
        return f"{_KEPT}{len(code) - 1}{_KEPT_END}"

    line = _CODE.sub(keep, line)
    for _ in range(3):  # nested marks: **__both__**
        line = _EMPHASIS.sub(r"\2", line)
    line = " ".join(line.split())
    # The sentence is cut before the code is back: a full stop in code ends none.
    sentence = _first_sentence(line).rstrip()
    sentence = " ".join(_KEPT_SPAN.sub(lambda match: code[int(match.group(1))], sentence).split())
    if sentence.endswith((".", ":", "。")) and not sentence.endswith("..."):
        sentence = sentence[:-1].rstrip()
    if len(sentence) > MAX_SUMMARY_CHARS:
        cut = sentence[:MAX_SUMMARY_CHARS - 1]
        space = cut.rfind(" ")
        sentence = (cut[:space] if space > MAX_SUMMARY_CHARS // 2 else cut).rstrip(",;:") + "…"
    return sentence

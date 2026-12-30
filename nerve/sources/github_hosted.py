"""GitHub sources in hosted mode: drain the records that the gateway delivered.

With ``sync.github.mode: hosted`` the channel gateway polls GitHub for the
agent and streams the records to Nerve, for two providers: ``github``, the
notifications, each built the way :class:`~nerve.sources.github.GitHubSource`
builds it (enrichment included), and ``github_repos``, the repository watch,
each built the way :class:`~nerve.sources.github_repos.GitHubReposSource`
builds it. The hosted source consumer writes every record to the
``channel_observations`` buffer under the provider's name (see
:mod:`nerve.channels.hosted.sources`), and this source turns the buffered
payloads back into :class:`SourceRecord` objects. It makes no GitHub calls.

The source keeps the provider's name, so it runs as ``source:github`` or
``source:github_repos`` with the guardrail, drop hook, condensing, health
checks, consumer cursors and ``messages`` gates of the polling source.

The cursor is the buffer's row ID, as for the chat channel drains. A cursor
left by the polling source (a timestamp, or the repository watch's JSON) reads
as 0, so the first drain starts at the beginning of the buffer.

Buffered payload (one row per record)::

    {"event_id": ..., "connection_id": ..., "conversation_id": "owner/repo",
     "record": {"id", "record_type", "summary", "content",
                "timestamp": RFC 3339,
                "metadata": [{"key", "value", "values"}, ...]}}

Metadata values arrive as strings. ``actors``, ``changes`` and ``commits``
are lists, and ``unread``, ``truncated`` and ``mentions_agent`` become
booleans.

A ``github_thread_item`` record (one comment, review or description of a
thread, with its author) gets a few fixed lines before its text that say
where it was written and by whom (:func:`thread_item_content`), and its
author as its ``actors``, so the actor guardrail applies to the author.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from nerve import notes
from nerve.sources.github import THREAD_ITEM_RECORD_TYPE
from nerve.sources.hosted import HostedSource, record_fields
from nerve.sources.models import SourceRecord

if TYPE_CHECKING:
    from nerve.db import Database

SOURCE_NAME = "github"
# The buffer channel that the hosted source consumer writes for this source.
BUFFER_CHANNEL = "github"
# The providers that have a hosted GitHub source. Each one's buffer channel
# and source name is the provider's name.
PROVIDERS = ("github", "github_repos")
# Metadata keys whose value is a list of strings, and those that are flags.
_LIST_KEYS = frozenset({"actors", "changes", "commits"})
_FLAG_KEYS = frozenset({"unread", "truncated", "mentions_agent"})

# How a thread item's message names its thread, its kind and its author's
# relation to the agent (the gateway's ``author_relation``).
_SUBJECT_WORDS = {"Issue": "issue", "PullRequest": "pull request"}
_ITEM_WORDS = {
    "body": "description", "comment": "comment", "review": "review",
    "review_comment": "review comment",
}
_RELATION_WORDS = {
    "self": "the agent itself",
    "member": "member of the organization",
    "team": "member of a team the agent listens to",
    "collaborator": "collaborator on the repository",
    "app": "a GitHub App",
    "agent": "another agent of the organization",
    "listed": "listed by the organization's administrators",
    "outside": "outside the organization",
}


class HostedGitHubSource(HostedSource):
    """A GitHub source over the hosted records buffer of its provider.

    *provider* is ``github`` (the default) or ``github_repos``: the buffer
    channel that the hosted source consumer writes, and the source name.
    """

    source_name = SOURCE_NAME

    def __init__(self, db: Database, provider: str = SOURCE_NAME):
        if provider not in PROVIDERS:
            raise ValueError(f"no hosted GitHub source for provider {provider!r}")
        super().__init__(db, provider)

    def record(self, payload: dict[str, Any]) -> SourceRecord | None:
        return record_from_buffer(payload, source=self.source_name)


def record_from_buffer(payload: dict[str, Any], source: str = SOURCE_NAME) -> SourceRecord | None:
    """The inbox record of one buffered payload, or ``None`` when it is unusable.

    *source* is the provider whose buffer held it, and the record's source.
    """
    record = record_fields(payload)
    if record is None:
        return None
    record_type = record["record_type"]
    content = record.get("content")
    content = content if isinstance(content, str) else ""
    timestamp = record.get("timestamp")
    metadata = _metadata(record.get("metadata"))
    if record_type == THREAD_ITEM_RECORD_TYPE:
        author = metadata.get("author")
        metadata["actors"] = [author] if isinstance(author, str) and author else []
        content = thread_item_content(metadata, content)
    return SourceRecord(
        id=record["id"],
        source=source,
        record_type=record_type,
        summary=record["summary"],
        content=content,
        timestamp=timestamp if isinstance(timestamp, str) else "",
        metadata=metadata,
    )


def thread_item_content(metadata: dict[str, Any], text: str) -> str:
    """The message of a thread item: fixed lines about the item, then its *text*.

    The lines show what the gateway sent: the repository, the thread, its
    state, the item's kind, the author with their relation to the agent,
    whether the item mentions the agent, and the links. A thread whose title
    the gateway withheld says so.

    On a platform that gave the key of the notes
    (:func:`nerve.notes.key_given`), the gateway can start the *text* with a
    note that says who wrote it and what that author is to the agent (a
    ``written`` note). The record then says it once: the line of the author
    gives the name alone, and the note under the lines says the rest. The
    relation stays in the metadata (``author_relation``) for code that reads
    it. Without a given key no text holds such a note of the gateway, and
    the line keeps the relation.
    """
    subject = _SUBJECT_WORDS.get(metadata.get("subject_type", ""), "thread")
    kind = _ITEM_WORDS.get(metadata.get("item_kind", ""), "item")
    if metadata.get("review_state"):
        kind = f"{kind} ({metadata['review_state']})"
    author = metadata.get("author", "") or "unknown"
    if metadata.get("author_kind") == "bot":
        author = f"{author} (bot)"
    relation = _RELATION_WORDS.get(metadata.get("author_relation", ""))
    if notes.key_given() and notes.kind_of(text.split("\n", 1)[0]) == "written":
        relation = None
    title = metadata.get("title", "")
    lines = [
        f"Repository: {metadata.get('repo_name', '')}",
        f"Thread: {subject} #{metadata.get('number', '')}",
        f"Title: {title}" if title else "Title: (not shown)",
        f"State: {metadata.get('state', '')}",
        f"Item: {kind}",
        f"Author: {author}, {relation}" if relation else f"Author: {author}",
        f"Mentions the agent: {'yes' if metadata.get('mentions_agent') else 'no'}",
        f"Item URL: {metadata.get('item_url', '')}",
        f"Thread URL: {metadata.get('subject_url', '')}",
    ]
    return "\n".join(lines) + (f"\n\n{text}" if text else "")


def _metadata(entries: object) -> dict[str, Any]:
    metadata: dict[str, Any] = {}
    if not isinstance(entries, list):
        return metadata
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        key = entry.get("key")
        if not isinstance(key, str) or not key:
            continue
        value = entry.get("value")
        value = value if isinstance(value, str) else ""
        values = entry.get("values")
        values = [str(item) for item in values] if isinstance(values, list) else []
        if values or key in _LIST_KEYS:
            metadata[key] = values or ([value] if value else [])
        elif key in _FLAG_KEYS:
            metadata[key] = value.strip().lower() == "true"
        else:
            metadata[key] = value
    return metadata


__all__ = ["BUFFER_CHANNEL", "PROVIDERS", "SOURCE_NAME", "HostedGitHubSource", "record_from_buffer"]

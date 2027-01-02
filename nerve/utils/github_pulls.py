"""GitHub pull requests: their URLs in a text, and what GitHub says about them.

Nerve has no GitHub HTTP client. It runs the ``gh`` CLI with the login of the
process. This module only reads: the one GraphQL document below is a ``query``.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import re
from collections.abc import Iterable
from typing import Any

logger = logging.getLogger(__name__)

PULL_URL = re.compile(
    r"https://github\.com/"
    r"(?P<owner>[A-Za-z0-9][A-Za-z0-9-]{0,38})/"
    r"(?P<repo>(?!\.+/)[A-Za-z0-9._-]{1,100})/"
    r"pull/(?P<number>[1-9][0-9]{0,8})"  # a GraphQL Int has 32 bits
)
# In a text, a letter, a digit or a hyphen after the number makes it another
# URL. The web UI has the same rule (web/src/utils/pullRequestLinks.ts).
_PULL_URL_IN_TEXT = re.compile(PULL_URL.pattern + r"(?![A-Za-z0-9-])")

# ``gh pr create`` where a shell command starts. In quotes it is only text.
_GH_PR_CREATE = re.compile(
    r"(?:^|[;&|(])[ \t]*(?:\w+=\S*[ \t]+)*gh\s+pr\s+create\b", re.MULTILINE,
)

NO_ACCESS = "no_access"
GH_UNAVAILABLE = "gh_unavailable"

# More pull requests in one request make GitHub answer 502 (seen with 100).
READ_BATCH = 25
READ_TIMEOUT_SECONDS = 30.0
MAX_TITLE_LENGTH = 300

_REVIEWS = {"approved", "changes_requested", "review_required"}
_FAILED_CHECKS = {"FAILURE", "TIMED_OUT", "ACTION_REQUIRED", "STARTUP_FAILURE", "ERROR"}
_RUNNING_CHECKS = {"IN_PROGRESS", "PENDING", "QUEUED", "REQUESTED", "WAITING", "EXPECTED"}
_NO_ACCESS_TYPES = {"NOT_FOUND", "FORBIDDEN"}

_PULL_FIELDS = """fragment F on PullRequest {
  viewerDidAuthor state isDraft title reviewDecision mergedAt closedAt
  commits(last: 1) { nodes { commit { statusCheckRollup { contexts(first: 0) {
    checkRunCountsByState { state count }
    statusContextCountsByState { state count }
  } } } } }
}"""


def find_pull_urls(text: str) -> list[str]:
    """The URLs of the pull requests in ``text``, each one once, without what follows the number."""
    found: dict[str, str] = {}
    for match in _PULL_URL_IN_TEXT.finditer(text):
        found.setdefault(match[0].lower(), match[0])
    return list(found.values())


def creates_pull_request(command: str) -> bool:
    """Whether a shell command runs ``gh pr create``."""
    return _GH_PR_CREATE.search(command) is not None


def pull_name(url: str) -> str:
    """``owner/repo#12`` for the URL of a pull request."""
    match = PULL_URL.fullmatch(url)
    return f"{match['owner']}/{match['repo']}#{match['number']}" if match else url


def pull_state(pull: dict[str, Any]) -> str:
    """One word for the GitHub fields ``state`` and ``isDraft``."""
    if pull.get("state") in ("MERGED", "CLOSED"):
        return pull["state"].lower()
    return "draft" if pull.get("isDraft") else "open"


def record_facts(metadata: dict[str, Any]) -> dict[str, Any] | None:
    """The state and the review of a pull request in the metadata of a record
    of the hosted GitHub source, or ``None`` when it names no known state.

    The record is always about a pull request of the own account.
    """
    if metadata.get("state") not in ("OPEN", "CLOSED", "MERGED"):
        return None
    review = str(metadata.get("review_decision") or "").lower()
    return {
        "state": pull_state(metadata),
        "review": review if review in _REVIEWS else None,
        "own": 1,
        "error": None,
    }


async def run_gh(
    *args: str, timeout: float, body: bytes | None = None,
) -> tuple[int, bytes, str] | None:
    """Run ``gh`` without a shell: its exit code, its output and its error text.

    ``None`` when it cannot start or takes longer than ``timeout`` seconds.
    """
    try:
        proc = await asyncio.create_subprocess_exec(
            "gh", *args,
            stdin=asyncio.subprocess.DEVNULL if body is None else asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
    except OSError as error:
        logger.debug("gh is not available: %s", error)
        return None
    try:
        stdout, stderr = await asyncio.wait_for(
            proc.communicate() if body is None else proc.communicate(body), timeout=timeout,
        )
    except BaseException as error:  # also a cancelled caller leaves no process behind
        with contextlib.suppress(ProcessLookupError):
            proc.kill()
        with contextlib.suppress(Exception):
            await asyncio.wait_for(proc.wait(), timeout=5)
        if not isinstance(error, TimeoutError):
            raise
        logger.debug("gh %s took longer than %s s", args[0], timeout)
        return None
    return proc.returncode or 0, stdout, stderr.decode(errors="replace")


def _query(urls: list[str]) -> dict[str, Any]:
    """The GraphQL request for ``urls``. Owner, repository and number are variables."""
    variables: dict[str, Any] = {}
    declared, pulls = [], []
    for i, url in enumerate(urls):
        match = PULL_URL.fullmatch(url)
        if match is None:
            raise ValueError("not the URL of a pull request")
        variables |= {
            f"owner{i}": match["owner"], f"repo{i}": match["repo"],
            f"number{i}": int(match["number"]),
        }
        declared.append(f"$owner{i}: String!, $repo{i}: String!, $number{i}: Int!")
        pulls.append(
            f"p{i}: repository(owner: $owner{i}, name: $repo{i}) "
            f"{{ pullRequest(number: $number{i}) {{ ...F }} }}"
        )
    query = f"query({', '.join(declared)}) {{\n" + "\n".join(pulls) + "\n}\n" + _PULL_FIELDS
    return {"query": query, "variables": variables}


def _facts(pull: dict[str, Any]) -> dict[str, Any]:
    """The columns of ``pull_requests`` for one answer of GitHub."""
    commits = (pull.get("commits") or {}).get("nodes") or [{}]
    rollup = (commits[0].get("commit") or {}).get("statusCheckRollup") or {}
    contexts = rollup.get("contexts") or {}
    counts = [
        *(contexts.get("checkRunCountsByState") or []),
        *(contexts.get("statusContextCountsByState") or []),
    ]
    review = (pull.get("reviewDecision") or "").lower()
    return {
        "state": pull_state(pull),
        "title": (pull.get("title") or "")[:MAX_TITLE_LENGTH],
        "review": review if review in _REVIEWS else None,
        "checks_failed": sum(c["count"] for c in counts if c["state"] in _FAILED_CHECKS),
        "checks_running": sum(c["count"] for c in counts if c["state"] in _RUNNING_CHECKS),
        "own": int(bool(pull.get("viewerDidAuthor"))),
        "merged_at": pull.get("mergedAt"),
        "closed_at": pull.get("closedAt"),
        "error": None,
    }


async def read_pull_requests(urls: Iterable[str], *, _halves: bool = True) -> dict[str, dict]:
    """Read at most :data:`READ_BATCH` pull requests in one request.

    Each URL gets the facts of its pull request, or only an ``error``:
    ``no_access`` when GitHub says that it does not exist for this login,
    ``gh_unavailable`` when there was no answer about it. One bad pull request
    does not hide the others. When GitHub answers with a server error, two
    halves are tried once.
    """
    urls = list(urls)
    done = await run_gh(
        "api", "graphql", "--hostname", "github.com", "--input", "-",
        timeout=READ_TIMEOUT_SECONDS, body=json.dumps(_query(urls)).encode(),
    )
    _, stdout, stderr = done or (1, b"", "")
    try:
        # gh exits with 1 when GitHub answers only a part, and prints that part.
        answer = json.loads(stdout)
        data, errors = answer["data"], answer.get("errors") or []
    except (ValueError, KeyError, TypeError):
        data, errors = None, []
    if not isinstance(data, dict):
        if _halves and len(urls) > 1 and "HTTP 5" in stderr:
            half = len(urls) // 2
            return {
                **await read_pull_requests(urls[:half], _halves=False),
                **await read_pull_requests(urls[half:], _halves=False),
            }
        logger.info("Could not read %d pull requests: %s", len(urls), stderr[:200] or "no answer")
        return {url: {"error": GH_UNAVAILABLE} for url in urls}
    denied = {
        error["path"][0] for error in errors
        if error.get("path") and error.get("type") in _NO_ACCESS_TYPES
    }
    found = {}
    for i, url in enumerate(urls):
        found[url] = {"error": NO_ACCESS if f"p{i}" in denied else GH_UNAVAILABLE}
        with contextlib.suppress(AttributeError, KeyError, TypeError):  # a part is missing
            if pull := (data.get(f"p{i}") or {}).get("pullRequest"):
                found[url] = _facts(pull)
    return found

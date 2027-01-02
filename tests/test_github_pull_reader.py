"""The URLs of pull requests in a text, and the read of many of them with one ``gh`` call."""

from __future__ import annotations

from pathlib import Path

import pytest

from nerve.utils import github_pulls
from nerve.utils.github_pulls import (
    creates_pull_request,
    find_pull_urls,
    pull_name,
    read_pull_requests,
)
from tests.fake_gh import FakeGh

URL = "https://github.com/acme/widgets/pull/12"
UNAVAILABLE = {"error": "gh_unavailable"}


@pytest.fixture
def gh(tmp_path, monkeypatch) -> FakeGh:
    return FakeGh(tmp_path / "gh", monkeypatch)


@pytest.mark.parametrize("text, found", [
    (f"Opened {URL}.", [URL]),
    (f"[#12]({URL}) and <{URL}>", [URL]),
    (f"{URL}/files#diff-1 and {URL}#issuecomment-5 and {URL}?w=1", [URL]),
    (f"{URL}, {URL.replace('acme', 'Acme')}", [URL]),
    (f"{URL}\n{URL[:-2]}7", [URL, URL[:-2] + "7"]),
    (f"{URL}\\n", [URL]),
    (f"see {URL}abc", []),
    (f"see {URL}-rc", []),
    (f"{URL[:-2]}0", []),
    (f"{URL[:-2]}999999999", [f"{URL[:-2]}999999999"]),
    (f"{URL[:-2]}3000000000", []),
    ("https://github.com/acme/widgets/issues/12", []),
    ("https://github.com/acme/widgets/pulls", []),
    ("https://github.com/../widgets/pull/1", []),
    ("https://github.com/acme/../pull/1", []),
    ("https://github.com/-acme/widgets/pull/1", []),
    ("http://github.com/acme/widgets/pull/1", []),
    ("https://github.com.evil.example/acme/widgets/pull/1", []),
    ("https://github.example.com/acme/widgets/pull/1", []),
    ("acme/widgets#12", []),
    ("", []),
])
def test_the_pull_requests_in_a_text(text, found):
    assert find_pull_urls(text) == found


@pytest.mark.parametrize("command, creates", [
    ("gh pr create --fill", True),
    ("git push && gh pr create", True),
    ("git push;gh  pr  create", True),
    ("cat body.md | gh pr create --body-file -", True),
    ("url=$(gh pr create --fill)", True),
    ("GH_TOKEN=x GH_HOST=github.com gh pr create", True),
    ("cat > body.md <<'EOF'\nText\nEOF\n  gh pr create --body-file body.md", True),
    ("rg 'gh pr create' README.md", False),
    ('echo "gh pr create"', False),
    ("man gh pr create", False),
    ("gh pr created", False),
    ("gh pr view 12", False),
    ("", False),
])
def test_a_command_that_creates_a_pull_request(command, creates):
    assert creates_pull_request(command) is creates


def test_the_short_name_of_a_pull_request():
    assert pull_name(URL) == "acme/widgets#12"


@pytest.mark.asyncio
async def test_the_state_of_each_pull_request(gh):
    done = {"mergedAt": "2026-03-02T10:00:00Z", "closedAt": "2026-03-02T10:00:00Z"}
    draft = gh.pull("acme/widgets#1", isDraft=True, viewerDidAuthor=False)
    opened = gh.pull(
        "acme/widgets#2", reviewDecision="CHANGES_REQUESTED", title="x" * 400,
        checks={"SUCCESS": 9, "FAILURE": 1, "TIMED_OUT": 1, "CANCELLED": 4, "QUEUED": 2},
        statuses={"ERROR": 1, "PENDING": 1, "SUCCESS": 3},
    )
    merged = gh.pull("acme/gears#3", state="MERGED", reviewDecision="APPROVED", **done)
    closed = gh.pull(
        "acme/gears#4", state="CLOSED", isDraft=True, closedAt=done["closedAt"],
        reviewDecision="SOMETHING_NEW", commits={"nodes": []},
    )

    found = await read_pull_requests([draft, opened, merged, closed])

    nothing = {
        "review": None, "checks_failed": 0, "checks_running": 0, "own": 1,
        "merged_at": None, "closed_at": None, "error": None,
    }
    assert found == {
        draft: {**nothing, "state": "draft", "title": "Title of acme/widgets#1", "own": 0},
        opened: {
            **nothing, "state": "open", "title": "x" * 300, "review": "changes_requested",
            "checks_failed": 3, "checks_running": 3,
        },
        merged: {
            **nothing, "state": "merged", "title": "Title of acme/gears#3", "review": "approved",
            "merged_at": done["mergedAt"], "closed_at": done["closedAt"],
        },
        closed: {
            **nothing, "state": "closed", "title": "Title of acme/gears#4",
            "closed_at": done["closedAt"],
        },
    }
    assert len(gh.requests) == 1


@pytest.mark.asyncio
async def test_owner_repository_and_number_are_variables_of_the_query(gh):
    await read_pull_requests([gh.pull("acme/widgets#4711"), gh.pull("alice/gears#4712")])

    (request,) = gh.requests
    assert request["argv"] == ["api", "graphql", "--hostname", "github.com", "--input", "-"]
    assert request["body"]["variables"] == {
        "owner0": "acme", "repo0": "widgets", "number0": 4711,
        "owner1": "alice", "repo1": "gears", "number1": 4712,
    }
    assert request["body"]["query"].startswith("query(")
    for part in ("acme", "widgets", "4711", "alice", "gears", "4712"):
        assert part not in request["body"]["query"]
    with pytest.raises(ValueError):
        await read_pull_requests(['https://github.com/acme/widgets/pull/1") { id } }'])


def test_the_module_only_reads_github():
    assert "mutation" not in Path(github_pulls.__file__).read_text(encoding="utf-8").lower()


@pytest.mark.asyncio
async def test_one_bad_pull_request_does_not_hide_the_others(gh):
    gone = "https://github.com/acme/private/pull/1"
    found = await read_pull_requests([gone, gh.pull("acme/widgets#12")])
    assert found[gone] == {"error": "no_access"}
    assert found[URL]["state"] == "open"


@pytest.mark.asyncio
async def test_no_answer_about_one_pull_request_is_not_no_access(monkeypatch):
    async def half_an_answer(*args, **kwargs):
        return 1, b'{"data": {"p0": null}, "errors": [{"path": ["p0"], "message": "timeout"}]}', ""

    monkeypatch.setattr(github_pulls, "run_gh", half_an_answer)
    assert await read_pull_requests([URL]) == {URL: UNAVAILABLE}


@pytest.mark.asyncio
async def test_an_answer_with_a_missing_part_does_not_hide_the_others(gh):
    broken = gh.pull("acme/widgets#11", commits={"nodes": [None]})
    found = await read_pull_requests([broken, gh.pull("acme/widgets#12")])
    assert found[broken] == UNAVAILABLE
    assert found[URL]["state"] == "open"


@pytest.mark.asyncio
async def test_after_a_server_error_two_halves_are_tried_once(gh):
    urls = [gh.pull(f"acme/widgets#{n}") for n in range(1, 9)]
    gh.bad_gateway("acme/widgets#7")

    found = await read_pull_requests(urls)

    assert [found[url].get("state") for url in urls] == ["open"] * 4 + [None] * 4
    assert found[urls[7]] == UNAVAILABLE
    assert [len(r["body"]["variables"]) // 3 for r in gh.requests] == [8, 4, 4]


@pytest.mark.asyncio
@pytest.mark.parametrize("answer", [b"", b"[]", b"not json", b'{"data": null}', b"\xff"])
async def test_an_answer_without_data_is_gh_unavailable(monkeypatch, answer):
    async def run(*args, **kwargs):
        return 0, answer, ""

    monkeypatch.setattr(github_pulls, "run_gh", run)
    assert await read_pull_requests([URL]) == {URL: UNAVAILABLE}


@pytest.mark.asyncio
async def test_without_a_login_or_without_gh_there_is_one_attempt(gh, tmp_path, monkeypatch):
    other = URL + "3"
    gh.fail("To get started with GitHub CLI, please run:  gh auth login")
    assert await read_pull_requests([URL, other]) == {URL: UNAVAILABLE, other: UNAVAILABLE}
    assert len(gh.requests) == 1

    monkeypatch.setenv("PATH", str(tmp_path / "empty"))
    assert await read_pull_requests([URL]) == {URL: UNAVAILABLE}

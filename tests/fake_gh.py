"""An executable ``gh`` that answers the GraphQL request of ``nerve.utils.github_pulls``.

It is a real process on PATH, so a test runs the code that runs ``gh``.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

_SCRIPT = '''#!{python}
import json, pathlib, sys
home = pathlib.Path({home!r})
body = json.loads(sys.stdin.read())
with (home / "requests.jsonl").open("a") as log:
    log.write(json.dumps({{"argv": sys.argv[1:], "body": body}}) + "\\n")
answers = json.loads((home / "answers.json").read_text())
if answers["fail"]:
    sys.stderr.write(answers["fail"])
    sys.exit(4)
variables = body["variables"]
names = [
    "{{}}/{{}}#{{}}".format(*(variables[key + str(i)] for key in ("owner", "repo", "number")))
    for i in range(len(variables) // 3)
]
if set(names) & set(answers["bad_gateway"]):
    print("<html>502 Bad Gateway</html>")
    sys.stderr.write("gh: HTTP 502")
    sys.exit(1)
data = {{f"p{{i}}": {{"pullRequest": answers["pulls"].get(name)}} for i, name in enumerate(names)}}
errors = [
    {{"type": "NOT_FOUND", "path": [alias, "pullRequest"]}}
    for alias, repository in data.items() if repository["pullRequest"] is None
]
print(json.dumps({{"data": data, **({{"errors": errors}} if errors else {{}})}}))
sys.exit(1 if errors else 0)
'''


class FakeGh:
    """Write ``answers``, then read ``requests``."""

    def __init__(self, home: Path, monkeypatch) -> None:
        self._home = home
        self._answers: dict = {"pulls": {}, "bad_gateway": [], "fail": ""}
        home.mkdir()
        self._write()
        gh = home / "gh"
        gh.write_text(_SCRIPT.format(python=sys.executable, home=str(home)))
        gh.chmod(0o755)
        monkeypatch.setenv("PATH", str(home))

    def _write(self) -> None:
        (self._home / "answers.json").write_text(json.dumps(self._answers))

    def pull(
        self, name: str, *, checks: dict[str, int] | None = None,
        statuses: dict[str, int] | None = None, **fields,
    ) -> str:
        """Let GitHub know the pull request ``acme/widgets#12``; return its URL."""
        contexts = {
            "checkRunCountsByState": [{"state": s, "count": c} for s, c in (checks or {}).items()],
            "statusContextCountsByState": [
                {"state": s, "count": c} for s, c in (statuses or {}).items()
            ],
        }
        rollup = {"contexts": contexts} if checks or statuses else None
        self._answers["pulls"][name] = {
            "viewerDidAuthor": True, "state": "OPEN", "isDraft": False, "title": f"Title of {name}",
            "reviewDecision": None, "mergedAt": None, "closedAt": None,
            "commits": {"nodes": [{"commit": {"statusCheckRollup": rollup}}]},
            **fields,
        }
        self._write()
        return f"https://github.com/{name.replace('#', '/pull/')}"

    def bad_gateway(self, *names: str) -> None:
        """Answer 502 to each request with one of these pull requests."""
        self._answers["bad_gateway"] = list(names)
        self._write()

    def fail(self, stderr: str) -> None:
        """Exit with 4 and only this text, as without a login."""
        self._answers["fail"] = stderr
        self._write()

    @property
    def requests(self) -> list[dict]:
        log = self._home / "requests.jsonl"
        return [json.loads(line) for line in log.read_text().splitlines()] if log.exists() else []

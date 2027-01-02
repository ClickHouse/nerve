"""Boot a throwaway, passwordless Nerve with synthetic data for UI snapshot tests.

Usage: python scripts/ui_snapshot_server.py <state-dir> <port>

Everything lives under <state-dir>, which is wiped first. Timestamps are fixed
so screenshots do not change from run to run.
"""

import asyncio
import json
import os
import shutil
import sys
from pathlib import Path


def write_config(root: Path, port: int) -> Path:
    config_dir = root / "config"
    workspace = root / "workspace"
    (workspace / "config").mkdir(parents=True)
    config_dir.mkdir()
    (workspace / "SOUL.md").write_text("# SOUL.md - Who You Are\n")
    (workspace / "config" / "settings.yaml").write_text(json.dumps({
        "timezone": "UTC",
        "gateway": {"host": "127.0.0.1", "port": port},
        "agent": {"model_discovery": False},
        "sync": {"github": {"enabled": False}},
    }))
    # The Preview tab is on: it adds a button only to the Write call of
    # snap-older, which no snapshot shows.
    (config_dir / "config.yaml").write_text(json.dumps({
        "workspace": str(workspace), "artifacts": {"preview": True},
    }))
    write_deck(workspace / "decks" / "demo")
    (workspace / "decks" / "live.html").write_text('<!doctype html><h1 id="title">First version</h1>\n')
    # A Markdown file and a CSV file: the pages of the artifact kit draw them.
    (workspace / "decks" / "notes.md").write_text(
        "# Release notes\n\nSee [the plan](https://example.org/plan).\n\n<b>raw html</b>\n"
    )
    (workspace / "decks" / "cost.csv").write_text("Service,Cost\ningest,148\nquery,109\n")
    # Without it `start -f` takes the directory for a fresh install and runs the setup wizard.
    (config_dir / "config.local.yaml").write_text("{}\n")
    return config_dir


# A one-pixel PNG.
PIXEL_PNG = bytes.fromhex(
    "89504e470d0a1a0a0000000d4948445200000001000000010806000000"
    "1f15c4890000000d49444154789c63f8cfc0f01f0005000201e221bc330000000049454e44ae426082"
)


def write_deck(deck: Path) -> None:
    """A sample deck for the preview tests: a page with a local stylesheet,
    script, image and font, and addresses of other hosts that must never be
    asked for (port 9 of the loopback address answers nothing)."""
    deck.mkdir(parents=True)
    (deck / "index.html").write_text(
        "<!doctype html><html><head>"
        '<link rel="stylesheet" href="deck.css">'
        '<link rel="stylesheet" href="http://127.0.0.1:9/remote.css">'
        '<link rel="prerender" href="http://127.0.0.1:9/prerender">'
        "</head><body>"
        '<section class="slide"><h1 id="title">Quarterly review</h1>'
        '<img id="logo" src="logo.png" alt="logo"><img src="http://127.0.0.1:9/remote.png" alt="">'
        '<p id="ran">not run</p></section>'
        '<script src="deck.js"></script>'
        "</body></html>\n"
    )
    (deck / "deck.css").write_text(
        '@font-face{font-family:Deck;src:url("deck.woff2") format("woff2")}'
        "body{margin:0;background:#111;color:#eee;font-family:Deck,sans-serif}"
        ".slide{padding:32px}h1{color:#ff5}"
        'body{background-image:url("http://127.0.0.1:9/bg.png")}\n'
    )
    # The page says it is a deck of 12 slides on slide 3, as the deck helper
    # of a bundle does, and follows the slide messages of the tab.
    (deck / "deck.js").write_text(
        "document.getElementById('ran').textContent = 'script ran';\n"
        "let slide = 3;\n"
        "const say = (type) => parent.postMessage(\n"
        "  { channel: 'nerve-artifact', v: 1, type, kind: 'deck', canPrint: false, slides: 12, slide }, '*');\n"
        "say('ready');\n"
        "addEventListener('message', (event) => {\n"
        "  const m = event.data;\n"
        "  if (!m || m.channel !== 'nerve-artifact') return;\n"
        "  if (m.type === 'hello') say('ready');\n"
        "  if (m.type === 'slide') {\n"
        "    slide = m.to === 'next' ? Math.min(12, slide + 1) : m.to === 'prev' ? Math.max(1, slide - 1) : slide;\n"
        "    say('slide');\n"
        "  }\n"
        "});\n"
    )
    (deck / "logo.png").write_bytes(PIXEL_PNG)
    # Not a real font: the test checks that the address is inlined, not the glyphs.
    (deck / "deck.woff2").write_bytes(b"wOF2-sample")


def minute(m: int) -> str:
    return f"2026-01-15T10:{m:02d}:00+00:00"


async def seed(db_path: Path, workspace: Path) -> None:
    from nerve.db import Database
    from nerve.identity import actor_for_account
    from nerve.session_origin import (
        DETAIL_FORK_OF, DETAIL_HOOK, TRIGGER_API, TRIGGER_CHAT,
        Origin, channel_origin, external_origin, plan_origin,
    )

    db = Database(db_path, workspace=workspace)
    await db.connect()
    try:
        owner = (await db.list_accounts())[0]
        user = await actor_for_account(db, owner["id"])

        sessions = [
            ("snap-release", "Ship release 1.4", 18, None, "web", Origin(TRIGGER_CHAT)),
            ("snap-fork", "Shorter changelog", 16, "snap-release", "web",
             Origin(TRIGGER_CHAT, {DETAIL_FORK_OF: "snap-release"})),
            ("snap-slack", "Release sign-off", 14, "snap-release", "slack",
             channel_origin("slack", "slack:C0SNAP:1700000000.000100", "release")),
            ("snap-plan", "Pin the clock in the date parser test", 12, "snap-release", "web",
             plan_origin("plan-snap-1", "task-snap-1")),
            ("snap-chat", "Fix the flaky date parser test", 10, "snap-plan", "web", Origin(TRIGGER_CHAT)),
            ("snap-codex", "Tidy the date helpers", 8, "snap-release", "external", external_origin("codex")),
            ("snap-deploy", "Nightly deploy failed", 6, None, "hook", Origin(TRIGGER_API, {DETAIL_HOOK: "deploy"})),
            ("snap-telegram", "Weekend trip ideas", 4, None, "telegram",
             channel_origin("telegram", "telegram:1001", "Trips")),
            ("snap-trip-fork", "A cheaper trip", 3, "snap-telegram", "web",
             Origin(TRIGGER_CHAT, {DETAIL_FORK_OF: "snap-telegram"})),
            ("snap-email", "Invoice from the print shop", 2, None, "email", channel_origin("email", "email:1001")),
            ("snap-older", "Draft the release notes", 0, None, "web", Origin(TRIGGER_CHAT)),
        ]
        for session_id, title, _last_activity_minute, parent, source, origin in sessions:
            await db.create_session(session_id, title=title, source=source, parent_session_id=parent,
                                    actor=user, origin=origin)

        await db.add_message(
            "snap-chat", "user", "The date parser test fails about once a week in CI. Can you find out why?",
            created_at=minute(1), actor=user,
        )
        await db.add_message(
            "snap-chat", "assistant",
            "The test builds its expected value from the local clock, so it fails when CI runs across midnight UTC.",
            blocks=[
                {"type": "tool_call", "tool": "Bash", "input": {"command": "grep -rn 'parse_date' tests/"},
                 "tool_use_id": "tu1", "result": "tests/test_dates.py:12: assert parse_date(s) == today()",
                 "is_error": False},
                {"type": "tool_call", "tool": "Read", "input": {"file_path": "tests/test_dates.py"},
                 "tool_use_id": "tu2", "result": "def test_parse():\n    s = today().isoformat()\n    ...",
                 "is_error": False},
                {"type": "text", "content": (
                    "The test builds its expected value from the local clock, so it fails when CI runs "
                    "across midnight UTC.\n\nFix: pass a fixed date into the test instead of `today()`."
                )},
            ],
            created_at=minute(2), actor=None,
        )
        await db.add_message("snap-older", "user", "Draft release notes from the merged PRs.",
                             created_at=minute(0), actor=user)
        await db.add_message(
            "snap-older", "assistant", "The deck is in decks/demo.",
            blocks=[
                {"type": "tool_call", "tool": "Write",
                 "input": {"file_path": str(workspace / "decks" / "demo" / "index.html"), "content": "..."},
                 "tool_use_id": "tu-deck", "result": "File written", "is_error": False},
                {"type": "tool_call", "tool": "Write",
                 "input": {"file_path": str(workspace / "decks" / "live.html"), "content": "..."},
                 "tool_use_id": "tu-live", "result": "File written", "is_error": False},
                {"type": "tool_call", "tool": "Write",
                 "input": {"file_path": str(workspace / "decks" / "notes.md"), "content": "..."},
                 "tool_use_id": "tu-notes", "result": "File written", "is_error": False},
                {"type": "tool_call", "tool": "Write",
                 "input": {"file_path": str(workspace / "decks" / "cost.csv"), "content": "..."},
                 "tool_use_id": "tu-cost", "result": "File written", "is_error": False},
                {"type": "text", "content": "The deck is in decks/demo."},
            ],
            created_at=minute(1), actor=None,
        )

        # --- Demo tasks: every board column populated -----------------------
        # (task_id, title, status, tags, deadline)
        demo_tasks = [
            ("task-backlog-1", "Add a retry budget to the webhook sender", "backlog", "reliability", None),
            ("task-backlog-2", "Document the cron schedule format", "backlog", "docs", None),
            ("task-backlog-3", "Investigate memory growth in long sessions", "backlog", "perf", None),
            ("task-snap-1", "Pin the clock in the date parser test", "pending", "tests", "2026-01-20"),
            ("task-pending-2", "Upgrade to the new Claude Agent SDK", "pending", "deps", None),
            ("task-pending-3", "Add Slack thread support to the gateway", "pending", "gateway,slack", "2026-01-22"),
            ("task-pending-4", "Rotate the staging API keys", "pending", "security", "2026-01-16"),
            ("task-planreview-1", "Migrate session storage to the new schema", "plan_review", "db", None),
            ("task-planreview-2", "Split the artifact upload service out", "plan_review", "artifacts", None),
            ("task-planreview-3", "Create a changelog-writer skill", "plan_review", "skills", None),
            ("task-snap-2", "Draft the release notes", "in_progress", "docs", None),
            ("task-inprogress-2", "Fix the flaky date parser test", "in_progress", "tests,bug", None),
            ("task-inprogress-3", "Wire up the usage dashboard", "in_progress", "frontend", "2026-01-18"),
            ("task-done-1", "Add dark mode to the web UI", "done", "frontend", None),
            ("task-done-2", "Ship release 1.4", "done", "release", None),
            ("task-done-3", "Set up the nightly deploy", "done", "infra,ci", None),
        ]
        for task_id, title, status, tags, deadline in demo_tasks:
            await db.upsert_task(
                task_id, f"memory/tasks/active/{task_id}.md", title,
                status=status, tags=tags, deadline=deadline,
                content=f"# {title}\n\nDemo task seeded for the UI mock.",
            )

        # --- Demo plans: a spread across the filter states ------------------
        # (plan_id, task_id, status, plan_type, version, model, summary, content)
        demo_plans = [
            ("plan-snap-1", "task-snap-1", "pending", "generic", 2, "claude-opus-4-8",
             "Inject a fixed clock into the test",
             "# Plan\n\n1. Inject a fixed date.\n2. Run the test 100 times.\n3. Drop the `today()` call."),
            ("plan-planreview-1", "task-planreview-1", "pending", "generic", 3, "claude-opus-4-8",
             "Online migration in three phases",
             "# Migration plan\n\n1. Dual-write to the new schema.\n2. Backfill.\n3. Cut reads over."),
            ("plan-planreview-2", "task-planreview-2", "pending", "generic", 1, "claude-sonnet-5",
             "Extract the upload service behind a relay",
             "# Plan\n\n1. Stand up the relay.\n2. Move the upload routes.\n3. Deprecate the old path."),
            ("plan-skill", "task-planreview-3", "pending", "skill-create", 1, "claude-opus-4-8",
             "A changelog-writer skill",
             "# Skill: changelog-writer\n\nSummarize merged PRs into release notes."),
            ("plan-flaky", "task-inprogress-2", "approved", "generic", 1, "claude-opus-4-8",
             "Retry the parser test once",
             "# Plan\n\n1. Mark the test as flaky.\n2. Retry it once."),
            ("plan-usage", "task-inprogress-3", "implementing", "generic", 1, "claude-sonnet-5",
             "Build the usage dashboard page",
             "# Plan\n\n1. Add the usage API.\n2. Chart spend by day."),
            ("plan-declined", "task-backlog-3", "declined", "generic", 1, "claude-opus-4-8",
             "Rewrite the parser in Rust",
             "# Plan\n\nRewrite the hot path in Rust.\n\n_Declined: not worth the complexity yet._"),
        ]
        for plan_id, task_id, status, plan_type, version, model, summary, content in demo_plans:
            await db.create_plan(plan_id, task_id, content, model=model, version=version,
                                 plan_type=plan_type, summary=summary)
            if status != "pending":
                await db.update_plan(plan_id, status=status)
        # Sentence case for the status labels (the migration ships "In Progress").
        await db.db.execute("UPDATE task_statuses SET label = 'In progress' WHERE name = 'in_progress'")
        await db.db.commit()

        await db.create_notification("notif-snap-1", "snap-deploy", "question",
                                     "Roll back the nightly deploy?",
                                     body="The smoke test failed on two of five hosts.",
                                     options=["Roll back", "Wait"])
        await db.update_notification("notif-snap-1", channels_delivered='["web"]')
        # Otherwise every browser's first WebSocket connect creates a session with a random id.
        await db.set_channel_session("web:default", "snap-chat")

        await pin_timestamps(db, {session_id: minute(m) for session_id, _, m, *_ in sessions})
    finally:
        await db.close()


async def pin_timestamps(db, session_times: dict[str, str]) -> None:
    for session_id, at in session_times.items():
        await db.db.execute(
            "UPDATE sessions SET created_at = ?, updated_at = ?, last_activity_at = ? WHERE id = ?",
            (at, at, at, session_id),
        )
    for table, columns in {
        "tasks": ("created_at", "updated_at"),
        "plans": ("created_at",),
        "notifications": ("created_at",),
    }.items():
        for column in columns:
            await db.db.execute(f"UPDATE {table} SET {column} = ?", (minute(0),))
    await db.db.commit()


def main() -> None:
    root, port = Path(sys.argv[1]).resolve(), int(sys.argv[2])
    shutil.rmtree(root, ignore_errors=True)
    config_dir = write_config(root, port)
    os.environ["NERVE_HOME"] = str(root / "home")
    (root / "home").mkdir(mode=0o700)

    from nerve.config import load_config, set_config
    from nerve.migrate import bootstrap_identity_sync
    from nerve.paths import db_path

    config = load_config(config_dir)
    set_config(config)
    bootstrap_identity_sync(config, display_name="Alice", passwordless=True)
    asyncio.run(seed(db_path(), root / "workspace"))

    os.execvp(sys.executable, [sys.executable, "-m", "nerve", "-c", str(config_dir), "start", "-f"])


if __name__ == "__main__":
    main()

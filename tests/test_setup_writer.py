"""The installer's writing path, pinned byte for byte — and the web writers.

``SetupWizard``'s writers live in :mod:`nerve.setup_writer` so the web wizard
can call the same code the installer does. The extraction has to be invisible
to ``nerve init``: these tests run the writing path on fixed
:class:`SetupChoices` and compare **every byte** it produces against goldens
captured from the installer before the move.

The goldens in ``tests/fixtures/setup_writer/`` are therefore evidence, not
convenience. A diff here means the installer's output changed — regenerating
them to make a failure go away is how a fresh install silently stops being
reproducible.

Shapes:

* ``personal`` — a personal install on a direct Anthropic key, with Telegram,
  sync sources, gmail accounts and two productivity crons;
* ``worker`` — a worker install on Bedrock, behind the local proxy, deployed
  with Docker, with an AWS profile and no Telegram;
* ``unattended-personal`` / ``unattended-worker`` — ``run_non_interactive``
  with a deterministic environment, including the workspace files whose
  placeholders the unattended path leaves untouched;
* ``slim`` / ``slim-docker`` — the host-side half of the default
  ``nerve init`` (no mode, no templates, no cron catalogue).
"""

from __future__ import annotations

import os
import re
import stat
import subprocess
from pathlib import Path
from unittest import mock

import pytest
import yaml

from nerve import setup_writer
from nerve.agent.tools.schemas import (
    PLAN_LIST_SCHEMA, PLAN_PROPOSE_SCHEMA, TASK_CREATE_SCHEMA, TASK_LIST_SCHEMA,
)
from nerve.bootstrap import SetupChoices, SetupWizard, run_non_interactive
from nerve.config import DEFAULT_MODEL, NerveConfig
from nerve.onboarding_catalog import WorkSelection
from nerve.setup_writer import (
    TASK_DESCRIPTION_TOKEN,
    TASK_ONBOARDING_MARKER,
    apply_mode,
    apply_profile_templates,
    choices_from_config,
    describe_cron,
    merge_machine_paths,
    merge_private_paths,
    merge_settings_defaults,
    render_task_md,
    render_work_description,
    task_description_from,
    task_onboarding_pending,
    work_selection_from,
    workspace_mode,
    write_config_yaml,
    write_cron_jobs,
    write_slim_install,
    write_workspace_settings,
)
from nerve.workspace import initialize_workspace, read_manifest, template_file

FIXTURES = Path(__file__).parent / "fixtures" / "setup_writer"

# Every secret here is a placeholder. They are in the goldens on purpose: the
# point of the comparison is that the wizard puts each value in exactly one
# file, and a test that elided them could not see a key landing in the tracked
# layer.
_ANTHROPIC_KEY = "anthropic-key-placeholder"
_OPENAI_KEY = "openai-key-placeholder"
_TELEGRAM_BOT_TOKEN = "0000000000:telegram-bot-token-placeholder"
_TELEGRAM_API_HASH = "telegram-api-hash-placeholder"
_GITHUB_TOKEN = "github-token-placeholder"
_OAUTH_TOKEN = "claude-oauth-token-placeholder"

# The generated signing secret is different on every run, and so is a bcrypt
# salt. Both are replaced before the comparison — what is being pinned is that
# they are written, to that file, under that key.
_JWT_SECRET = re.compile(r"jwt_secret: [0-9a-f]{64}")
_PASSWORD_HASH = re.compile(r"password_hash: \$2[aby]\$\d{2}\$[./A-Za-z0-9]{53}")

# The files the writing path produces, as ``golden name -> path under the run``.
#
# The goldens carry a ``.golden`` suffix because ``config.yaml`` and
# ``config.local.yaml`` are in the repository's .gitignore — an install's own
# files, named for what they are. Without the suffix the two most important
# fixtures are never committed, and this whole comparison passes for whoever
# generated them and fails for everybody else, which is the opposite of what a
# golden test is for.
_PRODUCED = {
    "config.yaml": "config/config.yaml",
    "config.local.yaml": "config/config.local.yaml",
    "settings.yaml": "workspace/config/settings.yaml",
    "cron-system.yaml": "workspace/config/cron/system.yaml",
    "cron-jobs.yaml": "workspace/config/cron/jobs.yaml",
}
_SLIM_PRODUCED = {
    "config.yaml": "config/config.yaml",
    "config.local.yaml": "config/config.local.yaml",
    "settings.yaml": "workspace/config/settings.yaml",
}
_GOLDEN_SUFFIX = ".golden"


def personal_choices(workspace: Path) -> SetupChoices:
    return SetupChoices(
        deployment="server",
        mode="personal",
        anthropic_api_key=_ANTHROPIC_KEY,
        openai_api_key=_OPENAI_KEY,
        provider_type="anthropic",
        workspace_path=workspace,
        timezone="Europe/Berlin",
        user_name="Alice Example",
        telegram_bot_token=_TELEGRAM_BOT_TOKEN,
        telegram_allowed_users=[111111, 222222],
        enabled_crons=["inbox-processor", "task-planner"],
        github_sync=True,
        gmail_sync=True,
        gmail_accounts=["alice@example.invalid"],
        telegram_sync=True,
        telegram_api_id=1234567,
        telegram_api_hash=_TELEGRAM_API_HASH,
        github_token=_GITHUB_TOKEN,
    )


def worker_choices(workspace: Path) -> SetupChoices:
    return SetupChoices(
        deployment="docker",
        mode="worker",
        use_proxy=True,
        provider_type="bedrock",
        aws_region="eu-central-1",
        aws_profile="nerve-worker",
        workspace_path=workspace,
        timezone="UTC",
        enabled_crons=["skill-reviser"],
        claude_oauth_token=_OAUTH_TOKEN,
        task_description="Keep the build green.",
    )


def _scrub(text: str, root: Path) -> str:
    text = _JWT_SECRET.sub("jwt_secret: <generated>", text)
    text = _PASSWORD_HASH.sub("password_hash: <bcrypt>", text)
    # The run's own temporary directory is the one other value that cannot
    # be fixed: config.yaml records the workspace as an absolute path
    # (expanded exactly as the config loader would).
    return text.replace(str(root), "<root>")


def run_writers(root: Path, choices: SetupChoices) -> dict[str, str]:
    """Run the installer's writing path and return what it wrote.

    Exactly the four writers ``SetupWizard._apply`` calls, in the order it
    calls them, and nothing else: no workspace scaffold, no backups, no web
    build. The keys are the golden names of :data:`_PRODUCED`.
    """
    config_dir = root / "config"
    config_dir.mkdir(parents=True, exist_ok=True)

    wizard = SetupWizard(config_dir)
    wizard.choices = choices
    wizard._write_config_yaml()
    wizard._write_workspace_settings()
    wizard._write_config_local_yaml()
    wizard._write_cron_jobs()

    produced = {}
    for name, relative in _PRODUCED.items():
        path = root / relative
        assert path.exists(), f"the writers did not produce {relative}"
        produced[name] = _scrub(path.read_text(encoding="utf-8"), root)
    return produced


def run_unattended(
    root: Path, mode: str, extra: dict[str, str], *, on_path: tuple[str, ...] = (),
) -> dict[str, str]:
    """``run_non_interactive`` under a deterministic environment.

    No CLIs on PATH but those *on_path* names (so by default no source is
    auto-enabled), no web build, a fixed credential and timezone. The extra
    files are the workspace files whose placeholders the unattended path must
    leave exactly as the template has them (only the terminal wizard, given a
    name, fills them in).
    """

    def which(name: str, *args: object, **kwargs: object) -> str | None:
        return f"/usr/bin/{name}" if name in on_path else None

    config_dir = root / "config"
    config_dir.mkdir(parents=True, exist_ok=True)
    env = {
        key: value for key, value in os.environ.items()
        if not key.startswith("NERVE_") or key == "NERVE_HOME"
    }
    for key in ("ANTHROPIC_API_KEY", "CLAUDE_CODE_OAUTH_TOKEN", "GH_TOKEN", "OPENAI_API_KEY"):
        env.pop(key, None)
    env.update({
        "ANTHROPIC_API_KEY": "sk-ant-REPLACE",
        "NERVE_MODE": mode,
        "NERVE_WORKSPACE": str(root / "workspace"),
        "NERVE_TIMEZONE": "Europe/Berlin",
        "NERVE_TASK": "Keep the build green." if mode == "worker" else "",
    })
    with mock.patch.dict(os.environ, env, clear=True), \
            mock.patch("nerve.bootstrap.shutil.which", side_effect=which), \
            mock.patch.object(SetupWizard, "_build_web_ui", lambda self: None):
        run_non_interactive(config_dir)
    produced = {}
    for name, relative in {**_PRODUCED, **extra}.items():
        produced[name] = _scrub((root / relative).read_text(encoding="utf-8"), root)
    return produced


def run_slim(root: Path, choices: SetupChoices, **kwargs) -> dict[str, str]:
    write_slim_install(choices, root / "config", **kwargs)
    produced = {}
    for name, relative in _SLIM_PRODUCED.items():
        text = (root / relative).read_text(encoding="utf-8")
        text = _JWT_SECRET.sub("jwt_secret: REDACTED", text)
        produced[name] = text.replace(str(root), "<root>")
    return produced


@pytest.fixture
def personal(tmp_path: Path) -> dict[str, str]:
    return run_writers(tmp_path, personal_choices(tmp_path / "workspace"))


@pytest.fixture
def worker(tmp_path: Path) -> dict[str, str]:
    return run_writers(tmp_path, worker_choices(tmp_path / "workspace"))


def _assert_matches_golden(produced: dict[str, str], shape: str) -> None:
    for name, text in produced.items():
        golden = FIXTURES / shape / (name + _GOLDEN_SUFFIX)
        assert golden.exists(), (
            f"no golden for {shape}/{name} — it was captured from the installer "
            "before the writers moved; see this module's docstring"
        )
        expected = golden.read_text(encoding="utf-8")
        assert text == expected, (
            f"{shape}/{name} differs from what the installer used to write. "
            "This is the regression the extraction must not cause; do not "
            "regenerate the golden to silence it."
        )


class TestInstallerOutputIsUnchanged:
    """The whole point of the extraction: `nerve init` writes the same bytes."""

    def test_no_golden_is_gitignored(self) -> None:
        """A fixture the repository ignores is a comparison nobody else runs.

        ``config.yaml`` and ``config.local.yaml`` are gitignored by name — they
        are what a real install calls its own files — so goldens under those
        names would exist only on the machine that generated them. Asserted
        against ``git check-ignore`` rather than ``git ls-files`` so the test
        passes in a work tree where the fixtures are staged but not yet
        committed; a source export skips it.
        """
        repo = Path(__file__).parent.parent
        goldens = sorted(FIXTURES.rglob("*" + _GOLDEN_SUFFIX))
        assert goldens, "no goldens at all"
        try:
            result = subprocess.run(
                ["git", "check-ignore", "-q", *[str(g.relative_to(repo)) for g in goldens]],
                cwd=repo, capture_output=True, text=True,
            )
        except OSError as e:
            pytest.skip(f"git is not available: {e}")
        if result.returncode == 128:
            pytest.skip("not a git work tree")
        # 0 = at least one path is ignored; 1 = none is.
        assert result.returncode == 1, "a golden fixture is ignored by .gitignore"

    def test_personal_install(self, personal: dict[str, str]) -> None:
        _assert_matches_golden(personal, "personal")

    def test_worker_install(self, worker: dict[str, str]) -> None:
        _assert_matches_golden(worker, "worker")

    def test_unattended_personal_install(self, tmp_path: Path) -> None:
        produced = run_unattended(tmp_path, "personal", {"USER.md": "workspace/USER.md"})
        _assert_matches_golden(produced, "unattended-personal")
        # The unattended path has no name, so the placeholders stay.
        assert "{{NAME}}" in produced["USER.md"]
        assert "{{TIMEZONE}}" in produced["USER.md"]

    def test_unattended_worker_install(self, tmp_path: Path) -> None:
        produced = run_unattended(tmp_path, "worker", {"TASK.md": "workspace/TASK.md"})
        _assert_matches_golden(produced, "unattended-worker")
        # The worker template with the description in place — the same file
        # the web Mode step and ``nerve init --terminal`` write — still
        # carrying the marker that onboarding_done deletes.
        assert produced["TASK.md"].startswith("# Task\n")
        assert produced["TASK.md"] == render_task_md("Keep the build green.")
        assert produced["TASK.md"].splitlines()[1].startswith(TASK_ONBOARDING_MARKER)
        assert TASK_DESCRIPTION_TOKEN not in produced["TASK.md"]

    def test_slim_install(self, tmp_path: Path) -> None:
        produced = run_slim(tmp_path, SetupChoices(
            deployment="server", workspace_path=tmp_path / "workspace",
            gateway_host="127.0.0.1", gateway_port=8977,
        ))
        _assert_matches_golden(produced, "slim")

    def test_slim_docker_install_carries_the_published_port_in_config_yaml(
        self, tmp_path: Path,
    ) -> None:
        produced = run_slim(tmp_path, SetupChoices(
            deployment="docker", workspace_path=Path("/root/nerve-workspace"),
            gateway_host="0.0.0.0", gateway_port=8977,
        ), host_workspace=tmp_path / "workspace")
        _assert_matches_golden(produced, "slim-docker")
        machine = yaml.safe_load(produced["config.yaml"])
        assert machine["gateway"] == {"host": "0.0.0.0", "port": 8977}
        assert machine["workspace"] == "/root/nerve-workspace"

    def test_every_file_the_writers_produce_is_covered(
        self, tmp_path: Path,
    ) -> None:
        """A writer that starts producing a new file must land in the goldens.

        Without this the comparison silently stops covering whatever was added
        — the failure mode of every golden test.
        """
        run_writers(tmp_path, personal_choices(tmp_path / "workspace"))
        written = {
            str(path.relative_to(tmp_path))
            for path in tmp_path.rglob("*")
            if path.is_file()
        }
        assert written == set(_PRODUCED.values())

    def test_the_terminal_wizard_fills_the_name_when_given_one(self, tmp_path: Path) -> None:
        """C26: ``nerve init --terminal`` with a name now writes it into USER.md
        (the old code replaced ``{{USER_NAME}}``, a token the template never
        had). The timezone line is filled under the same gate."""
        config_dir = tmp_path / "config"
        config_dir.mkdir()
        wizard = SetupWizard(config_dir)
        wizard.choices = personal_choices(tmp_path / "workspace")
        with mock.patch.object(SetupWizard, "_build_web_ui", lambda self: None):
            wizard._apply()
        user_md = (tmp_path / "workspace" / "USER.md").read_text(encoding="utf-8")
        assert "- **Name:** Alice Example" in user_md
        assert "- **Timezone:** Europe/Berlin" in user_md
        assert "{{" not in user_md.split("## Who They Are")[0]


class TestSecretsLandInExactlyOneLayer:
    """Where each answer goes is the property the layering rests on.

    Byte comparison would catch a move, but not say what broke; this says it.
    """

    def test_no_secret_reaches_the_tracked_layer(self, personal: dict[str, str]) -> None:
        tracked = personal["settings.yaml"] + personal["cron-system.yaml"]
        for secret in (
            _ANTHROPIC_KEY, _OPENAI_KEY, _TELEGRAM_BOT_TOKEN,
            _TELEGRAM_API_HASH, _GITHUB_TOKEN,
        ):
            assert secret not in tracked

    def test_secrets_are_in_the_private_file(self, personal: dict[str, str]) -> None:
        local = yaml.safe_load(personal["config.local.yaml"])
        assert local["anthropic_api_key"] == _ANTHROPIC_KEY
        assert local["openai_api_key"] == _OPENAI_KEY
        assert local["telegram"]["bot_token"] == _TELEGRAM_BOT_TOKEN
        assert local["sync"]["telegram"]["api_hash"] == _TELEGRAM_API_HASH
        assert local["github_token"] == _GITHUB_TOKEN
        assert local["auth"]["jwt_secret"] == "<generated>"

    def test_the_machine_layer_holds_only_this_box(self, personal: dict[str, str]) -> None:
        machine = yaml.safe_load(personal["config.yaml"])
        assert machine["deployment"] == "server"
        assert machine["telegram"] == {"enabled": True}
        assert machine["sync"]["gmail"]["accounts"] == ["alice@example.invalid"]
        # Shared behaviour is not duplicated here: config.yaml shadows the
        # tracked file, so a portable key written to both would make the
        # tracked copy dead weight.
        assert "timezone" not in machine
        assert "agent" not in machine

    def test_the_tracked_layer_holds_shared_behaviour(self, personal: dict[str, str]) -> None:
        portable = yaml.safe_load(personal["settings.yaml"])
        assert portable["timezone"] == "Europe/Berlin"
        assert portable["gateway"] == {"host": "0.0.0.0", "port": 8900}
        assert portable["provider"] == {"type": "anthropic"}
        assert portable["sync"]["github"]["enabled"] is True

    def test_a_bedrock_worker_writes_its_region_and_prefixed_models(
        self, worker: dict[str, str],
    ) -> None:
        portable = yaml.safe_load(worker["settings.yaml"])
        assert portable["provider"] == {"type": "bedrock", "aws_region": "eu-central-1"}
        assert portable["agent"]["model"].startswith("eu.anthropic.")
        machine = yaml.safe_load(worker["config.yaml"])
        assert machine["provider"] == {"aws_profile": "nerve-worker"}
        assert machine["proxy"] == {"enabled": True, "port": 8317}
        assert machine["docker"] == {"extra_mounts": []}

    def test_a_password_is_hashed_into_the_private_file_only(
        self, tmp_path: Path,
    ) -> None:
        choices = personal_choices(tmp_path / "workspace")
        choices.password = "correct-horse-battery-staple"
        produced = run_writers(tmp_path, choices)
        assert "password_hash: <bcrypt>" in produced["config.local.yaml"]
        assert "password_hash" not in produced["settings.yaml"]
        assert "password_hash" not in produced["config.yaml"]

    def test_the_web_only_fields_leave_the_installer_bytes_alone(self, tmp_path: Path) -> None:
        """Every field added for the web steps defaults to "not stated"."""
        machine, portable, _ = setup_writer.build_config_layers(SetupChoices())
        assert "slack" not in machine and "slack" not in portable
        assert portable["agent"]["model"] == DEFAULT_MODEL
        assert portable["quiet_start"] == "02:00"
        assert "slack" not in setup_writer.build_config_local(SetupChoices())

    def test_the_web_fields_land_where_the_table_says(self) -> None:
        choices = SetupChoices(
            agent_model="claude-sonnet-4-6", agent_effort="medium",
            quiet_start="22:00", quiet_end="07:00",
            slack_enabled=True, slack_allow_users=["U0123456789"],
            slack_allow_direct_messages=True, slack_allow_channels=[],
            slack_bot_token="xoxb-REPLACE", slack_app_token="xapp-REPLACE",
            telegram_enabled=False, mode="worker",
        )
        machine, portable, _ = setup_writer.build_config_layers(choices)
        assert portable["agent"]["model"] == "claude-sonnet-4-6"
        assert portable["agent"]["cron_model"] == "claude-sonnet-4-6"  # the pick is the cron model too
        assert portable["agent"]["effort"] == "medium"
        assert (portable["quiet_start"], portable["quiet_end"]) == ("22:00", "07:00")
        assert machine["slack"] == {"enabled": True}
        assert portable["slack"] == {
            "allow_users": ["U0123456789"], "allow_direct_messages": True, "allow_channels": [],
        }
        # A worker can carry the Telegram switch when the web step states it.
        assert machine["telegram"] == {"enabled": False}
        local = setup_writer.build_config_local(choices)
        assert local["slack"] == {"bot_token": "xoxb-REPLACE", "app_token": "xapp-REPLACE"}


class TestPublicationNeverTruncates:
    """A failed write must leave the previous file, not part of the new one."""

    def _install(self, tmp_path: Path) -> SetupChoices:
        config_dir = tmp_path / "config"
        config_dir.mkdir(parents=True, exist_ok=True)
        choices = personal_choices(tmp_path / "workspace")
        write_config_yaml(choices, config_dir)
        write_workspace_settings(choices)
        write_cron_jobs(choices)
        return choices

    def test_a_failed_settings_write_leaves_the_original(
        self, tmp_path: Path, monkeypatch,
    ) -> None:
        self._install(tmp_path)
        settings = tmp_path / "workspace" / "config" / "settings.yaml"
        before = settings.read_bytes()
        assert b"agent" in before

        def _explode(*_args, **_kwargs):
            raise OSError("no room on the device")

        monkeypatch.setattr(setup_writer, "publish_text", _explode)
        with pytest.raises(OSError):
            setup_writer.merge_settings_paths(
                tmp_path / "workspace", {"timezone": "Pacific/Auckland"},
            )
        assert settings.read_bytes() == before
        assert not settings.with_name("settings.yaml.tmp").exists()

    def test_a_failed_dump_leaves_the_original(
        self, tmp_path: Path, monkeypatch,
    ) -> None:
        self._install(tmp_path)
        settings = tmp_path / "workspace" / "config" / "settings.yaml"
        before = settings.read_bytes()

        def _explode(*_args, **_kwargs):
            raise ValueError("cannot represent that")

        monkeypatch.setattr(setup_writer.yaml, "safe_dump", _explode)
        with pytest.raises(ValueError):
            setup_writer.merge_settings_paths(
                tmp_path / "workspace", {"timezone": "Pacific/Auckland"},
            )
        assert settings.read_bytes() == before

    def test_a_failed_cron_publication_leaves_the_original(
        self, tmp_path: Path, monkeypatch,
    ) -> None:
        self._install(tmp_path)
        system = tmp_path / "workspace" / "config" / "cron" / "system.yaml"
        before = system.read_bytes()

        plan = setup_writer.plan_optional_crons(
            tmp_path / "workspace", {"inbox-processor"},
        )
        assert plan.changes_anything

        def _explode(*_args, **_kwargs):
            raise OSError("no room on the device")

        monkeypatch.setattr(setup_writer, "publish_text", _explode)
        with pytest.raises(OSError):
            plan.publish()
        assert system.read_bytes() == before

    def test_a_failed_config_yaml_write_leaves_the_original(
        self, tmp_path: Path, monkeypatch,
    ) -> None:
        """The init-path config.yaml is published atomically now too."""
        choices = self._install(tmp_path)
        target = tmp_path / "config" / "config.yaml"
        before = target.read_bytes()
        monkeypatch.setattr(setup_writer.yaml, "safe_dump", mock.Mock(side_effect=ValueError("x")))
        with pytest.raises(ValueError):
            write_config_yaml(choices, tmp_path / "config")
        assert target.read_bytes() == before
        assert not target.with_name("config.yaml.tmp").exists()

    def test_publishing_keeps_the_destination_mode(self, tmp_path: Path) -> None:
        target = tmp_path / "tracked.yaml"
        target.write_text("first: 1\n", encoding="utf-8")
        target.chmod(0o644)
        setup_writer.publish_text(target, "second: 2\n")
        assert target.read_text(encoding="utf-8") == "second: 2\n"
        assert stat.S_IMODE(target.stat().st_mode) == 0o644


class TestMergeWriters:
    def test_merge_private_keeps_mode_0600(self, tmp_path: Path) -> None:
        local = tmp_path / "config.local.yaml"
        merge_private_paths(local, {"anthropic_api_key": "sk-ant-REPLACE"})
        assert stat.S_IMODE(local.stat().st_mode) == 0o600
        merge_private_paths(local, {"openai_api_key": "sk-REPLACE", "anthropic_api_key": None})
        assert stat.S_IMODE(local.stat().st_mode) == 0o600
        data = yaml.safe_load(local.read_text(encoding="utf-8"))
        assert data == {"openai_api_key": "sk-REPLACE"}
        assert local.read_text(encoding="utf-8").startswith("# Nerve — Secrets")

    def test_merge_machine_keeps_mode_and_header(self, tmp_path: Path) -> None:
        machine = tmp_path / "config.yaml"
        write_config_yaml(SetupChoices(workspace_path=tmp_path / "ws"), tmp_path)
        machine.chmod(0o664)
        header = setup_writer.leading_comment(machine.read_text(encoding="utf-8"))
        merge_machine_paths(machine, {"telegram.enabled": True, "sync.gmail.accounts": ["a@example.com"]})
        text = machine.read_text(encoding="utf-8")
        assert text.startswith(header)
        assert stat.S_IMODE(machine.stat().st_mode) == 0o664
        data = yaml.safe_load(text)
        assert data["telegram"] == {"enabled": True}
        assert data["workspace"] == str(tmp_path / "ws")

    def test_merge_settings_defaults_only_fills_missing(self, tmp_path: Path) -> None:
        ws = tmp_path / "ws"
        setup_writer.merge_settings_paths(ws, {"agent.model": "claude-sonnet-4-6", "timezone": "UTC"})
        outcome = merge_settings_defaults(ws, {
            "agent.model": DEFAULT_MODEL, "agent.effort": "max", "quiet_start": "02:00",
        })
        assert outcome.wrote
        assert set(outcome.added) == {"agent.effort", "quiet_start"}
        data = yaml.safe_load((ws / "config" / "settings.yaml").read_text(encoding="utf-8"))
        assert data["agent"] == {"model": "claude-sonnet-4-6", "effort": "max"}
        assert data["timezone"] == "UTC"
        again = merge_settings_defaults(ws, {"agent.model": "x", "agent.effort": "y"})
        assert again.status == "unchanged"


class TestSlimInstall:
    def test_slim_layout_needs_no_migration(self, tmp_path: Path) -> None:
        """The slim layout must not read as a legacy monolith: `nerve start`
        would otherwise rewrite config.yaml into config.yaml.migrated."""
        from nerve.migrate import is_migrated, maybe_migrate

        config_dir = tmp_path / "config"
        ws = tmp_path / "workspace"
        write_slim_install(SetupChoices(
            deployment="server", workspace_path=ws, gateway_host="127.0.0.1", gateway_port=8977,
        ), config_dir)
        assert is_migrated(config_dir, workspace=ws)
        maybe_migrate(config_dir, workspace=ws)
        assert not (config_dir / "config.yaml.migrated").exists()
        assert (config_dir / "config.yaml").exists()

    def test_slim_docker_layout_needs_no_migration_either(self, tmp_path: Path) -> None:
        """`gateway.*` in config.yaml is portable, but the tracked settings
        already carry content, so the migration leaves it alone."""
        from nerve.migrate import is_migrated

        config_dir = tmp_path / "config"
        ws = tmp_path / "workspace"
        write_slim_install(SetupChoices(
            deployment="docker", workspace_path=ws, gateway_host="0.0.0.0", gateway_port=8977,
        ), config_dir, host_workspace=ws)
        assert is_migrated(config_dir, workspace=ws)

    def test_slim_rerun_keeps_jwt_secret_and_hand_edits(self, tmp_path: Path) -> None:
        config_dir = tmp_path / "config"
        ws = tmp_path / "workspace"
        choices = SetupChoices(deployment="server", workspace_path=ws, gateway_port=8977)
        first = write_slim_install(choices, config_dir)
        assert first.jwt_created
        local = config_dir / "config.local.yaml"
        local_before = local.read_bytes()
        # Hand edits in the other two files survive a re-run.
        merge_machine_paths(config_dir / "config.yaml", {"docker.extra_mounts": ["~/code:/code"]})
        setup_writer.merge_settings_paths(ws, {"timezone": "Europe/Berlin"})
        second = write_slim_install(choices, config_dir)
        assert not second.jwt_created
        assert local.read_bytes() == local_before
        assert yaml.safe_load((config_dir / "config.yaml").read_text())["docker"] == {
            "extra_mounts": ["~/code:/code"],
        }
        settings = yaml.safe_load((ws / "config" / "settings.yaml").read_text())
        assert settings["timezone"] == "Europe/Berlin"
        assert settings["gateway"] == {"host": "0.0.0.0", "port": 8977}

    def test_slim_writes_no_mode_templates_and_no_cron_catalogue(self, tmp_path: Path) -> None:
        ws = tmp_path / "workspace"
        write_slim_install(SetupChoices(workspace_path=ws), tmp_path / "config")
        assert not (ws / "SOUL.md").exists()
        assert not (ws / "config" / "cron" / "system.yaml").exists()
        assert (ws / "config" / "cron" / "gates").is_dir()
        assert (ws / "skills").is_dir()
        assert workspace_mode(ws) is None

    def test_docker_harvested_credentials_are_merged_into_an_existing_local_file(
        self, tmp_path: Path,
    ) -> None:
        config_dir = tmp_path / "config"
        write_slim_install(SetupChoices(workspace_path=tmp_path / "ws"), config_dir)
        local = config_dir / "config.local.yaml"
        secret = yaml.safe_load(local.read_text())["auth"]["jwt_secret"]
        write_slim_install(SetupChoices(
            workspace_path=tmp_path / "ws", claude_oauth_token="sk-ant-oat01-REPLACE",
            github_token="ghp_REPLACE",
        ), config_dir)
        data = yaml.safe_load(local.read_text())
        assert data["auth"]["jwt_secret"] == secret
        assert data["claude_oauth_token"] == "sk-ant-oat01-REPLACE"
        assert data["github_token"] == "ghp_REPLACE"
        assert stat.S_IMODE(local.stat().st_mode) == 0o600


class TestApplyMode:
    def test_personal_writes_templates_defaults_and_cron(self, tmp_path: Path) -> None:
        ws = tmp_path / "ws"
        outcome = apply_mode(ws, "personal")
        assert "SOUL.md" in outcome.created and "USER.md" in outcome.created
        assert outcome.cron_written
        assert workspace_mode(ws) == "personal"
        settings = yaml.safe_load((ws / "config" / "settings.yaml").read_text())
        assert settings["telegram"] == {"dm_policy": "pairing", "stream_mode": "partial"}
        assert settings["memory"]["categories"][0]["name"] == "personal_info"
        assert "timezone" not in settings, "the About-you step owns the timezone"
        crons = setup_writer.list_optional_crons(ws)
        assert {c.id for c in crons if c.enabled} == {"inbox-processor", "task-planner", "machine-maintenance"}

    def test_apply_mode_never_overwrites_onboarded_task(self, tmp_path: Path) -> None:
        ws = tmp_path / "ws"
        first = apply_mode(ws, "worker", "Watch the nightly build for example/repo and propose fixes.")
        assert first.task_written
        task = ws / "TASK.md"
        text = task.read_text(encoding="utf-8")
        lines = text.splitlines()
        assert lines[0] == "# Task" and lines[1].startswith(TASK_ONBOARDING_MARKER)
        assert (
            "## Task description (as given)\n"
            "Watch the nightly build for example/repo and propose fixes.\n"
        ) in text
        assert TASK_DESCRIPTION_TOKEN not in text
        # Still pending (the marker stands): a second description replaces it.
        apply_mode(ws, "worker", "Something else entirely, twenty characters.")
        assert "Something else" in task.read_text(encoding="utf-8")
        # Once onboarding deleted the marker, the file is theirs.
        task.write_text(text.replace(lines[1] + "\n", "", 1), encoding="utf-8")
        again = apply_mode(ws, "worker", "A third description that must not land.")
        assert not again.task_written
        assert "third" not in task.read_text(encoding="utf-8")
        # So is a file an older version's onboarding structured (no marker ever).
        task.write_text("# Task\n\n## Mission\nKeep the build green.\n", encoding="utf-8")
        assert not apply_mode(ws, "worker", "A fourth description that must not land.").task_written
        assert "fourth" not in task.read_text(encoding="utf-8")
        assert workspace_mode(ws) == "worker"
        assert not (ws / "USER.md").exists()

    def test_worker_task_md_is_the_template_with_the_description(self, tmp_path: Path) -> None:
        """One ``TASK.md``: the template the MANIFEST lists, token replaced."""
        ws = tmp_path / "ws"
        description = (
            "Watch the nightly build for example/repo.\n\n"
            "Propose fixes before changing anything."
        )
        outcome = apply_mode(ws, "worker", description)
        assert outcome.task_written
        template = template_file("worker", "TASK.md").read_text(encoding="utf-8")
        produced = (ws / "TASK.md").read_text(encoding="utf-8")
        assert produced == template.replace(TASK_DESCRIPTION_TOKEN, description)
        assert produced == render_task_md(description)
        assert task_onboarding_pending(produced)
        assert task_description_from(produced) == description
        assert produced.rstrip().endswith(
            "Read the full guide: https://github.com/ClickHouse/nerve/blob/main/docs/worker-best-practices.md"
        )
        # The writer owns the file: the MANIFEST lists it (``nerve doctor``
        # expects it of a worker), the copier leaves it out, and without a
        # description the template gets an empty description section (never
        # a bare token), which the onboarding conversation fills.
        assert "TASK.md" in [name for name, _ in read_manifest("worker")]
        assert "TASK.md" not in outcome.created
        bare = tmp_path / "bare"
        assert apply_mode(bare, "worker").task_written is True
        written = (bare / "TASK.md").read_text(encoding="utf-8")
        assert TASK_DESCRIPTION_TOKEN not in written
        assert task_onboarding_pending(written) and task_description_from(written) == ""
        # A later call without a description keeps the file as it is.
        assert apply_mode(ws, "worker").task_written is False
        assert task_description_from((ws / "TASK.md").read_text(encoding="utf-8")) == description
        assert "TASK.md" in initialize_workspace(tmp_path / "copied", "worker")
        assert TASK_DESCRIPTION_TOKEN in (tmp_path / "copied" / "TASK.md").read_text(encoding="utf-8")

    def test_task_pending_is_the_marker_or_the_legacy_rule(self) -> None:
        filled = render_task_md("Keep the build green.")
        marker_line = filled.splitlines()[1]
        assert marker_line.startswith(TASK_ONBOARDING_MARKER)
        assert task_onboarding_pending(filled)
        # Sections filled but the marker left standing: the marker decides.
        half_done = filled.replace(
            "_(onboarding fills this in: one paragraph ending in the quality bar)_",
            "Keep CI green on org/repo-a.",
        )
        assert task_onboarding_pending(half_done)
        assert not task_onboarding_pending(filled.replace(marker_line + "\n", "", 1))
        # Files written by older versions: raw until onboarding added ``## Mission``.
        assert task_onboarding_pending("# Task\n\nKeep the build green.\n")
        assert not task_onboarding_pending("# Task\n\n## Mission\nKeep the build green.\n")
        assert not task_onboarding_pending("# Task: CI monitor — ci-bot\n\n## Identity\n…\n## Mission\n…\n")
        assert not task_onboarding_pending("")

    def test_task_description_from_reads_the_section(self) -> None:
        description = "Watch the nightly build.\n\nPropose fixes first."
        filled = render_task_md(description)
        assert task_description_from(filled) == description
        # Legacy raw form: everything after the heading.
        assert task_description_from("# Task\n\nKeep the build green.\n") == "Keep the build green."
        # Pending without a description yet (a bare template copy): empty, not None.
        assert task_description_from(template_file("worker", "TASK.md").read_text(encoding="utf-8")) == ""
        # Onboarded, either way: None — the file is the worker's.
        assert task_description_from(filled.replace(filled.splitlines()[1] + "\n", "", 1)) is None
        assert task_description_from("# Task\n\n## Mission\nKeep the build green.\n") is None

    def test_apply_mode_is_idempotent_and_keeps_edited_settings(self, tmp_path: Path) -> None:
        ws = tmp_path / "ws"
        apply_mode(ws, "personal")
        setup_writer.merge_settings_paths(ws, {"agent.model": "claude-sonnet-4-6"})
        (ws / "SOUL.md").write_text("# SOUL.md - Who You Are\n\nedited\n", encoding="utf-8")
        outcome = apply_mode(ws, "personal")
        assert outcome.created == ()
        assert not outcome.cron_written
        assert (ws / "SOUL.md").read_text(encoding="utf-8").endswith("edited\n")
        settings = yaml.safe_load((ws / "config" / "settings.yaml").read_text())
        assert settings["agent"]["model"] == "claude-sonnet-4-6"

    def test_apply_mode_docker_tools_section(self, tmp_path: Path) -> None:
        ws = tmp_path / "ws"
        apply_mode(ws, "personal", in_container=True)
        tools = (ws / "TOOLS.md").read_text(encoding="utf-8")
        assert tools.count("## Docker Environment") == 1
        apply_mode(ws, "personal", in_container=True)
        assert (ws / "TOOLS.md").read_text(encoding="utf-8").count("## Docker Environment") == 1

    def test_worker_mode_writes_no_quiet_hours_and_leaves_task_planner_off(self, tmp_path: Path) -> None:
        """A worker's defaults: quiet hours off — stated as empty strings, so
        the loader's own 02:00–08:00 cannot come back — and task-planner in
        the catalogue but disabled until the onboarding conversation decides."""
        ws = tmp_path / "ws"
        outcome = apply_mode(ws, "worker", "Watch the nightly build for example/repo and propose fixes.")
        assert {"quiet_start", "quiet_end"} <= set(outcome.settings_defaults_added)
        settings = yaml.safe_load((ws / "config" / "settings.yaml").read_text(encoding="utf-8"))
        assert (settings["quiet_start"], settings["quiet_end"]) == ("", "")
        config = NerveConfig.from_dict({"workspace": str(ws), **settings})
        assert (config.quiet_start, config.quiet_end) == ("", "")
        crons = {c.id: c.enabled for c in setup_writer.list_optional_crons(ws)}
        assert crons == {
            "task-planner": False, "skill-extractor": True, "skill-reviser": True, "machine-maintenance": True,
        }

    def test_personal_mode_keeps_the_installer_window(self, tmp_path: Path) -> None:
        ws = tmp_path / "ws"
        apply_mode(ws, "personal")
        settings = yaml.safe_load((ws / "config" / "settings.yaml").read_text(encoding="utf-8"))
        assert (settings["quiet_start"], settings["quiet_end"]) == ("02:00", "08:00")

    def test_apply_mode_under_lockdown(self, tmp_path: Path) -> None:
        ws = tmp_path / "ws"
        with pytest.raises(setup_writer.ModeRefused):
            apply_mode(ws, "worker", "Watch the nightly build and propose fixes.", locked=True)
        assert not (ws / "SOUL.md").exists()
        # Templates arrived from the repository: only TASK.md is written.
        apply_mode(ws, "worker")
        assert task_description_from((ws / "TASK.md").read_text(encoding="utf-8")) == ""
        outcome = apply_mode(ws, "worker", "Watch the nightly build and propose fixes.", locked=True)
        assert outcome.task_written and outcome.created == () and not outcome.cron_written
        # The same template-sourced file as the unlocked path writes.
        assert (ws / "TASK.md").read_text(encoding="utf-8") == render_task_md(
            "Watch the nightly build and propose fixes.",
        )


class TestWorkDescription:
    """The Mode step's selection as ``TASK.md``'s description section: one
    comment line for programs, one line each for people, and back."""

    CHOSEN = WorkSelection(
        items=("review-prs", "triage-issues"), custom="also watch the release branch",
        rules="never merge anything",
    )

    def test_the_contract_shape(self) -> None:
        assert render_work_description(self.CHOSEN) == (
            "<!-- nerve:work review-prs, triage-issues -->\n"
            "Work: Review pull requests; Triage issues\n"
            "Also: also watch the release branch\n"
            "Must know or never do: never merge anything"
        )

    def test_each_line_is_left_out_when_empty(self) -> None:
        assert render_work_description(WorkSelection()) == ""
        assert render_work_description(WorkSelection(custom=" \n ", rules="\t")) == ""
        assert render_work_description(WorkSelection(items=("ci-health",))) == (
            "<!-- nerve:work ci-health -->\nWork: Keep CI healthy"
        )
        # Without items the comment line still opens the section: it tells a
        # selection from a free-text note.
        assert render_work_description(WorkSelection(custom="Keep the build green.")) == (
            "<!-- nerve:work -->\nAlso: Keep the build green."
        )
        assert render_work_description(WorkSelection(rules="Never merge.")) == (
            "<!-- nerve:work -->\nMust know or never do: Never merge."
        )

    def test_items_once_each_in_catalog_order_unknown_ones_left_out(self) -> None:
        text = render_work_description(WorkSelection(
            items=("docs-release-notes", "review-prs", "no-such-work", "review-prs"),
        ))
        assert text == (
            "<!-- nerve:work review-prs, docs-release-notes -->\n"
            "Work: Review pull requests; Docs and release notes"
        )

    @pytest.mark.parametrize("selection", [
        WorkSelection(),
        WorkSelection(items=("review-prs", "triage-issues"), custom="also watch the release branch",
                      rules="never merge anything"),
        WorkSelection(items=("alert-response",)),
        WorkSelection(custom="Watch org/repo-a.\n\nReport weekly.\n  - indented line"),
        WorkSelection(rules="Never merge.\nNever push to main."),
        # Lines of the custom text that read like the people's lines stay its own.
        WorkSelection(items=("ci-health",), custom="first\nWork: only weekdays\nAlso: the docs",
                      rules="Also: never close issues"),
        WorkSelection(items=tuple(i for i in (
            "review-prs", "triage-issues", "fix-issues", "ci-health", "dependency-updates",
            "alert-response", "channel-digests", "research-reports", "docs-release-notes",
        ))),
    ])
    def test_round_trip(self, selection: WorkSelection) -> None:
        text = render_work_description(selection)
        back = work_selection_from(text)
        assert back == selection and not back.free_text
        # Through a real TASK.md as well.
        assert work_selection_from(task_description_from(render_task_md(text))) == selection

    def test_a_free_text_note_stays_a_paragraph_and_reads_as_custom_work(self) -> None:
        note = "Watch the nightly build for example/repo.\n\nPropose fixes before changing anything."
        selection = work_selection_from(note)
        assert selection == WorkSelection(custom=note) and selection.free_text
        assert render_work_description(selection) == note
        # A note that happens to start like the people's lines is still a note.
        lookalike = work_selection_from("Work: review pull requests in org/repo-a")
        assert lookalike.free_text and lookalike.custom == "Work: review pull requests in org/repo-a"
        assert work_selection_from(None) == work_selection_from("") == work_selection_from(" \n") == WorkSelection()

    def test_unknown_ids_are_dropped_with_a_warning(self, caplog: pytest.LogCaptureFixture) -> None:
        with caplog.at_level("WARNING", logger="nerve.setup_writer"):
            selection = work_selection_from(
                "<!-- nerve:work review-prs, retired-item -->\nWork: Review pull requests; Retired"
            )
        assert selection == WorkSelection(items=("review-prs",))
        assert "retired-item" in caplog.text

    def test_the_worker_task_md_carries_the_selection_under_its_heading(self, tmp_path: Path) -> None:
        ws = tmp_path / "ws"
        text = render_work_description(self.CHOSEN)
        assert apply_mode(ws, "worker", text).task_written
        written = (ws / "TASK.md").read_text(encoding="utf-8")
        lines = written.splitlines()
        assert lines[0] == "# Task" and lines[1].startswith(TASK_ONBOARDING_MARKER)
        assert f"## Task description (as given)\n{text}\n\n## Identity\n" in written
        assert task_description_from(written) == text
        assert work_selection_from(task_description_from(written)) == self.CHOSEN
        # Once onboarding removed the marker, nothing reads as chosen any more.
        done = written.replace(lines[1] + "\n", "", 1)
        assert work_selection_from(task_description_from(done)) == WorkSelection()


class TestProfileTemplates:
    def test_apply_profile_templates_is_pristine_guarded(self, tmp_path: Path) -> None:
        ws = tmp_path / "ws"
        apply_mode(ws, "personal")
        changed = apply_profile_templates(
            ws, name="Alice", timezone="Europe/Berlin", language="English",
            quiet=("22:00", "07:00"), agent_name="Nerve", agent_emoji="⚡",
            about="I run a two-person design studio.",
        )
        user = (ws / "USER.md").read_text(encoding="utf-8")
        identity = (ws / "IDENTITY.md").read_text(encoding="utf-8")
        assert "- **Name:** Alice" in user
        assert "- **Timezone:** Europe/Berlin" in user
        assert "- **Language:** English" in user
        assert "- **Quiet hours:** 22:00–07:00 (Europe/Berlin)" in user
        assert "**Work:** I run a two-person design studio." in user
        assert "- **Name:** Nerve" in identity
        assert "- **Emoji:** ⚡" in identity
        assert len(changed) == 7
        # Edited lines are kept: a second person cannot clobber them.
        assert apply_profile_templates(ws, name="Mallory", agent_name="Other") == []
        assert "- **Name:** Alice" in (ws / "USER.md").read_text(encoding="utf-8")
        assert setup_writer.user_md_pristine(ws) == {
            "name": False, "timezone": False, "language": False, "quiet_hours": False, "work": False,
        }

    def test_the_legacy_user_name_token_is_recognised(self, tmp_path: Path) -> None:
        ws = tmp_path / "ws"
        ws.mkdir()
        (ws / "USER.md").write_text("# USER.md\n\n- **Name:** {{USER_NAME}}\n", encoding="utf-8")
        assert setup_writer.user_md_pristine(ws)["name"] is True
        apply_profile_templates(ws, name="Alice")
        assert "- **Name:** Alice" in (ws / "USER.md").read_text(encoding="utf-8")

    def test_missing_files_are_skipped(self, tmp_path: Path) -> None:
        assert apply_profile_templates(tmp_path, name="Alice", agent_name="Nerve") == []


class TestSmallHelpers:
    @pytest.mark.parametrize(("expr", "text"), [
        ("*/30 * * * *", "every 30 minutes"),
        ("0 */4 * * *", "every 4 hours"),
        ("0 5 * * *", "daily at 05:00"),
        ("0 3 * * 0", "Sundays at 03:00"),
        ("15 3 * * 1", "15 3 * * 1"),
        ("garbage", "garbage"),
    ])
    def test_describe_cron(self, expr: str, text: str) -> None:
        assert describe_cron(expr) == text

    def test_workspace_mode_table(self, tmp_path: Path) -> None:
        ws = tmp_path / "ws"
        ws.mkdir()
        assert workspace_mode(ws) is None
        (ws / "SOUL.md").write_text("# SOUL.md — Worker Identity\n", encoding="utf-8")
        assert workspace_mode(ws) == "worker"
        (ws / "SOUL.md").write_text("# SOUL.md - Who You Are\n", encoding="utf-8")
        assert workspace_mode(ws) == "personal"
        # Edited header: the other files break the tie.
        (ws / "SOUL.md").write_text("# My own soul\n", encoding="utf-8")
        assert workspace_mode(ws) == "personal"
        (ws / "TASK.md").write_text("# Task\n", encoding="utf-8")
        assert workspace_mode(ws) == "worker"
        (ws / "USER.md").write_text("x", encoding="utf-8")
        assert workspace_mode(ws) == "personal"

    def test_choices_from_config_round_trips_without_secrets(self, tmp_path: Path) -> None:
        config = NerveConfig.from_dict({
            "workspace": str(tmp_path / "ws"),
            "timezone": "Europe/Berlin",
            "anthropic_api_key": "sk-ant-REPLACE",
            "openai_api_key": "sk-REPLACE",
            "telegram": {"bot_token": "123456:REPLACE", "allowed_users": [42]},
            "sync": {"github": {"enabled": True}, "gmail": {"accounts": ["a@example.com"]}},
            "agent": {"model": "claude-sonnet-4-6", "effort": "medium"},
            "provider": {"type": "bedrock", "aws_region": "eu-central-1"},
            "external_agents": {"targets": [{"name": "codex"}]},
        })
        choices = choices_from_config(config)
        assert choices.timezone == "Europe/Berlin"
        assert choices.github_sync is True and choices.gmail_accounts == ["a@example.com"]
        assert choices.agent_model == "claude-sonnet-4-6" and choices.agent_effort == "medium"
        assert choices.provider_type == "bedrock" and choices.aws_region == "eu-central-1"
        assert choices.telegram_allowed_users == [42]
        assert choices.external_agents == ["codex"]
        for secret_field in ("anthropic_api_key", "openai_api_key", "telegram_bot_token",
                             "telegram_api_hash", "claude_oauth_token", "github_token",
                             "slack_bot_token", "slack_app_token"):
            assert getattr(choices, secret_field) == ""
        assert choices.telegram_api_id == 0
        # And back out through the layers: the derived key follows.
        _machine, portable, _ = setup_writer.build_config_layers(choices)
        assert portable["sync"]["github_events"]["enabled"] is True

    def test_mcp_url(self) -> None:
        config = NerveConfig.from_dict({"gateway": {"host": "0.0.0.0", "port": 8977}})
        assert setup_writer.mcp_url(config) == "http://localhost:8977/mcp/v1/"
        config = NerveConfig.from_dict({"gateway": {"host": "192.0.2.5", "port": 8900}})
        assert setup_writer.mcp_url(config) == "http://192.0.2.5:8900/mcp/v1/"

    def test_merge_external_agents_keeps_the_header(self, tmp_path: Path) -> None:
        write_config_yaml(SetupChoices(workspace_path=tmp_path / "ws"), tmp_path)
        setup_writer.merge_external_agents(tmp_path, targets=["codex"], conflict_policy="skip")
        text = (tmp_path / "config.yaml").read_text(encoding="utf-8")
        assert text.startswith("# Nerve — Machine-local configuration")
        data = yaml.safe_load(text)
        assert data["external_agents"]["targets"] == [{"name": "codex", "enabled": True}]
        assert data["external_agents"]["conflict_policy"] == "skip"
        assert data["mcp_endpoint"] == {"enabled": True, "path": "/mcp/v1"}


class TestFixRoundTwoWriterRules:
    """Writer-level rules added after the second review round."""

    def test_apply_profile_templates_refuses_a_line_break(self, tmp_path: Path) -> None:
        """Defence in depth: each replacement is one line of a prompt file."""
        ws = tmp_path / "ws"
        setup_writer.apply_mode(ws, "personal")
        before = (ws / "USER.md").read_bytes()
        for kwargs in (
            {"name": "Alice\n# Injected"},
            {"agent_name": "Nerve\r\n# Injected"},
            {"about": "line one\nline two"},
            {"quiet": ("22:00\n", "07:00")},
            {"language": "English\r"},
        ):
            with pytest.raises(ValueError):
                setup_writer.apply_profile_templates(ws, **kwargs)
        assert (ws / "USER.md").read_bytes() == before
        assert not (ws / "IDENTITY.md").read_text(encoding="utf-8").count("Injected")

    def test_build_config_local_keeps_a_hash_without_an_id(self) -> None:
        """The web step saves the two sync credentials independently; a hash
        supplied first must not vanish. With an id the block is unchanged."""
        alone = setup_writer.build_config_local(SetupChoices(telegram_api_hash="REPLACE_HASH"))
        assert alone["sync"]["telegram"] == {"api_hash": "REPLACE_HASH"}
        both = setup_writer.build_config_local(SetupChoices(telegram_api_id=12345, telegram_api_hash="REPLACE_HASH"))
        assert both["sync"]["telegram"] == {"api_id": 12345, "api_hash": "REPLACE_HASH"}
        assert "sync" not in setup_writer.build_config_local(SetupChoices())

    def test_optional_cron_names_are_sentence_case(self, tmp_path: Path) -> None:
        """What the API serves next to "Memory maintenance"; the written
        system.yaml carries no names, so the goldens are untouched."""
        ws = tmp_path / "ws"
        setup_writer.apply_mode(ws, "personal")
        names = {t.id: t.name for t in setup_writer.list_optional_crons(ws)}
        assert names == {
            "inbox-processor": "Inbox processor",
            "task-planner": "Task planner",
            "skill-extractor": "Skill extractor",
            "skill-reviser": "Skill reviser",
            "machine-maintenance": "Machine maintenance",
        }
        assert "name" not in yaml.safe_load(setup_writer.system_cron_file(ws).read_text(encoding="utf-8"))["jobs"][0]


class TestModeDefaults:
    """Quiet hours are optional (a worker's are off) and a worker's
    task-planner is off until its onboarding conversation enables it."""

    @staticmethod
    def _quiet(**fields) -> tuple[str, str]:
        _machine, portable, _ = setup_writer.build_config_layers(SetupChoices(**fields))
        return portable["quiet_start"], portable["quiet_end"]

    def test_each_mode_writes_its_own_quiet_hours(self) -> None:
        assert self._quiet(mode="personal") == ("02:00", "08:00")
        assert self._quiet(mode="worker") == ("", "")
        assert setup_writer.DEFAULT_QUIET_HOURS == {"personal": ("02:00", "08:00"), "worker": ("", "")}

    @pytest.mark.parametrize("mode", ["personal", "worker"])
    def test_the_switch_beats_the_mode_default(self, mode: str) -> None:
        # Off: none, whatever times the choices still carry.
        assert self._quiet(mode=mode, quiet_enabled=False) == ("", "")
        assert self._quiet(mode=mode, quiet_enabled=False, quiet_start="22:00", quiet_end="07:00") == ("", "")
        # On: the times given; a missing one from the default window.
        assert self._quiet(mode=mode, quiet_enabled=True) == ("02:00", "08:00")
        assert self._quiet(mode=mode, quiet_enabled=True, quiet_start="22:00", quiet_end="07:00") == ("22:00", "07:00")
        assert self._quiet(mode=mode, quiet_enabled=True, quiet_start="22:00") == ("22:00", "08:00")
        # Not stated but times given: on with them, as a times-only answer always was.
        assert self._quiet(mode=mode, quiet_start="22:00", quiet_end="07:00") == ("22:00", "07:00")

    def test_choices_from_config_state_the_switch(self, tmp_path: Path) -> None:
        """An install that switched quiet hours off stays off when its choices
        are written again — the mode's default does not reapply."""
        off = choices_from_config(NerveConfig.from_dict({
            "workspace": str(tmp_path / "ws"), "quiet_start": "", "quiet_end": "",
        }))
        assert off.quiet_enabled is False
        assert setup_writer.quiet_hours(off) == ("", "")
        on = choices_from_config(NerveConfig.from_dict({
            "workspace": str(tmp_path / "ws"), "quiet_start": "22:00", "quiet_end": "07:00",
        }))
        assert on.quiet_enabled is True
        assert setup_writer.quiet_hours(on) == ("22:00", "07:00")
        # A key missing from every layer is the loader's default window.
        assert choices_from_config(NerveConfig.from_dict({"workspace": str(tmp_path / "ws")})).quiet_enabled is True

    def test_user_md_records_no_quiet_hours(self, tmp_path: Path) -> None:
        ws = tmp_path / "ws"
        apply_mode(ws, "personal")
        assert apply_profile_templates(ws, quiet=("22:00", "")) == [], "half a pair is skipped"
        assert apply_profile_templates(ws, quiet=("", "")) == ["- **Quiet hours:** none"]
        assert "- **Quiet hours:** none" in (ws / "USER.md").read_text(encoding="utf-8")
        # Pristine-guarded like every other line: a later window does not replace it.
        assert apply_profile_templates(ws, quiet=("22:00", "07:00")) == []

    def test_worker_default_crons_leave_task_planner_available_but_off(self) -> None:
        assert setup_writer.DEFAULT_CRONS["worker"] == ["skill-reviser", "skill-extractor", "machine-maintenance"]
        assert setup_writer.DEFAULT_CRONS["personal"] == ["inbox-processor", "task-planner", "machine-maintenance"]
        assert setup_writer.optional_cron_ids_for("worker") == (
            "task-planner", "skill-extractor", "skill-reviser", "machine-maintenance",
        )
        jobs = setup_writer.build_cron_jobs(SetupChoices(
            mode="worker", enabled_crons=list(setup_writer.DEFAULT_CRONS["worker"]),
        ))
        assert {job["id"]: job["enabled"] for job in jobs} == {
            "memory-maintenance": True, "task-planner": False,
            "skill-extractor": True, "skill-reviser": True, "machine-maintenance": True,
        }


class TestMachineMaintenance:
    """The weekly cleanup job: on by default in both modes, offered as a
    toggle on the Automation step, and worded the same under every memory
    backend."""

    @staticmethod
    def _job() -> dict:
        return next(c for c in setup_writer.PRODUCTIVITY_CRONS if c["id"] == "machine-maintenance")

    @pytest.mark.parametrize("mode", ["personal", "worker"])
    def test_on_by_default_and_optional_in_both_modes(self, tmp_path: Path, mode: str) -> None:
        assert "machine-maintenance" in setup_writer.DEFAULT_CRONS[mode]
        assert "machine-maintenance" in setup_writer.optional_cron_ids_for(mode)
        ws = tmp_path / "ws"
        setup_writer.apply_mode(ws, mode)
        toggle = next(t for t in setup_writer.list_optional_crons(ws) if t.id == "machine-maintenance")
        assert toggle.enabled and toggle.name == "Machine maintenance"
        setup_writer.set_optional_crons(ws, set(setup_writer.DEFAULT_CRONS[mode]) - {"machine-maintenance"})
        assert not next(t for t in setup_writer.list_optional_crons(ws) if t.id == "machine-maintenance").enabled

    def test_runs_weekly_in_its_own_session(self) -> None:
        job = self._job()
        assert setup_writer.describe_cron(job["schedule"]) == "Sundays at 04:00"
        assert job["session_mode"] == "isolated"
        assert "ask_user" in job["prompt"]

    def test_names_no_memory_tool(self) -> None:
        """Loom serves none of Nerve's memory tools, and this prompt has no
        Loom wording: it says "your memory" and lets the session pick."""
        job = self._job()
        memory_tools = {
            "memory_recall", "memory_expand_category", "session_context", "conversation_history",
            "memory_records_by_date", "memorize", "memory_update", "memory_delete", "category_update",
        }
        assert not {name for name in memory_tools if re.search(rf"\b{name}\b", job["prompt"])}
        assert setup_writer._cron_prompt(job, "loom") == job["prompt"]


class TestMaintenanceJobsWaitForActivity:
    """The four maintenance jobs look after the agent's own work, so each has
    a default gate on the agent's activity: an agent that has done nothing
    since the job's last run is not started, or woken, for it. The scheduler
    gives the gate to an entry that states none (``default_run_if``)."""

    OTHERS = {
        "memory-maintenance": ["skill-extractor", "skill-reviser", "machine-maintenance"],
        "skill-extractor": ["memory-maintenance", "skill-reviser", "machine-maintenance"],
        "skill-reviser": ["memory-maintenance", "skill-extractor", "machine-maintenance"],
        "machine-maintenance": ["memory-maintenance", "skill-extractor", "skill-reviser"],
    }

    @staticmethod
    def _jobs(mode: str, backend: str) -> dict[str, dict]:
        choices = SetupChoices(
            mode=mode, enabled_crons=list(setup_writer.DEFAULT_CRONS[mode]), memory_backend=backend,
        )
        return {job["id"]: job for job in setup_writer.build_cron_jobs(choices)}

    @staticmethod
    def _activity(job_id: str, backend: str) -> dict:
        """The job's default gate on the agent's activity."""
        (spec,) = [
            spec for spec in setup_writer.default_run_if(job_id, backend)
            if spec["type"] == "agent_activity"
        ]
        return spec

    @pytest.mark.parametrize("backend", ["memu", "loom"])
    def test_each_job_has_a_default_gate_on_activity(self, backend: str) -> None:
        for job_id, others in self.OTHERS.items():
            assert self._activity(job_id, backend)["ignore_jobs"] == others
            # It is the one default gate of each of them but skill-extractor.
            gates = 2 if job_id == "skill-extractor" else 1
            assert len(setup_writer.default_run_if(job_id, backend)) == gates

    def test_no_maintenance_job_counts_as_work_for_another(self) -> None:
        """A run of one is no reason for a memory check, a search for new
        skills, a review of the skills or a cleanup of the machine. Every
        maintenance job has the gate, and each leaves the other three out."""
        assert set(setup_writer.MAINTENANCE_CRON_IDS) == {
            "memory-maintenance", "skill-extractor", "skill-reviser", "machine-maintenance",
        }
        known = {c["id"] for c in (*setup_writer.CORE_CRONS, *setup_writer.PRODUCTIVITY_CRONS)}
        assert set(setup_writer.MAINTENANCE_CRON_IDS) <= known
        for backend in ("memu", "loom"):
            gated = {job_id for job_id in known if setup_writer.default_run_if(job_id, backend)}
            assert gated == set(setup_writer.MAINTENANCE_CRON_IDS)
            for job_id in gated:
                spec = self._activity(job_id, backend)
                assert set(spec["ignore_jobs"]) == set(setup_writer.MAINTENANCE_CRON_IDS) - {job_id}

    def test_only_memus_memory_job_looks_back_before_its_last_run(self) -> None:
        """memU's prompt reviews the records of the day before the run, so
        what the agent did shortly before a run is reviewed by the next one.
        Loom's checks the namespace as it is."""
        (memu,) = setup_writer.default_run_if("memory-maintenance", "memu")
        (loom,) = setup_writer.default_run_if("memory-maintenance", "loom")
        assert memu["overlap_hours"] == 24
        assert "overlap_hours" not in loom
        prompt = self._jobs("worker", "memu")["memory-maintenance"]["prompt"]
        assert "memory_records_by_date(date=yesterday" in prompt
        # No other job looks back. skill-reviser checks the skills as they
        # are. machine-maintenance removes only what is old: what was too new
        # for a run waits for the first run after the agent works again.
        for backend in ("memu", "loom"):
            for job_id in ("skill-extractor", "skill-reviser", "machine-maintenance"):
                assert "overlap_hours" not in self._activity(job_id, backend)
        # Giving Loom its gate leaves memU's as it is.
        assert setup_writer.default_run_if("memory-maintenance", "memu") == [memu]

    def test_the_gates_build_and_validate(self) -> None:
        from nerve.cron.gates import AgentActivityGate, PlansInReviewGate, build_gates

        kinds = {
            "memory-maintenance": [AgentActivityGate],
            "skill-extractor": [PlansInReviewGate, AgentActivityGate],
            "skill-reviser": [AgentActivityGate],
            "machine-maintenance": [AgentActivityGate],
        }
        for backend in ("memu", "loom"):
            for job_id in self.OTHERS:
                specs = setup_writer.default_run_if(job_id, backend)
                gates = build_gates(specs)
                assert [type(gate) for gate in gates] == kinds[job_id]
                for spec, gate in zip(specs, gates, strict=True):
                    assert set(spec) - {"type"} <= gate.spec_keys

    @pytest.mark.parametrize("mode", ["personal", "worker"])
    @pytest.mark.parametrize("backend", ["memu", "loom"])
    def test_system_yaml_does_not_state_them(self, mode: str, backend: str) -> None:
        """Nothing writes the file again when Nerve is updated, so a gate
        written there would never change again; and a Nerve from before the
        gate type would refuse the jobs of a file that names it."""
        jobs = self._jobs(mode, backend)
        for job_id in self.OTHERS:
            assert "run_if" not in jobs[job_id]
        written = yaml.safe_dump(list(jobs.values()))
        assert "agent_activity" not in written and "plans_in_review" not in written
        # The gates that are older than this rule stay in the file.
        assert jobs["task-planner"]["run_if"] == [{"type": "tasks", "status": "pending"}]

    @pytest.mark.parametrize("backend", ["memu", "loom"])
    def test_no_other_job_has_a_default_gate(self, backend: str) -> None:
        """inbox-processor and task-planner wait for what they act on, with
        the gates that the file states."""
        for other in ("inbox-processor", "task-planner", "mine"):
            assert setup_writer.default_run_if(other, backend) == []

    def test_a_default_gate_is_the_callers_copy(self) -> None:
        self._activity("skill-extractor", "memu")["ignore_jobs"].append("x")
        assert "x" not in self._activity("skill-extractor", "memu")["ignore_jobs"]
        setup_writer.default_run_if("skill-extractor", "memu")[0]["below"] = 99
        assert setup_writer.default_run_if("skill-extractor", "memu")[0]["below"] == 3


class TestSkillExtractorWaitsForItsProposalsToBeDecided:
    """The job proposes a skill a run, for a person to decide on. While three
    of its proposals wait for that decision, it does not add a fourth: a
    default gate, given by the scheduler like the one on activity."""

    @pytest.mark.parametrize("backend", ["memu", "loom"])
    def test_the_job_stops_at_three_proposals_in_review(self, backend: str) -> None:
        review, activity = setup_writer.default_run_if("skill-extractor", backend)

        assert review == {"type": "plans_in_review", "below": 3}
        # After it, so that a job that waits for both names this one: the
        # reason that a person can do something about.
        assert activity["type"] == "agent_activity"


def test_skill_extractor_names_the_file_of_its_library_step_and_no_library_tool() -> None:
    """As for skill-reviser: every install gets the prompt, and only an agent
    with a hosted library gets the file, which names the tools."""
    from nerve.skills.library_proposals import LIBRARY_TOOLS, OFFER_INSTALL_TOOL, SEARCH_TOOL
    from nerve.workspace_upgrade import EXTRACTOR_LIBRARY_STEP, current_library_step

    prompt = next(c for c in setup_writer.PRODUCTIVITY_CRONS if c["id"] == "skill-extractor")["prompt"]
    step = current_library_step(EXTRACTOR_LIBRARY_STEP)
    assert f"If the workspace has the file {EXTRACTOR_LIBRARY_STEP}, and it is not empty, do the step" in prompt
    assert prompt.index(EXTRACTOR_LIBRARY_STEP) < prompt.index("task_create(")
    assert not [name for name in LIBRARY_TOOLS if name in prompt]
    condition = step.index(f"Do this step only if you have the tool `{SEARCH_TOOL}`.")
    assert condition < step.index(f"`{OFFER_INSTALL_TOOL}`")


def test_task_planner_asks_for_a_plan_summary() -> None:
    """The plan page shows the summary under the plan title. The planner
    prompt asks for it with the parameter names of the tool schema."""
    job = next(c for c in setup_writer.PRODUCTIVITY_CRONS if c["id"] == "task-planner")
    call = re.search(r"plan_propose\(([^)]*)\)", job["prompt"])
    params = [p.strip() for p in call.group(1).split(",")]
    assert "summary" in params
    assert set(params) <= set(PLAN_PROPOSE_SCHEMA["properties"])


class TestSkillReviser:
    """The job that reviews the skills once a week. An agent with a hosted
    library also has a file with a library step
    (tests/test_workspace_upgrade.py has the tests of the file)."""

    @staticmethod
    def _prompt() -> str:
        return next(c for c in setup_writer.PRODUCTIVITY_CRONS if c["id"] == "skill-reviser")["prompt"]

    def test_the_prompt_names_the_file_of_the_library_step_and_no_library_tool(self) -> None:
        """Every install gets the prompt. Only an agent with a hosted library
        gets the file, which names the tools and their condition."""
        from nerve.skills.library_proposals import LIBRARY_TOOLS
        from nerve.workspace_upgrade import REVISER_LIBRARY_STEP, current_library_step

        prompt, step = self._prompt(), current_library_step(REVISER_LIBRARY_STEP)
        assert f"If the workspace has the file {REVISER_LIBRARY_STEP}, and it is not empty, do the step" in prompt
        assert not [name for name in LIBRARY_TOOLS if name in prompt]
        condition = step.index("Do this step only if you have the tool `library_search`.")
        assert all(step.index(name) > condition for name in LIBRARY_TOOLS)

    def test_the_plan_type_briefs_the_session_for_the_steps(self) -> None:
        """``skill-update`` briefs the session to call ``skill_update``, which
        refuses a library skill. A plan with library steps is ``generic``: the
        session follows the plan."""
        from nerve.agent.plan_service import _build_impl_prompt
        from nerve.workspace_upgrade import REVISER_LIBRARY_STEP, current_library_step

        prompt = self._prompt()
        call = re.search(r"plan_propose\(([^)]*)\)", prompt)
        params = {p.strip() for p in call.group(1).split(",")}
        assert params == {"task_id", "content", "summary", "plan_type"} <= set(PLAN_PROPOSE_SCHEMA["properties"])
        assert 'For a revision of a skill of this agent: plan_type="skill-update"' in prompt
        assert '`plan_type="generic"`' in current_library_step(REVISER_LIBRARY_STEP)
        assert "The last step is always `task_done`" in current_library_step(REVISER_LIBRARY_STEP)

        def brief(plan_type: str) -> str:
            return _build_impl_prompt({"title": "T"}, "", plan_type, "The steps.")

        assert "`skill_update`" in brief("skill-update")
        assert "skill_update" not in brief("generic") and "Follow the plan step by step." in brief("generic")
        assert "task_done" not in brief("generic")

    @pytest.mark.asyncio
    async def test_the_endpoints_in_the_prompt_answer_with_what_it_says(
        self, db, tmp_path: Path, monkeypatch,
    ) -> None:
        """Each ``nerve_api`` path of the prompt and of the library step, for
        a library skill and for the session of a cron run."""
        import json
        from types import SimpleNamespace

        from nerve.agent.tools.handlers.mcp_admin import nerve_api_handler
        from nerve.agent.tools.registry import ToolContext
        from nerve.gateway.routes import _deps
        from nerve.skills.manager import SkillManager
        from nerve.workspace_upgrade import REVISER_LIBRARY_STEP, current_library_step

        workspace = tmp_path / "workspace"
        text = "---\nname: deploy\ndescription: Use when you deploy the app.\n---\n\nRun the script.\n"
        (workspace / "skills" / "deploy").mkdir(parents=True)
        (workspace / "skills" / "deploy" / "SKILL.md").write_text(text, encoding="utf-8")
        manager = SkillManager(workspace, db)
        await manager.discover()
        monkeypatch.setattr("nerve.gateway.auth._pinned_jwt_secret", "a-signing-secret-for-this-test-only")
        monkeypatch.setattr(_deps, "_deps", SimpleNamespace(
            db=db, engine=SimpleNamespace(_skill_manager=manager), notification_service=None,
        ))
        ctx = ToolContext(session_id="s", workspace=workspace, db=db, config=NerveConfig())
        run = "cron:skill-reviser:20260104-030000-aaaaaaaa"
        values = {"<id>": "@org/ci", "<session id>": run}
        paths = re.findall(r'nerve_api\("([^"]+)"\)', self._prompt() + current_library_step(REVISER_LIBRARY_STEP))
        assert paths == [
            "skills", "cron/logs?job_id=skill-reviser&limit=3", "skills/<id>",
            "skills/<id>/usage", "skills/<id>", "sessions/<session id>/messages?max_blocks=20",
        ]

        async def read(path: str, **changed: str) -> dict:
            for name, value in {**values, **changed}.items():
                path = path.replace(name, value)
            result = await nerve_api_handler(ctx, {"endpoint": path})
            return json.loads(result.content[0]["text"])

        # The run's own loads are in the list, so the prompt names its session.
        assert "without this job (`cron:skill-reviser`)" in current_library_step(REVISER_LIBRARY_STEP)
        for session in ("chat-1", run):
            await db.record_skill_usage("@org/ci", session_id=session, invoked_by="model")
        await db.create_session(run, title="Cron: skill-reviser", source="cron", actor=None)
        first = await db.add_message(run, "user", "Review the skills.", actor=None)
        await db.add_message(run, "assistant", "Read in full: deploy.", actor=None)
        log_id = await db.log_cron_start("skill-reviser")
        await db.log_cron_finish(log_id, "success", output="Read in full: deploy.", session_id=run)

        skills, logs, skill, usage, _, messages = paths
        (listed,) = (await read(skills))["skills"]
        assert (listed["source"], listed["description"]) == ("workspace", "Use when you deploy the app.")
        assert listed["total_invocations"] == 0
        assert [entry["output"] for entry in (await read(logs))["logs"]] == ["Read in full: deploy."]
        assert {row["session_id"] for row in (await read(usage))["usage"]} == {"chat-1", run}
        page = (await read(messages))["messages"]
        assert [message["content"] for message in page] == ["Review the skills.", "Read in full: deploy."]
        older = (await read(f"{messages}&before={page[1]['id']}"))["messages"]
        assert [message["id"] for message in older] == [first]
        assert (await read(skill, **{"<id>": "deploy"}))["raw"] == text


class TestSkillExtractor:
    """The job that proposes new skills: once a day, one proposal a run, and
    a plan that is a plan."""

    @staticmethod
    def _job() -> dict:
        return next(c for c in setup_writer.PRODUCTIVITY_CRONS if c["id"] == "skill-extractor")

    def test_runs_once_a_day_with_memory_maintenance(self) -> None:
        """A machine that is parked while idle is woken once for both."""
        job = self._job()
        (memory,) = [c for c in setup_writer.CORE_CRONS if c["id"] == "memory-maintenance"]
        assert job["schedule"] == memory["schedule"]
        assert setup_writer.describe_cron(job["schedule"]) == "daily at 05:00"
        assert job["description"].startswith("Once a day, ")

    def test_proposes_at_most_one_skill_a_run(self) -> None:
        prompt = self._job()["prompt"]
        assert "at most one skill per run" in prompt
        assert "max 2" not in prompt and "For each candidate" not in prompt

    def test_proposes_nothing_that_was_proposed_before(self) -> None:
        """It runs every day over much the same activity. The job tags the
        task of each proposal, and the task stays whatever became of the plan
        (declined, or approved and closed with no skill), so the tag lists
        them all; ``plan_list`` adds the plans proposed some other way. That
        the tools do this is in tests/test_plan_review_flow.py."""
        prompt = self._job()["prompt"]
        assert "Check the existing skills (skill_list) and what was proposed before" in prompt
        # task_list stops at 100 tasks unless it is given a limit.
        assert (
            'task_list with status "all", tag "skill-proposal" and limit 1000 lists the tasks of earlier proposals'
        ) in prompt
        assert 'plan_list shows the plans in review and, with status "declined", the declined ones' in prompt
        assert (
            "Propose nothing that a skill already covers or that was proposed before, "
            "whether the proposal waits for review, was declined, or ended with no skill"
        ) in prompt
        assert {"status", "tag", "limit"} <= set(TASK_LIST_SCHEMA["properties"])
        assert TASK_LIST_SCHEMA["properties"]["limit"]["default"] == 100
        assert "'all' for everything" in TASK_LIST_SCHEMA["properties"]["status"]["description"]
        assert "empty (default) for pending and implementing plans" in (
            PLAN_LIST_SCHEMA["properties"]["status"]["description"]
        )
        assert "declined" in PLAN_LIST_SCHEMA["properties"]["status"]["enum"]
        assert "'declined'" in PLAN_LIST_SCHEMA["properties"]["status"]["description"]

    def test_says_what_is_not_enough_for_a_proposal(self) -> None:
        assert "If no workflow occurred more than once, say so and stop." in self._job()["prompt"]

    def test_the_plan_is_a_plan_not_the_skill(self) -> None:
        """The person who reviews it judges whether the skill is worth having;
        the session that implements the approved plan writes the skill."""
        prompt = self._job()["prompt"]
        for part in ("- What: ", "- Evidence: ", "- Direction: "):
            assert part in prompt
        assert "Do not write the skill in the plan: no SKILL.md" in prompt
        assert "the full SKILL.md" not in prompt

    def test_proposes_the_plan_as_a_skill_proposal(self) -> None:
        """The approval of a ``skill-create`` plan briefs a session to write a
        skill; a plan of no stated type is a generic one, briefed to follow
        its steps. The task's source says where the task came from."""
        prompt = self._job()["prompt"]
        create = re.search(r"task_create\(([^)]*)\)", prompt)
        params = [p.strip() for p in create.group(1).split(",")]
        assert 'source="skill-extractor"' in params and 'tags="skill-proposal"' in params
        assert {p.partition("=")[0] for p in params} <= set(TASK_CREATE_SCHEMA["properties"])
        assert "where the content says in a few sentences what the skill is for" in prompt
        call = re.search(r"plan_propose\(([^)]*)\)", prompt)
        params = [p.strip() for p in call.group(1).split(",")]
        assert 'plan_type="skill-create"' in params and "summary" in params
        assert {p.partition("=")[0] for p in params} <= set(PLAN_PROPOSE_SCHEMA["properties"])

    def test_names_no_memory_tool(self) -> None:
        """The wording is the same under every memory backend."""
        job = self._job()
        memory_tools = {
            "memory_recall", "memory_expand_category", "session_context", "conversation_history",
            "memory_records_by_date", "memorize", "memory_update", "memory_delete", "category_update",
        }
        assert not {name for name in memory_tools if re.search(rf"\b{name}\b", job["prompt"])}
        assert setup_writer._cron_prompt(job, "loom") == job["prompt"]


class TestValuesOfEarlierReleases:
    """Nothing writes system.yaml again when Nerve is updated. An entry there
    that still holds what an earlier release wrote is loaded as this release
    ships the job. The files those releases wrote are loaded in
    tests/test_cron.py."""

    BEFORE = {
        "schedule": "0 */12 * * *",
        "description": (
            "Every 12 hours, analyzes your recent activity to detect repeated workflows. "
            "When it finds a pattern, it proposes a reusable skill for your review."
        ),
    }
    STEPS = (
        "You are a skill extraction agent. Identify repeated workflows from recent activity and propose new skills.\n\n"
        "1. Recall recent behavior patterns and events\n"
        "2. Check existing skills to avoid duplicates\n"
        "3. Look for repeated tool sequences, domain knowledge clusters, and reusable patterns\n"
        "4. For each candidate (max 2): create a task and propose a plan with the full SKILL.md\n\n"
        "If no candidates found, say so and stop.\n"
    )
    PROMPTS = {
        "the first": STEPS + "After proposing, use `notify` to alert the user.\n",
        "the one with the plan notice": STEPS + (
            "plan_propose notifies the user with a link to each plan. "
            "Do not send another notification about it.\n"
        ),
    }

    @staticmethod
    def _now() -> dict:
        job = next(c for c in setup_writer.PRODUCTIVITY_CRONS if c["id"] == "skill-extractor")
        return {key: job[key] for key in ("schedule", "description", "prompt")}

    @pytest.mark.parametrize("wording", list(PROMPTS))
    def test_every_form_the_job_shipped_in_becomes_the_current_one(self, wording: str) -> None:
        current = setup_writer.current_values_of_shipped_job(
            "skill-extractor", prompt=self.PROMPTS[wording], **self.BEFORE,
        )
        assert current == self._now()

    def test_a_text_is_compared_without_the_space_around_it(self) -> None:
        """YAML keeps the text, not always its last line break."""
        prompt = self.PROMPTS["the first"].rstrip("\n")
        current = setup_writer.current_values_of_shipped_job("skill-extractor", prompt=prompt)
        assert current == {"prompt": self._now()["prompt"]}

    def test_each_key_stands_alone(self) -> None:
        """An edited schedule is kept, and the prompt beside it still moves."""
        current = setup_writer.current_values_of_shipped_job(
            "skill-extractor", schedule="0 9 * * 1", description=self.BEFORE["description"],
            prompt=self.PROMPTS["the first"],
        )
        assert current == {key: self._now()[key] for key in ("description", "prompt")}

    def test_edited_and_current_values_are_left_alone(self) -> None:
        assert setup_writer.current_values_of_shipped_job(
            "skill-extractor", schedule="0 9 * * 1", description="Mine.", prompt="Find what I do twice.",
        ) == {}
        assert setup_writer.current_values_of_shipped_job("skill-extractor", **self._now()) == {}

    def test_a_value_that_is_not_text_is_not_one_an_earlier_release_wrote(self) -> None:
        """A bare ``description:`` in the file is None, and a number can stand
        where the schedule should. Neither stops the jobs from loading."""
        assert setup_writer.current_values_of_shipped_job(
            "skill-extractor", schedule=43200, description=None, prompt=None,
        ) == {}
        assert setup_writer.current_values_of_shipped_job(
            "skill-extractor", schedule=self.BEFORE["schedule"], description=None,
        ) == {"schedule": self._now()["schedule"]}

    def test_only_the_job_that_changed_is_touched(self) -> None:
        for job in (*setup_writer.CORE_CRONS, *setup_writer.PRODUCTIVITY_CRONS):
            if job["id"] == "skill-extractor":
                continue
            assert setup_writer.current_values_of_shipped_job(
                job["id"], schedule=self.BEFORE["schedule"], prompt=self.PROMPTS["the first"],
            ) == {}
        assert setup_writer.current_values_of_shipped_job("mine", **self.BEFORE) == {}


class TestHostedGitHubKeepsTheEventsSourceOff:
    """The events source reads with gh on this machine, which a GitHub that
    the channel gateway polls does not set up. Wherever the writers derive it
    from the GitHub switch, it stays off while GitHub is hosted."""

    @pytest.mark.parametrize(("mode", "events"), [(None, True), ("poll", True), ("hosted", False)])
    def test_the_layers_follow_the_switch_only_while_github_is_polled_here(self, mode, events) -> None:
        _machine, portable, _shadowed = setup_writer.build_config_layers(
            SetupChoices(mode="personal", github_sync=True, github_mode=mode),
        )
        assert portable["sync"]["github"] == {"enabled": True}
        assert portable["sync"]["github_events"] == {"enabled": events}

    @pytest.mark.parametrize(("settings", "events"), [
        ("", True),
        ("sync:\n  github:\n    mode: poll\n", True),
        ("sync:\n  github:\n    mode: hosted\n", False),
        ("sync:\n  github:\n    mode: ' Hosted '\n", False),
        ("sync:\n  github:\n    mode: elsewhere\n", True),
    ])
    def test_the_installer_takes_the_mode_from_the_settings_it_writes(
        self, tmp_path: Path, settings: str, events: bool,
    ) -> None:
        workspace = tmp_path / "workspace"
        settings_file = workspace / "config" / "settings.yaml"
        settings_file.parent.mkdir(parents=True)
        settings_file.write_text(settings, encoding="utf-8")

        run_writers(tmp_path, personal_choices(workspace))

        sync = yaml.safe_load(settings_file.read_text(encoding="utf-8"))["sync"]
        assert sync["github"]["enabled"] is True
        assert sync["github_events"] == {"enabled": events}

    def test_unattended_init_with_gh_on_the_path_keeps_it_off_over_hosted_settings(
        self, tmp_path: Path,
    ) -> None:
        """The unattended installer switches GitHub on whenever gh is on the
        PATH; over settings that say ``hosted`` the events source stays off."""
        settings_file = tmp_path / "workspace" / "config" / "settings.yaml"
        settings_file.parent.mkdir(parents=True)
        settings_file.write_text("sync:\n  github:\n    mode: hosted\n", encoding="utf-8")

        produced = run_unattended(tmp_path, "personal", {}, on_path=("gh",))

        sync = yaml.safe_load(produced["settings.yaml"])["sync"]
        assert sync["github"] == {"mode": "hosted", "enabled": True}
        assert sync["github_events"] == {"enabled": False}

    def test_the_web_steps_carry_the_running_mode(self, tmp_path: Path) -> None:
        hosted = choices_from_config(NerveConfig.from_dict({
            "workspace": str(tmp_path / "ws"), "sync": {"github": {"enabled": True, "mode": "hosted"}},
        }))
        assert hosted.github_mode == "hosted"
        _machine, portable, _shadowed = setup_writer.build_config_layers(hosted)
        assert portable["sync"]["github_events"] == {"enabled": False}
        polled = choices_from_config(NerveConfig.from_dict({"workspace": str(tmp_path / "ws")}))
        assert polled.github_mode == "poll"


# ---------------------------------------------------------------------------
# What earlier releases shipped, and the file that still holds it
# ---------------------------------------------------------------------------

# A worker's system.yaml from before plan_propose began to notify: the first
# prompts of the skill extractor, the skill reviser and the task planner.
_FIRST_PROMPTS = Path(__file__).parent / "fixtures" / "cron" / "system-with-the-first-skill-extractor-prompt.yaml"
# The reviser's second prompt, from before it named the plan type.
_REVISER_SECOND_PROMPT = (
    "You are a skill revision agent. Review existing skills and propose improvements.\n\n"
    "1. Load all skills and their content\n"
    "2. Check accuracy (outdated paths, commands, URLs)\n"
    "3. Check completeness (missing steps, known gotchas)\n"
    "4. Check quality (clear descriptions, good trigger phrases)\n"
    "5. For skills needing changes (max 3): create task + propose plan with updated SKILL.md\n\n"
    "If all skills look good, say so and stop.\n"
    "plan_propose notifies the user with a link to each plan. "
    "Do not send another notification about it.\n"
)
# The planner's second prompt: it listed the pending tasks only, and did not
# ask for a summary of the plan yet.
_PLANNER_SECOND_PROMPT = (
    "You are a proactive planning agent. Your job is to find a task worth working on "
    "and produce an implementation plan.\n\n"
    "1. Use task_list(status=\"pending\") to browse the tasks that are ready for work\n"
    "2. Use plan_list to see which tasks already have plans — skip those\n"
    "3. Pick ONE task and explore the relevant codebase\n"
    "4. Call plan_propose(task_id, content) with your plan\n\n"
    "If all tasks have plans or none are actionable, say so and stop.\n\n"
    "plan_propose notifies the user with a link to the plan. "
    "Do not send another notification about it.\n"
)


def _shipped_job(job_id: str) -> dict:
    return next(
        c for c in (*setup_writer.CORE_CRONS, *setup_writer.PRODUCTIVITY_CRONS) if c["id"] == job_id
    )


def _jobs_of(path: Path) -> dict[str, dict]:
    return {job["id"]: job for job in yaml.safe_load(path.read_text(encoding="utf-8"))["jobs"]}


class TestEarlierPromptsOfTheReviserAndThePlanner:
    """Both told the agent to send a notification of its own after a
    proposal; the planner also listed every open task, and later proposed
    without a summary. The reviser's second prompt did not name the plan
    type."""

    @pytest.mark.parametrize("job_id", ["skill-reviser", "task-planner"])
    def test_the_first_prompt_becomes_the_current_one(self, job_id: str) -> None:
        earlier, current = _jobs_of(_FIRST_PROMPTS)[job_id]["prompt"], _shipped_job(job_id)["prompt"]
        assert earlier != current and "use `notify`" in earlier
        assert setup_writer.current_values_of_shipped_job(job_id, prompt=earlier) == {"prompt": current}

    @pytest.mark.parametrize(("job_id", "earlier"), [
        ("skill-reviser", _REVISER_SECOND_PROMPT),
        ("task-planner", _PLANNER_SECOND_PROMPT),
    ])
    def test_the_second_prompt_becomes_the_current_one(self, job_id: str, earlier: str) -> None:
        assert setup_writer.current_values_of_shipped_job(
            job_id, prompt=earlier,
        ) == {"prompt": _shipped_job(job_id)["prompt"]}

    @pytest.mark.parametrize("job_id", ["skill-reviser", "task-planner"])
    def test_an_edited_prompt_stays(self, job_id: str) -> None:
        assert setup_writer.current_values_of_shipped_job(job_id, prompt="Mine.") == {}


class TestMemoryMaintenanceBeforeItTrimmedHotMemory:
    """memory-maintenance gained a part that trims MEMORY.md when the file is
    over memory.hot_budget_bytes. An install with either earlier wording
    gets the current prompt."""

    @pytest.mark.parametrize("earlier", [
        setup_writer._MEMORY_MAINTENANCE_BEFORE_HOT_BUDGET,
        setup_writer._LOOM_MEMORY_MAINTENANCE_BEFORE_HOT_BUDGET,
    ], ids=["memu", "loom"])
    def test_an_earlier_prompt_becomes_the_current_one(self, earlier: str) -> None:
        current = _shipped_job("memory-maintenance")["prompt"]
        assert "MEMORY.md" not in earlier and "## Phase 4: MEMORY.md" in current
        assert setup_writer.current_values_of_shipped_job(
            "memory-maintenance", prompt=earlier,
        ) == {"prompt": current}

    def test_under_loom_the_current_prompt_runs_in_its_loom_wording(self) -> None:
        from nerve.memory import loom_prompts

        shipped = _shipped_job("memory-maintenance")
        reworded = setup_writer.loom_wording_of_shipped_job(
            "memory-maintenance", shipped["prompt"], shipped["description"],
        )
        assert reworded is not None and reworded[0] == loom_prompts.MAINTENANCE_PROMPT
        assert "MEMORY.md is over its budget" in loom_prompts.MAINTENANCE_PROMPT
        assert "loom_memory_set" in loom_prompts.MAINTENANCE_PROMPT


class TestAChangedBuiltInJobNeedsItsEarlierValue:
    """An install keeps the schedule, the description and the prompt that its
    system.yaml was written with, unless the earlier value is in the table of
    what earlier releases shipped. This fails when one of them changes."""

    # sha256 of the stripped value, 16 hex digits: schedule, description, prompt.
    DIGESTS = {
        "memory-maintenance": ("d9fdb8516ce96c9a", "fce1b81d52afe073", "44c0b8e44106752d"),
        "inbox-processor": ("03cec5ca8e0d93cd", "07583577c07d5d08", "234047458c87472d"),
        "task-planner": ("641898abf01533c3", "f22747568bf437d6", "13ca985f3570e5c6"),
        "skill-extractor": ("d9fdb8516ce96c9a", "c152e537f9adad0a", "46a27bc99b38d18e"),
        "skill-reviser": ("5077355b926bf223", "c1d65b8f9fdfbedb", "42cd0d560c066dba"),
        "machine-maintenance": ("f8db192e9cd0c5b1", "622965a85b99afd0", "319624dd7797863e"),
    }

    # sha256 of the stripped Loom wording of memory-maintenance, 16 hex
    # digits. A system.yaml written under Loom holds it, and no digest above
    # covers it.
    LOOM_MEMORY_MAINTENANCE = "edaa7b8336c7b82c"

    def test_the_loom_wording_is_what_its_digest_records(self) -> None:
        import hashlib

        from nerve.memory import loom_prompts

        current = hashlib.sha256(loom_prompts.MAINTENANCE_PROMPT.strip().encode()).hexdigest()[:16]
        assert current == self.LOOM_MEMORY_MAINTENANCE, (
            "The Loom wording of memory-maintenance changed. A system.yaml written under Loom "
            "holds the wording it replaces: add that to setup_writer._SUPERSEDED_CRON_VALUES "
            "first, so that those installs get the new one; then update the digest here."
        )

    def test_the_catalogue_is_what_the_digests_record(self) -> None:
        import hashlib

        current = {
            cron["id"]: tuple(
                hashlib.sha256(str(cron[key]).strip().encode()).hexdigest()[:16]
                for key in ("schedule", "description", "prompt")
            )
            for cron in (*setup_writer.CORE_CRONS, *setup_writer.PRODUCTIVITY_CRONS)
        }
        assert current == self.DIGESTS, (
            "The schedule, the description or the prompt of a built-in job changed. "
            "Add the value it replaces to setup_writer._SUPERSEDED_CRON_VALUES first, "
            "so that installs that have it get the new one; then update the digest here."
        )


class TestRewritingAnEarlierSystemFile:
    """The file gets this release's values where it holds what an earlier
    release wrote, when writing it again loses nothing."""

    WRITTEN = {
        "memory-maintenance": ("prompt",),
        "skill-extractor": ("description", "prompt", "schedule"),
        "skill-reviser": ("prompt",),
        "task-planner": ("prompt",),
    }

    @staticmethod
    def _file(tmp_path: Path) -> Path:
        path = tmp_path / "system.yaml"
        path.write_bytes(_FIRST_PROMPTS.read_bytes())
        return path

    def test_the_file_gets_this_releases_values(self, tmp_path: Path) -> None:
        path = self._file(tmp_path)
        before = _jobs_of(path)
        opening = setup_writer.leading_comment(path.read_text(encoding="utf-8"))

        assert setup_writer.rewrite_superseded_cron_values(path) == self.WRITTEN

        after = _jobs_of(path)
        assert opening and path.read_text(encoding="utf-8").startswith(opening)
        assert list(after) == list(before)
        for job_id, entry in before.items():
            assert list(after[job_id]) == list(entry)
            for key, value in entry.items():
                if key in self.WRITTEN.get(job_id, ()):
                    assert after[job_id][key] == _shipped_job(job_id)[key] != value
                else:
                    assert after[job_id][key] == value
        # Nothing is left to replace.
        written = path.read_bytes()
        assert setup_writer.rewrite_superseded_cron_values(path) == {}
        assert path.read_bytes() == written

    def test_an_edited_value_stays(self, tmp_path: Path) -> None:
        path = self._file(tmp_path)
        text = path.read_text(encoding="utf-8")
        assert "  schedule: 0 */12 * * *\n" in text
        path.write_text(text.replace("  schedule: 0 */12 * * *\n", "  schedule: 0 9 * * 1\n"), encoding="utf-8")

        assert setup_writer.rewrite_superseded_cron_values(path)["skill-extractor"] == ("description", "prompt")
        assert _jobs_of(path)["skill-extractor"]["schedule"] == "0 9 * * 1"

    def test_a_file_that_was_edited_by_hand_is_left_as_it_is(self, tmp_path: Path) -> None:
        """Dumped again, it would lose the comment."""
        path = self._file(tmp_path)
        text = path.read_text(encoding="utf-8")
        assert "- id: skill-extractor\n" in text
        path.write_text(text.replace("- id: skill-extractor\n", "# Mine.\n- id: skill-extractor\n"), encoding="utf-8")
        before = path.read_bytes()

        assert setup_writer.rewrite_superseded_cron_values(path) == {}
        assert path.read_bytes() == before

    @pytest.mark.skipif(os.geteuid() == 0, reason="root may write a read-only file")
    def test_a_read_only_file_is_left_as_it_is(self, tmp_path: Path) -> None:
        path = self._file(tmp_path)
        path.chmod(0o444)
        before = path.read_bytes()

        assert setup_writer.rewrite_superseded_cron_values(path) == {}
        assert path.read_bytes() == before

    def test_a_missing_file_has_nothing_to_write(self, tmp_path: Path) -> None:
        assert setup_writer.rewrite_superseded_cron_values(tmp_path / "system.yaml") == {}

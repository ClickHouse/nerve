"""The defaults file: ``<config_dir>/defaults.yaml``, the lowest config layer.

It answers for the settings that no layer of the instance states, so whoever
runs the instance for somebody else can give a default and move it later:
an instance that did not choose follows the file, one that chose keeps its
choice. Setup leaves alone what the file states: it writes no default of its
own for it and does not ask for it.
"""

from __future__ import annotations

import logging
import shutil
import subprocess
from pathlib import Path

import pytest

import yaml

from nerve.config import (
    DEFAULT_CRON_MODEL,
    DEFAULT_EFFORT,
    DEFAULT_FAST_MODEL,
    DEFAULT_MEMORIZE_MODEL,
    DEFAULT_MODEL,
    DEFAULT_RECALL_MODEL,
    DEFAULT_TITLE_MODEL,
    ConfigError,
    defaults_layer_leaves,
    defaults_layer_paths,
    load_config,
    read_defaults_layer,
    workspace_settings_file,
)
from nerve.config_validate import validate_config_bundle
from nerve.setup_provenance import defaults_paths
from nerve.setup_writer import (
    BEDROCK_MODEL_PATHS,
    SetupChoices,
    apply_mode,
    leaf_paths,
    write_workspace_settings,
)


def _install(
    tmp_path: Path, *, defaults: str | None = None, settings: str = "", base: str = "", local: str = "",
) -> Path:
    config_dir = tmp_path / "cfg"
    workspace = tmp_path / "ws"
    config_dir.mkdir(parents=True)
    (workspace / "config").mkdir(parents=True)
    (config_dir / "config.yaml").write_text(f"workspace: {workspace}\n" + base, encoding="utf-8")
    if local:
        (config_dir / "config.local.yaml").write_text(local, encoding="utf-8")
    if settings:
        workspace_settings_file(workspace).write_text(settings, encoding="utf-8")
    if defaults is not None:
        (config_dir / "defaults.yaml").write_text(defaults, encoding="utf-8")
    return config_dir


class TestTheLayer:
    def test_without_the_file_the_built_in_defaults_answer(self, tmp_path):
        config = load_config(_install(tmp_path))
        assert (config.agent.model, config.agent.cron_model, config.agent.effort) == (
            DEFAULT_MODEL, DEFAULT_CRON_MODEL, DEFAULT_EFFORT,
        )

    def test_it_answers_for_what_no_other_layer_states(self, tmp_path):
        config = load_config(_install(
            tmp_path,
            defaults="agent:\n  model: model-from-defaults\n  cron_effort: high\n",
            settings="agent:\n  effort: low\n",
        ))
        # Merged key by key: the file gives the model, the settings the effort.
        assert (config.agent.model, config.agent.effort, config.agent.cron_effort) == (
            "model-from-defaults", "low", "high",
        )
        # What the file leaves out is still the built-in default.
        assert config.agent.cron_model == DEFAULT_CRON_MODEL

    @pytest.mark.parametrize("layer", ["settings", "base", "local"])
    def test_every_layer_of_the_instance_outranks_it(self, tmp_path, layer):
        stated = "agent:\n  model: model-of-the-instance\n"
        config = load_config(_install(
            tmp_path, defaults="agent:\n  model: model-from-defaults\n", **{layer: stated},
        ))
        assert config.agent.model == "model-of-the-instance"

    def test_a_reference_to_the_environment_resolves(self, tmp_path, monkeypatch):
        config_dir = _install(tmp_path, defaults="agent:\n  model: ${NERVE_TEST_DEFAULT_MODEL:-model-a}\n")
        assert load_config(config_dir).agent.model == "model-a"
        monkeypatch.setenv("NERVE_TEST_DEFAULT_MODEL", "model-b")
        assert load_config(config_dir).agent.model == "model-b"

    def test_a_new_default_reaches_the_instance_that_did_not_choose(self, tmp_path):
        config_dir = _install(tmp_path, defaults="agent:\n  model: model-a\n")
        assert load_config(config_dir).agent.model == "model-a"
        (config_dir / "defaults.yaml").write_text("agent:\n  model: model-b\n", encoding="utf-8")
        assert load_config(config_dir).agent.model == "model-b"

    def test_and_not_the_one_that_chose(self, tmp_path):
        config_dir = _install(
            tmp_path, defaults="agent:\n  model: model-a\n", settings="agent:\n  model: my-model\n",
        )
        (config_dir / "defaults.yaml").write_text("agent:\n  model: model-b\n", encoding="utf-8")
        assert load_config(config_dir).agent.model == "my-model"


class TestWhatItCannotDo:
    @pytest.mark.parametrize("body", ["- a\n- list\n", "agent: [unclosed\n", "just a string\n"])
    def test_a_file_of_the_wrong_shape_is_an_error(self, tmp_path, body):
        """Not an empty layer: its defaults would go back to the built-in
        ones without a word."""
        config_dir = _install(tmp_path, defaults=body)
        with pytest.raises(ConfigError, match="defaults.yaml"):
            load_config(config_dir)
        result = validate_config_bundle(config_dir)
        assert not result.ok and any("defaults.yaml" in e for e in result.errors)

    def test_an_empty_file_is_no_layer(self, tmp_path):
        config_dir = _install(tmp_path, defaults="# nothing yet\n")
        assert read_defaults_layer(config_dir) == {}
        assert load_config(config_dir).agent.model == DEFAULT_MODEL

    def test_it_cannot_move_the_workspace_or_lock_the_instance(self, tmp_path, caplog):
        elsewhere = tmp_path / "elsewhere"
        config_dir = _install(
            tmp_path, defaults=f"workspace: {elsewhere}\nlockdown: true\nagent:\n  model: model-a\n",
        )
        with caplog.at_level(logging.WARNING, logger="nerve.config"):
            config = load_config(config_dir)
        assert Path(config.workspace) == tmp_path / "ws"
        assert config.lockdown is False
        assert config.agent.model == "model-a"
        assert any("'workspace', 'lockdown'" in r.getMessage() for r in caplog.records)

    def test_a_locked_instance_does_not_read_it(self, tmp_path, caplog):
        """A file on the machine, like config.yaml: a locked instance takes
        its configuration from the tracked settings alone."""
        if not shutil.which("git"):
            pytest.skip("git not available")
        config_dir = _install(
            tmp_path,
            defaults="agent:\n  model: model-from-defaults\n",
            settings="lockdown: true\nauth:\n  jwt_secret: test-secret\n",
        )
        workspace = tmp_path / "ws"
        for args in (["init", "-q"], ["remote", "add", "origin", "https://example.invalid/config.git"]):
            subprocess.run(["git", *args], cwd=str(workspace), check=True, capture_output=True)
        with caplog.at_level(logging.WARNING, logger="nerve.config"):
            config = load_config(config_dir)
        assert config.lockdown is True
        assert config.agent.model == DEFAULT_MODEL
        assert any("defaults.yaml" in r.getMessage() and "locked" in r.getMessage() for r in caplog.records)
        # So setup treats nothing as provided there.
        assert defaults_paths(config) == frozenset()

    def test_the_portable_view_leaves_it_out(self, tmp_path):
        """A check of what a shared repository carries does not depend on a
        file of the machine that runs the check."""
        config_dir = _install(tmp_path, defaults="- not\n- a mapping\n", settings="timezone: UTC\n")
        assert not validate_config_bundle(config_dir).ok
        assert validate_config_bundle(config_dir, workspace_override=tmp_path / "ws", portable_only=True).ok


def _settings(tmp_path: Path) -> dict:
    return leaf_paths(yaml.safe_load(workspace_settings_file(tmp_path / "ws").read_text(encoding="utf-8")) or {})


class TestWhatItStates:
    """Which settings the file answers for: what setup leaves alone."""

    def test_every_leaf_with_a_value(self, tmp_path):
        config_dir = _install(tmp_path, defaults=(
            "agent:\n  model: model-a\n  effort: high\n  max_turns: 200\n"
            "memory:\n  categories:\n  - name: one\n"
        ))
        assert defaults_layer_paths(config_dir) == {
            "agent.model", "agent.effort", "agent.max_turns", "memory.categories",
        }
        assert defaults_paths(load_config(config_dir)) == defaults_layer_paths(config_dir)
        # With the value each has, for the installer.
        leaves = defaults_layer_leaves(config_dir)
        assert (leaves["agent.model"], leaves["agent.max_turns"]) == ("model-a", 200)

    def test_an_empty_leaf_states_nothing(self, tmp_path):
        config_dir = _install(tmp_path, defaults='agent:\n  model:\n  effort: ""\n  cron_model: model-a\n')
        assert defaults_layer_paths(config_dir) == {"agent.cron_model"}

    def test_neither_do_the_keys_it_cannot_state(self, tmp_path):
        config_dir = _install(tmp_path, defaults="workspace: /elsewhere\nlockdown: true\ntimezone: UTC\n")
        assert defaults_layer_paths(config_dir) == {"timezone"}

    @pytest.mark.parametrize("body", [None, "# nothing yet\n", "- broken\n"])
    def test_no_file_and_an_unreadable_one_state_nothing(self, tmp_path, body):
        assert defaults_layer_paths(_install(tmp_path, defaults=body)) == frozenset()


class TestSetupLeavesItAlone:
    """A value that setup wrote into the instance's settings would outrank
    the file, and the instance would stay on it when the file moves."""

    DEFAULTS = "agent:\n  model: model-a\n  cron_model: model-a\n  effort: high\n"
    # Every setting that names a model, each with a catalogue id.
    CATALOGUE_IDS = (
        f"agent:\n  model: {DEFAULT_MODEL}\n  cron_model: {DEFAULT_CRON_MODEL}\n"
        f"  title_model: {DEFAULT_TITLE_MODEL}\n  effort: high\n"
        f"memory:\n  recall_model: {DEFAULT_RECALL_MODEL}\n  memorize_model: {DEFAULT_MEMORIZE_MODEL}\n"
        f"  fast_model: {DEFAULT_FAST_MODEL}\n"
    )

    @staticmethod
    def _on_bedrock(tmp_path: Path) -> SetupChoices:
        return SetupChoices(
            mode="personal", workspace_path=tmp_path / "ws", provider_type="bedrock", aws_region="eu-west-1",
        )

    def test_the_mode_step_fills_only_what_the_file_leaves_out(self, tmp_path):
        config_dir = _install(tmp_path, defaults=self.DEFAULTS)
        outcome = apply_mode(tmp_path / "ws", "personal", provided=defaults_layer_paths(config_dir))
        written = _settings(tmp_path)
        assert not {"agent.model", "agent.cron_model", "agent.effort"} & set(written)
        assert not {"agent.model", "agent.cron_model", "agent.effort"} & set(outcome.settings_defaults_added)
        # The rest of its defaults are filled as on any install.
        assert {"agent.max_turns", "agent.thinking", "memory.recall_model", "memory.categories"} <= set(written)
        config = load_config(config_dir)
        assert (config.agent.model, config.agent.cron_model, config.agent.effort) == ("model-a", "model-a", "high")
        # The file moves, and the instance with it.
        (config_dir / "defaults.yaml").write_text(self.DEFAULTS.replace("model-a", "model-b"), encoding="utf-8")
        assert load_config(config_dir).agent.model == "model-b"

    def test_without_the_file_the_mode_step_writes_its_defaults(self, tmp_path):
        config_dir = _install(tmp_path)
        apply_mode(tmp_path / "ws", "personal", provided=defaults_layer_paths(config_dir))
        written = _settings(tmp_path)
        assert (written["agent.model"], written["agent.cron_model"], written["agent.effort"]) == (
            DEFAULT_MODEL, DEFAULT_CRON_MODEL, DEFAULT_EFFORT,
        )

    def test_a_setting_of_the_instance_stays(self, tmp_path):
        """The override: the instance says another model, and keeps it."""
        config_dir = _install(tmp_path, defaults=self.DEFAULTS, settings="agent:\n  model: my-model\n")
        apply_mode(tmp_path / "ws", "personal", provided=defaults_layer_paths(config_dir))
        assert _settings(tmp_path)["agent.model"] == "my-model"
        (config_dir / "defaults.yaml").write_text(self.DEFAULTS.replace("model-a", "model-b"), encoding="utf-8")
        config = load_config(config_dir)
        assert (config.agent.model, config.agent.cron_model) == ("my-model", "model-b")

    def test_the_installer_writes_no_default_of_its_own_for_it(self, tmp_path):
        config_dir = _install(tmp_path, defaults=self.DEFAULTS)
        choices = SetupChoices(mode="personal", workspace_path=tmp_path / "ws")
        outcome = write_workspace_settings(choices, provided=defaults_layer_leaves(config_dir))
        assert outcome.wrote
        written = _settings(tmp_path)
        assert not {"agent.model", "agent.cron_model", "agent.effort"} & set(written)
        assert written["agent.max_turns"] == 1000 and "memory.recall_model" in written

    def test_but_a_picked_model_is_written(self, tmp_path):
        config_dir = _install(tmp_path, defaults=self.DEFAULTS)
        choices = SetupChoices(
            mode="personal", workspace_path=tmp_path / "ws", agent_model="my-model", agent_effort="low",
        )
        write_workspace_settings(choices, provided=defaults_layer_leaves(config_dir))
        written = _settings(tmp_path)
        assert (written["agent.model"], written["agent.cron_model"], written["agent.effort"]) == (
            "my-model", "my-model", "low",
        )

    def test_a_setting_of_the_instance_outlasts_the_installer(self, tmp_path):
        config_dir = _install(tmp_path, defaults=self.DEFAULTS, settings="agent:\n  model: my-model\n")
        choices = SetupChoices(mode="personal", workspace_path=tmp_path / "ws")
        write_workspace_settings(choices, provided=defaults_layer_leaves(config_dir))
        assert _settings(tmp_path)["agent.model"] == "my-model"

    def test_on_bedrock_the_installer_writes_its_id_over_a_catalogue_id(self, tmp_path):
        """Bedrock takes no catalogue id: the file's would fail every call."""
        config_dir = _install(tmp_path, defaults=self.CATALOGUE_IDS)
        write_workspace_settings(self._on_bedrock(tmp_path), provided=defaults_layer_leaves(config_dir))
        written = _settings(tmp_path)
        assert all(written[path].startswith("eu.anthropic.") for path in BEDROCK_MODEL_PATHS)
        # The effort is no id of a provider: it stays the file's.
        assert "agent.effort" not in written

    def test_on_bedrock_an_id_of_the_region_stays_the_files(self, tmp_path):
        config_dir = _install(
            tmp_path, defaults="agent:\n  model: eu.anthropic.model-a\n  cron_model: global.anthropic.model-a\n",
        )
        write_workspace_settings(self._on_bedrock(tmp_path), provided=defaults_layer_leaves(config_dir))
        assert not {"agent.model", "agent.cron_model"} & set(_settings(tmp_path))

    def test_on_bedrock_an_id_of_another_geography_does_not(self, tmp_path):
        config_dir = _install(tmp_path, defaults="agent:\n  model: us.anthropic.model-a\n")
        write_workspace_settings(self._on_bedrock(tmp_path), provided=defaults_layer_leaves(config_dir))
        assert _settings(tmp_path)["agent.model"].startswith("eu.anthropic.")

    @pytest.mark.parametrize("model", [
        "jp.anthropic.model-a",
        "arn:aws:bedrock:eu-west-1:000000000000:application-inference-profile/example",
        "${FLEET_MODEL}",
    ])
    def test_on_bedrock_an_id_that_tells_nothing_stays_the_files(self, tmp_path, monkeypatch, model):
        """A geography that the installer cannot tell from a region, an ARN,
        a variable that is not set here: whoever wrote it knows the provider."""
        monkeypatch.delenv("FLEET_MODEL", raising=False)
        config_dir = _install(tmp_path, defaults=f'agent:\n  model: "{model}"\n')
        write_workspace_settings(self._on_bedrock(tmp_path), provided=defaults_layer_leaves(config_dir))
        assert "agent.model" not in _settings(tmp_path)

    @pytest.mark.parametrize("value, stays_the_files", [(DEFAULT_MODEL, False), ("eu.anthropic.model-a", True)])
    def test_on_bedrock_a_reference_to_the_environment_is_read_as_its_value(
        self, tmp_path, monkeypatch, value, stays_the_files,
    ):
        monkeypatch.setenv("FLEET_MODEL", value)
        config_dir = _install(tmp_path, defaults='agent:\n  model: "${FLEET_MODEL}"\n')
        write_workspace_settings(self._on_bedrock(tmp_path), provided=defaults_layer_leaves(config_dir))
        assert ("agent.model" not in _settings(tmp_path)) is stays_the_files

    @pytest.mark.parametrize("left", ["us.anthropic.model-a", "anthropic.model-a"])
    def test_leaving_bedrock_the_installer_replaces_the_id_in_the_settings(self, tmp_path, left):
        """A Bedrock id that an earlier install left in the settings is no id
        of the provider now, though the file names the setting."""
        config_dir = _install(tmp_path, defaults=self.DEFAULTS, settings=f"agent:\n  model: {left}\n")
        choices = SetupChoices(mode="personal", workspace_path=tmp_path / "ws")
        write_workspace_settings(choices, provided=defaults_layer_leaves(config_dir))
        written = _settings(tmp_path)
        assert written["agent.model"] == DEFAULT_MODEL
        # The file's catalogue id for scheduled jobs fits, and stays the file's.
        assert "agent.cron_model" not in written

    @pytest.mark.parametrize("model", ["eu.anthropic.model-a", "global.anthropic.model-a", "us-gov.anthropic.model-a"])
    def test_off_bedrock_the_files_own_id_is_not_judged(self, tmp_path, model):
        """An LLM gateway in front of the provider may take names of any
        shape: what the file says stays the file's."""
        config_dir = _install(tmp_path, defaults=f"agent:\n  model: {model}\n")
        choices = SetupChoices(mode="personal", workspace_path=tmp_path / "ws")
        write_workspace_settings(choices, provided=defaults_layer_leaves(config_dir))
        assert "agent.model" not in _settings(tmp_path)

    @pytest.mark.parametrize("by", ["the tracked settings", "the environment"])
    def test_on_a_locked_instance_the_installer_writes_its_defaults(self, tmp_path, monkeypatch, by):
        """It does not read the file, so the file states nothing for it."""
        locked = "lockdown: true\n" if by == "the tracked settings" else "timezone: UTC\n"
        if by == "the environment":
            monkeypatch.setenv("NERVE_LOCKDOWN", "1")
        config_dir = _install(tmp_path, defaults=self.DEFAULTS, settings=locked)
        choices = SetupChoices(mode="personal", workspace_path=tmp_path / "ws")
        write_workspace_settings(choices, provided=defaults_layer_leaves(config_dir))
        written = _settings(tmp_path)
        assert (written["agent.model"], written["agent.cron_model"], written["agent.effort"]) == (
            DEFAULT_MODEL, DEFAULT_CRON_MODEL, DEFAULT_EFFORT,
        )

    def test_the_mode_step_on_bedrock_fills_bedrocks_ids(self, tmp_path):
        """An instance that is on Bedrock before the step may never save the
        provider step, which is what writes Bedrock's ids."""
        _install(tmp_path)
        apply_mode(tmp_path / "ws", "personal", bedrock_region="eu-west-1")
        written = _settings(tmp_path)
        assert all(written[path].startswith("eu.anthropic.") for path in BEDROCK_MODEL_PATHS)
        assert written["provider.type"] == "bedrock"

    def test_the_mode_step_on_bedrock_leaves_no_catalogue_id_to_the_file(self, tmp_path):
        config_dir = _install(tmp_path, defaults=(
            "provider:\n  type: bedrock\n  aws_region: eu-west-1\n"
            f"agent:\n  model: {DEFAULT_MODEL}\n  cron_model: eu.anthropic.model-a\n"
        ))
        apply_mode(
            tmp_path / "ws", "personal", provided=defaults_layer_paths(config_dir), bedrock_region="eu-west-1",
            models={"agent.model": DEFAULT_MODEL, "agent.cron_model": "eu.anthropic.model-a"},
        )
        written = _settings(tmp_path)
        assert written["agent.model"].startswith("eu.anthropic.")
        # The file's own Bedrock id and its provider stay the file's.
        assert not {"agent.cron_model", "provider.type"} & set(written)

    def test_the_installer_without_the_file_is_unchanged(self, tmp_path):
        _install(tmp_path)
        choices = SetupChoices(mode="personal", workspace_path=tmp_path / "ws")
        write_workspace_settings(choices)
        written = _settings(tmp_path)
        assert (written["agent.model"], written["agent.cron_model"], written["agent.effort"]) == (
            DEFAULT_MODEL, DEFAULT_CRON_MODEL, DEFAULT_EFFORT,
        )

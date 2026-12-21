"""Tests for config-dir resolution, the pointer file, unknown-key
validation, blank path settings, and config write-back helpers."""

from __future__ import annotations

import os
import stat
from pathlib import Path

import pytest
import yaml

from nerve import paths
from nerve.config import (
    BackupConfig,
    CodexConfig,
    CodexOriginConfig,
    CronConfig,
    NerveConfig,
    ProxyConfig,
    SlackConfig,
    SSLConfig,
    TelegramConfig,
    WorkflowRunsConfig,
    append_telegram_allowed_user,
    load_config,
    read_config_pointer,
    resolve_config_dir,
    validate_config_keys,
    write_config_pointer,
)


@pytest.fixture
def configured(tmp_path: Path) -> Path:
    """A directory that looks like a real install."""
    d = tmp_path / "install"
    d.mkdir()
    (d / "config.yaml").write_text("workspace: ~/ws\n")
    (d / "config.local.yaml").write_text("anthropic_api_key: sk-ant-test\n")
    return d


@pytest.fixture
def elsewhere(tmp_path: Path) -> Path:
    """An empty directory with no config files."""
    d = tmp_path / "elsewhere"
    d.mkdir()
    return d


@pytest.fixture(autouse=True)
def _no_env_override(monkeypatch):
    monkeypatch.delenv("NERVE_CONFIG_DIR", raising=False)


class TestResolveConfigDir:
    def test_explicit_flag_wins(self, configured, elsewhere, monkeypatch):
        monkeypatch.setenv("NERVE_CONFIG_DIR", str(configured))
        d, source = resolve_config_dir(str(elsewhere))
        assert d == elsewhere
        assert source == "flag"

    def test_env_var(self, configured, elsewhere, monkeypatch):
        monkeypatch.chdir(elsewhere)
        monkeypatch.setenv("NERVE_CONFIG_DIR", str(configured))
        d, source = resolve_config_dir()
        assert d == configured
        assert source == "env"

    def test_cwd_with_config(self, configured, monkeypatch):
        monkeypatch.chdir(configured)
        d, source = resolve_config_dir()
        assert d == configured
        assert source == "cwd"

    def test_pointer_used_from_other_cwd(self, configured, elsewhere, monkeypatch):
        """The classic footgun: install configured in ~/nerve, command run from $HOME."""
        write_config_pointer(configured)
        monkeypatch.chdir(elsewhere)
        d, source = resolve_config_dir()
        assert d == configured.resolve()
        assert source == "pointer"

    def test_cwd_config_beats_pointer(self, configured, tmp_path, monkeypatch):
        """Dev workflow: a checkout with its own config wins over the pointer."""
        write_config_pointer(configured)
        dev = tmp_path / "dev-checkout"
        dev.mkdir()
        (dev / "config.yaml").write_text("workspace: ~/dev-ws\n")
        monkeypatch.chdir(dev)
        d, source = resolve_config_dir()
        assert d == dev
        assert source == "cwd"

    def test_stale_pointer_falls_back(self, tmp_path, elsewhere, monkeypatch):
        gone = tmp_path / "gone"
        gone.mkdir()
        write_config_pointer(gone)
        gone.rmdir()
        monkeypatch.chdir(elsewhere)
        d, source = resolve_config_dir()
        assert d == elsewhere
        assert source == "default"

    def test_pointer_without_config_files_ignored(self, elsewhere, tmp_path, monkeypatch):
        empty_install = tmp_path / "empty-install"
        empty_install.mkdir()
        write_config_pointer(empty_install)
        monkeypatch.chdir(elsewhere)
        d, source = resolve_config_dir()
        assert source == "default"

    def test_fresh_install_default(self, elsewhere, monkeypatch):
        monkeypatch.chdir(elsewhere)
        d, source = resolve_config_dir()
        assert d == elsewhere
        assert source == "default"


class TestConfigPointer:
    def test_round_trip(self, configured):
        write_config_pointer(configured)
        assert read_config_pointer() == configured.resolve()

    def test_missing_returns_none(self):
        assert read_config_pointer() is None

    def test_deleted_dir_returns_none(self, tmp_path):
        d = tmp_path / "d"
        d.mkdir()
        write_config_pointer(d)
        d.rmdir()
        assert read_config_pointer() is None


class TestLoadConfigDir:
    def test_load_config_records_dir(self, configured):
        config = load_config(configured)
        assert config.config_dir == configured

    def test_load_config_uses_resolution(self, configured, elsewhere, monkeypatch):
        """load_config(None) resolves via the waterfall, not bare CWD."""
        write_config_pointer(configured)
        monkeypatch.chdir(elsewhere)
        config = load_config()
        assert config.anthropic_api_key == "sk-ant-test"


class TestValidateConfigKeys:
    def test_clean_config_no_warnings(self):
        merged = {
            "workspace": "~/ws",
            "timezone": "UTC",
            "anthropic_api_key": "sk-ant-x",
            "telegram": {
                "enabled": True,
                "dm_policy": "pairing",
                "allowed_users": [1],
                "stream_mode": "partial",
                "source": {"enabled": True, "allow_chats": [-100123]},
            },
            "slack": {
                "enabled": True,
                "allow_channels": ["C0123ABC"],
                "source": {
                    "enabled": True,
                    "allow_channels": ["C0123ABC"],
                    "deny_channels": ["*-social"],
                    "deny_senders": ["*-bot"],
                },
            },
            "agent": {"model": "claude-opus-4-8"},
            "auth": {"jwt_secret": "s"},
        }
        assert validate_config_keys(merged) == []

    def test_channel_source_subject_keys_are_not_unknown(self):
        """``<channel>.source`` names the conversations in the transport's own
        noun, so the working keys are not the dataclass field names.

        Reported as unknown, they told an operator following the docs that a
        key Nerve does read was being ignored — while
        ``allow_conversations``, which no transport reads, passed silently.
        """
        assert validate_config_keys(
            {"slack": {"source": {"allow_channels": ["*"], "deny_channels": []}}},
        ) == []
        assert validate_config_keys(
            {"telegram": {"source": {"allow_chats": [1], "deny_chats": []}}},
        ) == []

    def test_a_typo_in_a_channel_source_is_still_reported(self):
        """The allowance is per key, not per subtree: the near-misses these
        keys invite are exactly what the validator exists to catch."""
        warnings = validate_config_keys(
            {"slack": {"source": {"allow_channel": ["*"]}}},   # singular
        )
        assert len(warnings) == 1
        assert "slack.source.allow_channel" in warnings[0]

        warnings = validate_config_keys(
            {"telegram": {"source": {"allow_channels": [1]}}},  # Slack's noun
        )
        assert len(warnings) == 1
        assert "telegram.source.allow_channels" in warnings[0]

    def test_unknown_top_level_key(self):
        warnings = validate_config_keys({"workspaec": "~/ws"})
        assert len(warnings) == 1
        assert "workspaec" in warnings[0]

    def test_unknown_nested_key_with_dotted_path(self):
        warnings = validate_config_keys({"telegram": {"dm_policyy": "pairing"}})
        assert len(warnings) == 1
        assert "telegram.dm_policyy" in warnings[0]

    def test_docker_entrypoint_keys_allowed(self):
        merged = {"claude_oauth_token": "tok", "github_token": "ghp_x"}
        assert validate_config_keys(merged) == []

    def test_opaque_subtrees_not_flagged(self):
        merged = {
            "mcp_servers": {"my-server": {"command": "x", "anything": 1}},
            "memory": {"categories": [{"name": "a", "description": "b"}]},
        }
        assert validate_config_keys(merged) == []


class TestTelegramDmPolicy:
    def test_default_is_pairing(self):
        assert TelegramConfig.from_dict({}).dm_policy == "pairing"

    def test_open_accepted(self):
        assert TelegramConfig.from_dict({"dm_policy": "open"}).dm_policy == "open"

    def test_invalid_falls_back_to_pairing(self):
        assert TelegramConfig.from_dict({"dm_policy": "weird"}).dm_policy == "pairing"

    def test_allowed_users_coerced_to_int(self):
        cfg = TelegramConfig.from_dict({"allowed_users": ["123", 456]})
        assert cfg.allowed_users == [123, 456]


class TestSlackIsOptIn:
    """Slack must not switch itself on for installations that predate it.

    Every existing config has no ``slack`` section. Reading that as enabled
    made ``nerve doctor`` report missing tokens and exit 1 on all of them.
    """

    def test_a_config_with_no_slack_section_is_disabled(self):
        assert NerveConfig.from_dict({"model": "x"}).slack.enabled is False

    def test_an_empty_slack_section_is_disabled(self):
        assert SlackConfig.from_dict({}).enabled is False

    def test_a_section_without_tokens_is_disabled(self):
        assert SlackConfig.from_dict({"allow_users": ["U0123ABC"]}).enabled is False

    def test_both_tokens_turn_it_on_without_an_enabled_key(self):
        cfg = SlackConfig.from_dict({"bot_token": "xoxb-1", "app_token": "xapp-1"})
        assert cfg.enabled is True

    def test_one_token_alone_is_not_enough(self):
        assert SlackConfig.from_dict({"bot_token": "xoxb-1"}).enabled is False

    def test_an_explicit_false_wins_over_the_tokens(self):
        cfg = SlackConfig.from_dict({
            "enabled": False, "bot_token": "xoxb-1", "app_token": "xapp-1",
        })
        assert cfg.enabled is False

    def test_an_explicit_true_is_honoured_without_tokens(self):
        # Someone who asks for Slack and forgets the tokens should be told
        # so by the doctor, not silently left with the channel off.
        assert SlackConfig.from_dict({"enabled": True}).enabled is True

    def test_lockdown_keeps_a_token_bearing_section_off(self):
        # Lockdown drops the machine-local layer that decides whether this
        # box answers Slack, so shared settings alone must not start it.
        cfg = SlackConfig.from_dict(
            {"bot_token": "xoxb-1", "app_token": "xapp-1"}, locked=True,
        )
        assert cfg.enabled is False

    def test_an_unreadable_value_falls_back_to_off(self):
        cfg = SlackConfig.from_dict({
            "enabled": "${SLACK_ON}", "bot_token": "xoxb-1", "app_token": "xapp-1",
        })
        assert cfg.enabled is False

    def test_direct_messages_are_an_explicit_opt_in(self):
        assert SlackConfig.from_dict({}).allow_direct_messages is False
        cfg = SlackConfig.from_dict({"allow_direct_messages": "true"})
        assert cfg.allow_direct_messages is True

    def test_the_doctor_says_nothing_about_an_unconfigured_slack(self):
        from nerve.cli import doctor_report

        report = doctor_report(NerveConfig.from_dict({"model": "x"}))
        assert "Slack enabled but" not in report
        assert "[--] Slack disabled" in report

    def test_the_doctor_still_reports_missing_tokens_when_asked_for(self):
        from nerve.cli import doctor_report

        report = doctor_report(NerveConfig.from_dict({"slack": {"enabled": True}}))
        assert "[ERR] Slack enabled but bot_token, app_token not set" in report

    def test_the_doctor_counts_direct_messages_as_a_guardrail(self):
        from nerve.cli import doctor_report

        report = doctor_report(NerveConfig.from_dict({
            "slack": {
                "enabled": True,
                "bot_token": "xoxb-test",
                "app_token": "xapp-test",
                "allow_direct_messages": True,
            },
        }))
        assert "direct messages allowed" in report
        assert "bot refuses every message" not in report


class TestSlackDefaultCommands:
    def test_only_globally_scoped_session_listing_is_off_by_default(self):
        from nerve.config import SLACK_DEFAULT_COMMANDS

        assert "sessions" not in SLACK_DEFAULT_COMMANDS
        assert "reply" in SLACK_DEFAULT_COMMANDS

    def test_they_are_still_available_on_request(self):
        from nerve.config import SLACK_ALL_COMMANDS

        cfg = SlackConfig.from_dict({"commands": ["sessions", "reply"]})
        assert cfg.commands == ["sessions", "reply"]
        assert {"sessions", "reply"} <= set(SLACK_ALL_COMMANDS)


class TestAppendTelegramAllowedUser:
    def test_creates_file_when_missing(self, tmp_path):
        assert append_telegram_allowed_user(tmp_path, 42) is True
        data = yaml.safe_load((tmp_path / "config.local.yaml").read_text())
        assert data["telegram"]["allowed_users"] == [42]

    def test_preserves_existing_keys(self, tmp_path):
        (tmp_path / "config.local.yaml").write_text(
            yaml.safe_dump({
                "anthropic_api_key": "sk-ant-keep",
                "telegram": {"bot_token": "123:abc"},
            })
        )
        assert append_telegram_allowed_user(tmp_path, 42) is True
        data = yaml.safe_load((tmp_path / "config.local.yaml").read_text())
        assert data["anthropic_api_key"] == "sk-ant-keep"
        assert data["telegram"]["bot_token"] == "123:abc"
        assert data["telegram"]["allowed_users"] == [42]

    def test_duplicate_returns_false(self, tmp_path):
        append_telegram_allowed_user(tmp_path, 42)
        assert append_telegram_allowed_user(tmp_path, 42) is False
        data = yaml.safe_load((tmp_path / "config.local.yaml").read_text())
        assert data["telegram"]["allowed_users"] == [42]

    def test_appends_second_user(self, tmp_path):
        append_telegram_allowed_user(tmp_path, 1)
        append_telegram_allowed_user(tmp_path, 2)
        data = yaml.safe_load((tmp_path / "config.local.yaml").read_text())
        assert data["telegram"]["allowed_users"] == [1, 2]

    def test_file_permissions(self, tmp_path):
        append_telegram_allowed_user(tmp_path, 42)
        mode = stat.S_IMODE(os.stat(tmp_path / "config.local.yaml").st_mode)
        assert mode == 0o600

    def test_it_raises_rather_than_rewrite_the_secrets_file_wide(
        self, tmp_path, monkeypatch,
    ):
        """When the file cannot be kept owner-only, nothing is written and the
        call raises. ``False`` means only "this id was already there"."""
        from nerve import paths as paths_mod

        (tmp_path / "config.local.yaml").write_text(
            "auth:\n  password_hash: keep-me\ntelegram:\n  bot_token: '1:x'\n"
        )
        os.chmod(tmp_path / "config.local.yaml", 0o600)
        monkeypatch.setattr(paths_mod, "_mode_is_private", lambda st_mode: False)

        with pytest.raises(paths_mod.InsecureFileError):
            append_telegram_allowed_user(tmp_path, 42)
        data = yaml.safe_load((tmp_path / "config.local.yaml").read_text())
        assert data["auth"]["password_hash"] == "keep-me"  # untouched
        assert "allowed_users" not in data.get("telegram", {})
        assert not (tmp_path / "config.local.yaml.tmp").exists()


class TestModelDefaultsAndAliases:
    def test_default_model_is_the_one_constant(self):
        from nerve.config import DEFAULT_MODEL, AgentConfig

        cfg = AgentConfig.from_dict({})
        assert cfg.model == DEFAULT_MODEL == "claude-opus-5-5"
        assert cfg.model_aliases == {}

    def test_model_aliases_parsed_and_normalized(self):
        from nerve.config import AgentConfig

        cfg = AgentConfig.from_dict(
            {"model_aliases": {"opus": "claude-opus-5", "sonnet": None}}
        )
        # None/falsy values normalize to "" (explicit unset marker).
        assert cfg.model_aliases == {"opus": "claude-opus-5", "sonnet": ""}

    def test_model_aliases_key_recognized_by_validator(self):
        # Guard: agent.model_aliases must not trip unknown-key warnings.
        merged = {"agent": {"model_aliases": {"opus": "claude-opus-5"}}}
        assert validate_config_keys(merged) == []


class TestAgentTeams:
    """agent.agent_teams — gates the CLI's SendMessage tool."""

    def test_enabled_by_default(self):
        from nerve.config import AgentConfig

        assert AgentConfig.from_dict({}).agent_teams is True

    def test_can_be_disabled(self):
        from nerve.config import AgentConfig

        assert AgentConfig.from_dict({"agent_teams": False}).agent_teams is False

    def test_key_recognized_by_validator(self):
        assert validate_config_keys({"agent": {"agent_teams": False}}) == []


class TestRefusalFallback:
    """agent.refusal_fallback — another model answers after a safeguard stop."""

    def test_enabled_by_default(self):
        from nerve.config import AgentConfig

        assert AgentConfig.from_dict({}).refusal_fallback is True

    def test_can_be_disabled(self):
        from nerve.config import AgentConfig

        assert AgentConfig.from_dict({"refusal_fallback": False}).refusal_fallback is False

    def test_key_recognized_by_validator(self):
        assert validate_config_keys({"agent": {"refusal_fallback": False}}) == []


class TestClaudeModels:
    """config.claude_models — the composer's selectable Claude model list."""

    def test_defaults_offer_current_generation(self):
        from nerve.config import DEFAULT_CLAUDE_MODELS, NerveConfig

        cfg = NerveConfig()
        # The built-in list, in its order; it names the configured default.
        assert cfg.claude_models == list(DEFAULT_CLAUDE_MODELS)
        assert cfg.agent.model in cfg.claude_models
        # More than one entry → the web composer renders the picker.
        assert len(cfg.claude_models) > 1

    def test_discovery_is_off_by_default(self):
        from nerve.config import DEFAULT_CLAUDE_MODELS, AgentConfig, NerveConfig

        assert AgentConfig().model_discovery is False
        assert AgentConfig.from_dict({}).model_discovery is False
        # A catalog handed in while discovery is off does not reach the menu.
        cfg = NerveConfig()
        assert cfg.selectable_claude_models(
            ["claude-opus-4-6", "claude-sonnet-4-5-20250929"],
        ) == list(DEFAULT_CLAUDE_MODELS)

    def test_list_order_is_kept_and_deduped(self):
        from nerve.config import AgentConfig, NerveConfig

        cfg = NerveConfig(agent=AgentConfig.from_dict({
            "model": "claude-sonnet-4-6",
            "models": ["claude-opus-5", "claude-sonnet-4-6", "claude-opus-5"],
        }))
        # The default is in the list, so it keeps its place.
        assert cfg.claude_models == ["claude-opus-5", "claude-sonnet-4-6"]

    def test_explicit_models_replace_builtins(self):
        from nerve.config import AgentConfig, NerveConfig

        cfg = NerveConfig(agent=AgentConfig.from_dict({
            "model": "claude-fable-5",
            "models": ["claude-opus-5"],
        }))
        assert cfg.claude_models == ["claude-fable-5", "claude-opus-5"]

    def test_bedrock_offers_only_configured_models(self):
        from nerve.config import AgentConfig, NerveConfig, ProviderConfig

        cfg = NerveConfig(
            provider=ProviderConfig(type="bedrock"),
            agent=AgentConfig.from_dict(
                {"model": "us.anthropic.claude-opus-5"}
            ),
        )
        # Bare built-in IDs don't resolve on Bedrock — never advertised.
        assert cfg.claude_models == ["us.anthropic.claude-opus-5"]

    def test_bedrock_with_explicit_models(self):
        from nerve.config import AgentConfig, NerveConfig, ProviderConfig

        cfg = NerveConfig(
            provider=ProviderConfig(type="bedrock"),
            agent=AgentConfig.from_dict({
                "model": "us.anthropic.claude-opus-5",
                "models": ["us.anthropic.claude-sonnet-4-6"],
            }),
        )
        assert cfg.claude_models == [
            "us.anthropic.claude-opus-5",
            "us.anthropic.claude-sonnet-4-6",
        ]

    def test_empty_entries_filtered(self):
        from nerve.config import AgentConfig

        cfg = AgentConfig.from_dict(
            {"models": ["", None, "  claude-opus-5  "]}
        )
        assert cfg.models == ["claude-opus-5"]

    def test_models_key_recognized_by_validator(self):
        # Guard: agent.models must not trip unknown-key warnings.
        merged = {"agent": {"models": ["claude-opus-5"]}}
        assert validate_config_keys(merged) == []


class TestModelDiscoveryExclusions:
    """agent.model_discovery_excluded_models — prune stale/unservable IDs that
    discovery advertises but the serving route cannot use, without a denylist
    that rots. Exercised through selectable_claude_models(discovered=...)."""

    def _cfg(self, *, model="claude-opus-5", excluded=None, models=None):
        from nerve.config import AgentConfig, NerveConfig

        agent = {"model": model, "model_discovery": True}
        if excluded is not None:
            agent["model_discovery_excluded_models"] = excluded
        if models is not None:
            agent["models"] = models
        return NerveConfig(agent=AgentConfig.from_dict(agent))

    def test_substring_prunes_matching_discovered_id(self):
        # The concrete case: a retired haiku the proxy still advertises.
        cfg = self._cfg(excluded=["claude-3-5-haiku"])
        got = cfg.selectable_claude_models([
            "claude-opus-5", "claude-3-5-haiku-20241022", "claude-sonnet-4-6",
        ])
        assert got == ["claude-opus-5", "claude-sonnet-4-6"]

    def test_exact_id_prunes_only_that_id(self):
        cfg = self._cfg(excluded=["claude-3-5-haiku-20241022"])
        got = cfg.selectable_claude_models([
            "claude-opus-5", "claude-3-5-haiku-20241022",
        ])
        assert got == ["claude-opus-5"]

    def test_matching_is_case_insensitive(self):
        cfg = self._cfg(excluded=["CLAUDE-3-5-HAIKU"])
        got = cfg.selectable_claude_models([
            "claude-opus-5", "claude-3-5-haiku-20241022",
        ])
        assert got == ["claude-opus-5"]

    def test_empty_and_whitespace_patterns_match_nothing(self):
        # An empty pattern must never be treated as "contained in everything".
        cfg = self._cfg(excluded=["", "   ", None])
        discovered = ["claude-opus-5", "claude-fable-5", "claude-sonnet-4-6"]
        assert cfg.selectable_claude_models(discovered) == discovered

    def test_no_patterns_is_a_noop(self):
        cfg = self._cfg(excluded=[])
        discovered = ["claude-opus-5", "claude-fable-5"]
        assert cfg.selectable_claude_models(discovered) == discovered

    def test_malformed_mapping_value_matches_nothing(self):
        # Regression: a YAML mapping is invalid for this list-typed field, and
        # the coercion layer leaves it in place (with a warning). Its keys must
        # NOT become active exclusion patterns — {haiku: false} once pruned the
        # haiku model because the matcher iterated the dict by key.
        from nerve.config import AgentConfig, NerveConfig

        agent = AgentConfig.from_dict({
            "model": "claude-opus-5",
            "model_discovery": True,
            "model_discovery_excluded_models": {"haiku": False},
        })
        cfg = NerveConfig(agent=agent)
        discovered = [
            "claude-opus-5", "claude-haiku-4-5-20251001", "claude-sonnet-4-6",
        ]
        assert cfg.selectable_claude_models(discovered) == discovered
        assert agent.is_model_discovery_excluded(
            "claude-haiku-4-5-20251001"
        ) is False

    def test_configured_default_is_never_pruned(self):
        # The default leads the picker even when it matches an exclusion.
        cfg = self._cfg(model="claude-opus-5", excluded=["opus"])
        got = cfg.selectable_claude_models([
            "claude-opus-5", "claude-sonnet-4-6",
        ])
        assert got == ["claude-opus-5", "claude-sonnet-4-6"]

    def test_all_discovered_excluded_keeps_only_default(self):
        # Not a discovery failure: must NOT fall back to the built-in list
        # (which would re-introduce IDs) — just the configured default.
        from nerve.config import DEFAULT_CLAUDE_MODELS

        cfg = self._cfg(model="claude-opus-5", excluded=["claude"])
        got = cfg.selectable_claude_models([
            "claude-3-5-haiku-20241022", "claude-2.1",
        ])
        assert got == ["claude-opus-5"]
        assert not (set(DEFAULT_CLAUDE_MODELS) - {"claude-opus-5"}) & set(got)

    def test_explicit_models_are_not_filtered(self):
        # An explicit agent.models list is authoritative: exclusions do not
        # apply, so config can intentionally override an exclusion.
        cfg = self._cfg(
            model="claude-opus-5",
            models=["claude-3-5-haiku-20241022"],
            excluded=["claude-3-5-haiku"],
        )
        got = cfg.selectable_claude_models([
            "claude-opus-5", "claude-sonnet-4-6",
        ])
        assert got == ["claude-opus-5", "claude-3-5-haiku-20241022"]

    def test_builtin_fallback_is_not_filtered(self):
        # With no discovery (discovered=None), the built-in list stands
        # untouched — exclusions target discovery only.
        from nerve.config import DEFAULT_CLAUDE_MODELS

        cfg = self._cfg(excluded=["haiku"])
        assert cfg.claude_models == cfg.selectable_claude_models()
        for model_id in DEFAULT_CLAUDE_MODELS:
            assert model_id in cfg.claude_models

    def test_bedrock_configured_models_are_not_filtered(self):
        from nerve.config import AgentConfig, NerveConfig, ProviderConfig

        cfg = NerveConfig(
            provider=ProviderConfig(type="bedrock"),
            agent=AgentConfig.from_dict({
                "model": "us.anthropic.claude-opus-5",
                "models": ["us.anthropic.claude-3-5-haiku-20241022"],
                "model_discovery_excluded_models": ["haiku"],
            }),
        )
        assert cfg.claude_models == [
            "us.anthropic.claude-opus-5",
            "us.anthropic.claude-3-5-haiku-20241022",
        ]

    def test_order_and_dedup_preserved_after_filtering(self):
        cfg = self._cfg(model="claude-opus-5", excluded=["fable"])
        got = cfg.selectable_claude_models([
            "claude-sonnet-4-6", "claude-fable-5", "claude-opus-5",
            "claude-sonnet-4-6",  # duplicate
        ])
        # Discovery order; fable pruned; deduped. The catalog names the
        # default, so it keeps its place.
        assert got == ["claude-sonnet-4-6", "claude-opus-5"]

    def test_key_recognized_by_validator(self):
        merged = {"agent": {"model_discovery_excluded_models": ["haiku"]}}
        assert validate_config_keys(merged) == []


class TestBlankPathSettingsMeanUnset:
    """A path setting left blank must fall back to its default, not to ".".

    ``Path("")`` is ``Path(".")`` and truthy, so a key written as ``runs_dir:``
    or ``cert: ""`` would otherwise sail straight past the ``or <default>``
    fallback and resolve to the working directory the daemon was started in —
    silently, since that directory usually exists and is writable. One test per
    key, because each one goes wrong in its own way: writing state where nobody
    will look for it, importing whatever ``.py`` files happen to be lying
    around, or serving TLS with no certificate.
    """

    def test_gateway_ssl_blank_cert_and_key_disable_tls(self):
        ssl = SSLConfig.from_dict({"cert": "", "key": ""})
        assert (ssl.cert, ssl.key) == (None, None)
        assert ssl.enabled is False

    def test_gateway_ssl_blank_cert_alone_disables_tls(self):
        """``enabled`` means "both files are set" — half-configured is off."""
        ssl = SSLConfig.from_dict({"cert": "", "key": "/etc/ssl/nerve.key"})
        assert ssl.enabled is False

    def test_workflows_runs_dir(self):
        """Run journals belong under the state dir, not next to the daemon."""
        cfg = WorkflowRunsConfig.from_dict({"runs_dir": ""})
        assert cfg.runs_dir == paths.nerve_path("workflow-runs")

    def test_proxy_binary_path(self):
        cfg = ProxyConfig.from_dict({"binary_path": ""})
        assert cfg.binary_path == paths.nerve_path("bin", "cli-proxy-api")

    def test_proxy_auth_dir(self):
        """Proxy OAuth material must not be dropped into the cwd."""
        cfg = ProxyConfig.from_dict({"auth_dir": ""})
        assert cfg.auth_dir == paths.nerve_path("cli-proxy-auth")

    def test_proxy_log_file(self):
        cfg = ProxyConfig.from_dict({"log_file": ""})
        assert cfg.log_file == paths.nerve_path("proxy.log")

    def test_cron_gate_plugins_dir(self):
        """This one executes what it finds — every ``*.py`` in the directory."""
        cfg = CronConfig.from_dict({"gate_plugins_dir": ""})
        assert cfg.gate_plugins_dir == paths.cron_dir() / "gates"

    def test_cron_jobs_file(self):
        cfg = CronConfig.from_dict({"jobs_file": ""})
        assert cfg.jobs_file == paths.cron_dir() / "jobs.yaml"

    def test_cron_system_file(self):
        cfg = CronConfig.from_dict({"system_file": ""})
        assert cfg.system_file == paths.cron_dir() / "system.yaml"

    def test_workspace(self):
        cfg = NerveConfig.from_dict({"workspace": ""})
        assert cfg.workspace == paths.default_workspace()

    @pytest.mark.parametrize("blank", ["   ", "\t", "\n", " \t "])
    def test_whitespace_only_counts_as_blank(self, blank):
        """A stray space after the colon is the likeliest way to write this."""
        cfg = CronConfig.from_dict({"gate_plugins_dir": blank})
        assert cfg.gate_plugins_dir == paths.cron_dir() / "gates"

    def test_an_env_var_that_expands_to_nothing_is_blank_too(self, monkeypatch):
        """``NERVE_TEST_RUNS_DIR=`` in a unit file or compose env block."""
        monkeypatch.setenv("NERVE_TEST_RUNS_DIR", "")
        cfg = WorkflowRunsConfig.from_dict({"runs_dir": "$NERVE_TEST_RUNS_DIR"})
        assert cfg.runs_dir == paths.nerve_path("workflow-runs")

    def test_a_configured_path_is_still_honored(self):
        cfg = CronConfig.from_dict({"gate_plugins_dir": "/opt/nerve/gates"})
        assert cfg.gate_plugins_dir == Path("/opt/nerve/gates")

    def test_tilde_still_expands(self):
        cfg = WorkflowRunsConfig.from_dict({"runs_dir": "~/runs"})
        assert cfg.runs_dir == Path.home() / "runs"

    def test_surrounding_whitespace_is_trimmed_not_baked_in(self):
        cfg = WorkflowRunsConfig.from_dict({"runs_dir": "  ~/runs  "})
        assert cfg.runs_dir == Path.home() / "runs"

    def test_a_set_env_var_still_expands(self, monkeypatch, tmp_path):
        monkeypatch.setenv("NERVE_TEST_RUNS_DIR", str(tmp_path / "runs"))
        cfg = WorkflowRunsConfig.from_dict({"runs_dir": "$NERVE_TEST_RUNS_DIR"})
        assert cfg.runs_dir == tmp_path / "runs"


class TestBlankStringPathSettingsMeanUnset:
    """The same rule for the path settings that stay ``str``.

    These fields are not ``Path``-typed, so they never reach
    ``_expand_path`` — something downstream re-expands them instead. That
    makes the rule easy to lose: ``or <default>`` catches ``""`` and a
    missing key but not ``"  "``, which is truthy and survives all the way
    to ``Path("  ")`` — a directory named two spaces, relative to wherever
    the daemon happened to start. A stray space after the colon is the
    likeliest way to write any of these.
    """

    @pytest.mark.parametrize("blank", ["", "   ", "\t", "\n", " \t "])
    def test_codex_origin_sessions_path(self, blank):
        cfg = CodexOriginConfig.from_dict({"path": blank})
        assert cfg.path == "~/.codex/sessions"

    @pytest.mark.parametrize("blank", ["", "   ", "\t", "\n", " \t "])
    def test_codex_origin_archive_path(self, blank):
        """Rollouts get *moved* here — a wrong value relocates real data."""
        cfg = CodexOriginConfig.from_dict({"archive_path": blank})
        assert cfg.archive_path == "~/.codex/archived_sessions"

    @pytest.mark.parametrize("blank", ["", "   ", "\t", "\n", " \t "])
    def test_codex_home_dir(self, blank):
        cfg = CodexConfig.from_dict({"home_dir": blank})
        assert cfg.home_dir == str(paths.nerve_path("codex"))

    @pytest.mark.parametrize("blank", ["   ", "\t", "\n", " \t "])
    def test_backup_target_dir_stays_unset(self, blank):
        """Blank means "no destination configured", and must keep meaning it.

        ``target_dir`` has no default to fall back to — the empty string *is*
        the unset value, and callers gate on it. Whitespace would read as a
        configured destination and send bundles to a directory named for a
        space.
        """
        cfg = BackupConfig.from_dict({"target_dir": blank})
        assert cfg.target_dir == ""

    def test_a_configured_string_path_is_still_honored(self):
        cfg = CodexOriginConfig.from_dict({"path": "/srv/codex/sessions"})
        assert cfg.path == "/srv/codex/sessions"

    def test_surrounding_whitespace_is_trimmed_not_baked_in(self):
        cfg = CodexOriginConfig.from_dict({"path": "  /srv/codex/sessions  "})
        assert cfg.path == "/srv/codex/sessions"


def test_slack_status_reactions_parse():
    from nerve.config import SlackConfig

    default = SlackConfig.from_dict({})
    assert (default.typing_reaction, default.done_reaction) == ("eyes", "white_check_mark")

    custom = SlackConfig.from_dict({"typing_reaction": ":team-seen:", "done_reaction": "team-done"})
    assert (custom.typing_reaction, custom.done_reaction) == ("team-seen", "team-done")

    for off in ("", None, False):
        cfg = SlackConfig.from_dict({"typing_reaction": off, "done_reaction": off})
        assert (cfg.typing_reaction, cfg.done_reaction) == ("", "")

    bad = SlackConfig.from_dict({"typing_reaction": 3})
    assert bad.typing_reaction == "eyes"

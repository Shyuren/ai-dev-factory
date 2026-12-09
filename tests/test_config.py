"""配置契约测试：不读取开发者 .env，不调用真实上游服务。"""

import os
from pathlib import Path

import pytest
import yaml
from pydantic import ValidationError

from orchestrator.config import Settings


REQUIRED_ENV = {
    "TELEGRAM_BOT_TOKEN": "test-telegram-token",
    "ASTRA_A_KEY": "test-astra-a-key",
    "ASTRA_B_KEY": "test-astra-b-key",
    "SOL_KEY": "test-sol-key",
    "TARGET_REPO_PATH": "/tmp/test-target-repo",
}


@pytest.fixture(autouse=True)
def isolated_environment(monkeypatch, tmp_path):
    names = {name.upper() for name in Settings.model_fields}
    for name in list(os.environ):
        if name.upper() in names:
            monkeypatch.delenv(name)
    monkeypatch.chdir(tmp_path)


@pytest.fixture
def required_env(monkeypatch):
    for name, value in REQUIRED_ENV.items():
        monkeypatch.setenv(name, value)


def test_environment_loading(required_env, monkeypatch):
    overrides = {
        "ALLOWED_USER_IDS": "101, 202",
        "LITELLM_BASE_URL": "http://localhost:5000/v1",
        "WORKTREE_BASE_PATH": "/tmp/custom-worktrees",
        "PREVIEW_URL": "https://preview.example/test",
        "ASTRA_A_CONCURRENCY": "4",
        "ASTRA_B_CONCURRENCY": "5",
        "SOL_CONCURRENCY": "6",
        "LOCAL_TEST_CONCURRENCY": "4",
        "CODEX_WIRE_API": "responses",
        "LITELLM_API_KEY": "sk-test-proxy-env",
    }
    for name, value in overrides.items():
        monkeypatch.setenv(name, value)
    settings = Settings()
    for name in ("telegram_bot_token", "astra_a_key", "astra_b_key", "sol_key"):
        assert getattr(settings, name).get_secret_value() == REQUIRED_ENV[name.upper()]
        assert REQUIRED_ENV[name.upper()] not in repr(settings)
    assert settings.target_repo_path == Path("/tmp/test-target-repo")
    assert settings.allowed_user_ids == [101, 202]
    assert str(settings.litellm_base_url) == "http://localhost:5000/v1"
    assert settings.worktree_base_path == Path("/tmp/custom-worktrees")
    assert str(settings.preview_url) == "https://preview.example/test"
    assert (
        settings.astra_a_concurrency,
        settings.astra_b_concurrency,
        settings.sol_concurrency,
        settings.local_test_concurrency,
    ) == (4, 5, 6, 4)
    assert settings.codex_wire_api == "responses"
    assert settings.litellm_api_key.get_secret_value() == "sk-test-proxy-env"
    assert "sk-test-proxy-env" not in repr(settings)


def test_dotenv_loading_and_environment_precedence(monkeypatch, tmp_path):
    dotenv = {**REQUIRED_ENV, "ALLOWED_USER_IDS": "[301, 302]", "PREVIEW_URL": "",
              "ASTRA_A_CONCURRENCY": "7", "ASTRA_A_MODEL": "openai/example-model",
              "CODEX_WIRE_API": "responses", "LITELLM_API_KEY": "sk-test-proxy-dotenv"}
    (tmp_path / ".env").write_text(
        "\n".join(f"{key}={value}" for key, value in dotenv.items()), encoding="utf-8"
    )
    monkeypatch.setenv("ASTRA_A_CONCURRENCY", "2")
    settings = Settings()
    assert settings.telegram_bot_token.get_secret_value() == REQUIRED_ENV["TELEGRAM_BOT_TOKEN"]
    assert settings.astra_b_key.get_secret_value() == REQUIRED_ENV["ASTRA_B_KEY"]
    assert settings.allowed_user_ids == [301, 302]
    assert settings.astra_a_concurrency == 2
    assert settings.codex_wire_api == "responses"
    assert settings.litellm_api_key.get_secret_value() == "sk-test-proxy-dotenv"
    assert settings.preview_url is None


def test_defaults(required_env):
    settings = Settings()
    assert settings.allowed_user_ids == []
    assert settings.astra_a_concurrency == 1
    assert settings.astra_b_concurrency == 2
    assert settings.sol_concurrency == 3
    assert settings.local_test_concurrency == 2
    assert settings.codex_wire_api == "chat"
    assert settings.litellm_api_key.get_secret_value() == "sk-local-factory"
    assert settings.worktree_base_path == Path("worktrees")
    assert str(settings.litellm_base_url) == "http://127.0.0.1:4000/v1"
    assert settings.preview_url is None


@pytest.mark.parametrize("raw, expected", [
    ("1, 2,3", [1, 2, 3]),
    ("[1, 2, 3]", [1, 2, 3]),
    ('["1", "2"]', [1, 2]),
    ("123", [123]),
    ("", []),
    ("  ", []),
    ("[]", []),
])
def test_whitelist_formats(required_env, monkeypatch, raw, expected):
    monkeypatch.setenv("ALLOWED_USER_IDS", raw)
    settings = Settings()
    assert settings.allowed_user_ids == expected
    assert all(type(value) is int for value in settings.allowed_user_ids)


@pytest.mark.parametrize("raw", [
    "abc", "1,nope", "1,,2", "1,", "[1,", "[true]", "[1.5]", "[null]",
    "0", "-1", "{}", "1.0",
])
def test_invalid_whitelist_rejected(required_env, monkeypatch, raw):
    monkeypatch.setenv("ALLOWED_USER_IDS", raw)
    with pytest.raises(ValidationError):
        Settings()


@pytest.mark.parametrize("name", [
    "ASTRA_A_CONCURRENCY", "ASTRA_B_CONCURRENCY", "SOL_CONCURRENCY",
    "LOCAL_TEST_CONCURRENCY",
])
@pytest.mark.parametrize("value", ["0", "-1", "1.5", "invalid"])
def test_invalid_concurrency_rejected(required_env, monkeypatch, name, value):
    monkeypatch.setenv(name, value)
    with pytest.raises(ValidationError):
        Settings()


@pytest.mark.parametrize("name", REQUIRED_ENV)
def test_required_configuration_missing(required_env, monkeypatch, name):
    monkeypatch.delenv(name)
    with pytest.raises(ValidationError):
        Settings()


@pytest.mark.parametrize("name", [*REQUIRED_ENV, "WORKTREE_BASE_PATH", "LITELLM_API_KEY"])
def test_blank_required_values_rejected(required_env, monkeypatch, name):
    monkeypatch.setenv(name, "   ")
    with pytest.raises(ValidationError):
        Settings()


@pytest.mark.parametrize("name", ["LITELLM_BASE_URL", "PREVIEW_URL"])
def test_invalid_url_rejected(required_env, monkeypatch, name):
    monkeypatch.setenv(name, "file:///tmp/not-an-http-service")
    with pytest.raises(ValidationError):
        Settings()


def test_gateway_routing_contract():
    path = Path(__file__).resolve().parents[1] / "orchestrator/litellm_config.yaml"
    config = yaml.safe_load(path.read_text(encoding="utf-8"))
    assert config["general_settings"]["master_key"] == "os.environ/LITELLM_API_KEY"
    routes = config["model_list"]
    assert len(routes) == 3
    assert {route["model_name"]: route["litellm_params"]["max_parallel_requests"]
            for route in routes} == {"astra-a": 1, "astra-b": 2, "sol": 3}
    router = config["router_settings"]
    assert router["num_retries"] == 0
    assert "retry_policy" not in router
    assert config["litellm_settings"]["num_retries"] == 0
    assert config["general_settings"]["background_health_checks"] is False
    for key in ("fallbacks", "context_window_fallbacks", "content_policy_fallbacks"):
        assert router[key] == []


@pytest.mark.parametrize("wire_api", ["chat", "responses"])
def test_wire_api_allowed_values(required_env, monkeypatch, wire_api):
    monkeypatch.setenv("CODEX_WIRE_API", wire_api)
    assert Settings().codex_wire_api == wire_api


@pytest.mark.parametrize("wire_api", ["", "CHAT", "response", "completions", " responses "])
def test_wire_api_rejects_unsupported_values(required_env, monkeypatch, wire_api):
    monkeypatch.setenv("CODEX_WIRE_API", wire_api)
    with pytest.raises(ValidationError, match="CODEX_WIRE_API"):
        Settings()


def test_proxy_config_environment_overrides_dotenv(required_env, monkeypatch, tmp_path):
    (tmp_path / ".env").write_text(
        "CODEX_WIRE_API=responses\nLITELLM_API_KEY=sk-test-file-key\n", encoding="utf-8"
    )
    monkeypatch.setenv("CODEX_WIRE_API", "chat")
    monkeypatch.setenv("LITELLM_API_KEY", "sk-test-process-key")
    settings = Settings()
    assert settings.codex_wire_api == "chat"
    assert settings.litellm_api_key.get_secret_value() == "sk-test-process-key"
    assert "sk-test-process-key" not in settings.model_dump_json()


def test_production_policy_defaults(required_env):
    config = Settings()
    assert config.astra_a_cooldown_seconds == 1800
    assert config.daily_review_fallback_to_astra_b is True
    assert config.auto_enqueue_inbox is True
    assert config.auto_merge_to_dev is True
    assert config.inbox_file_path == Path("/var/lib/ai-factory/state/INBOX.md")
    assert not config.inbox_file_path.is_relative_to(config.target_repo_path)


def test_production_policy_environment(required_env, monkeypatch, tmp_path):
    values = {
        "ASTRA_A_COOLDOWN_SECONDS": "3600", "DAILY_REVIEW_FALLBACK_TO_ASTRA_B": "false",
        "AUTO_ENQUEUE_INBOX": "false", "AUTO_MERGE_TO_DEV": "false", "INBOX_FILE_PATH": str(tmp_path / "state/INBOX.md"),
        "ASTRA_A_API_BASE": "https://direct.example/v1", "ASTRA_A_MODEL": "openai/custom-model",
    }
    for key, value in values.items():
        monkeypatch.setenv(key, value)
    config = Settings()
    assert config.astra_a_cooldown_seconds == 3600
    assert config.daily_review_fallback_to_astra_b is False
    assert config.auto_enqueue_inbox is False
    assert config.auto_merge_to_dev is False
    assert config.inbox_file_path == tmp_path / "state/INBOX.md"
    assert str(config.astra_a_api_base) == "https://direct.example/v1"
    assert config.astra_a_model == "openai/custom-model"


@pytest.mark.parametrize("value", ["0", "-1", "1.5", "bad"])
def test_invalid_cooldown_rejected(required_env, monkeypatch, value):
    monkeypatch.setenv("ASTRA_A_COOLDOWN_SECONDS", value)
    with pytest.raises(ValidationError):
        Settings()


def test_inbox_in_target_repo_rejected(required_env, monkeypatch, tmp_path):
    monkeypatch.setenv("TARGET_REPO_PATH", str(tmp_path / "repo"))
    monkeypatch.setenv("INBOX_FILE_PATH", str(tmp_path / "repo/state/INBOX.md"))
    with pytest.raises(ValidationError, match="之外"):
        Settings()


def test_inbox_symlink_into_target_repo_rejected(required_env, monkeypatch, tmp_path):
    repo = tmp_path / "repo"
    repo.mkdir()
    (tmp_path / "outside").symlink_to(repo, target_is_directory=True)
    monkeypatch.setenv("TARGET_REPO_PATH", str(repo))
    monkeypatch.setenv("INBOX_FILE_PATH", str(tmp_path / "outside/INBOX.md"))
    with pytest.raises(ValidationError, match="之外"):
        Settings()

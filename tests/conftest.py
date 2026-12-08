"""远程层测试使用的隔离配置；不读取开发者凭据。"""

import os

import pytest

from orchestrator.config import Settings


@pytest.fixture
def remote_config(tmp_path, monkeypatch):
    fields = {name.upper() for name in Settings.model_fields}
    for name in list(os.environ):
        if name.upper() in fields:
            monkeypatch.delenv(name)
    repo = tmp_path / "target"
    repo.mkdir()
    return Settings(
        _env_file=None, telegram_bot_token="123456:telegram-test-token",
        allowed_user_ids=[101, 202], astra_a_key="astra-a-test-secret",
        astra_b_key="astra-b-test-secret", sol_key="sol-test-secret",
        inbox_file_path=tmp_path / "state" / "INBOX.md",
        astra_a_api_base="https://astra.example/v1", astra_a_model="openai/upstream-astra",
        target_repo_path=repo, worktree_base_path=tmp_path / "worktrees",
        preview_url="https://preview.example/project", litellm_api_key="sk-test-remote-proxy",
    )

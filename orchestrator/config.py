"""从进程环境和工作目录下的 .env 加载配置，无启动副作用。"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Annotated, Any

from pydantic import Field, HttpUrl, PositiveInt, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict


class Settings(BaseSettings):
    """显式实例化以校验配置；进程环境变量优先于 .env。"""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",  # .env 也包含仅供 LiteLLM 使用的上游变量。
        hide_input_in_errors=True,
    )

    telegram_bot_token: SecretStr
    allowed_user_ids: Annotated[list[PositiveInt], NoDecode] = Field(
        default_factory=list
    )
    astra_a_key: SecretStr
    astra_b_key: SecretStr
    sol_key: SecretStr
    litellm_base_url: HttpUrl = HttpUrl("http://127.0.0.1:4000/v1")
    litellm_api_key: SecretStr = SecretStr("sk-local-factory")
    codex_wire_api: str = "chat"
    astra_a_api_base: HttpUrl | None = None
    astra_a_model: str = ""
    astra_a_cooldown_seconds: int = Field(default=1800, gt=0)
    daily_review_fallback_to_astra_b: bool = True
    inbox_file_path: Path = Path("/var/lib/ai-factory/state/INBOX.md")
    auto_enqueue_inbox: bool = True
    auto_merge_to_dev: bool = True
    target_repo_path: Path
    worktree_base_path: Path = Path("worktrees")
    preview_url: HttpUrl | None = None
    astra_a_concurrency: PositiveInt = 1
    astra_b_concurrency: PositiveInt = 2
    sol_concurrency: PositiveInt = 3
    local_test_concurrency: PositiveInt = 2

    @field_validator(
        "telegram_bot_token", "astra_a_key", "astra_b_key", "sol_key", "litellm_api_key", mode="before"
    )
    @classmethod
    def validate_secret(cls, value: Any) -> Any:
        raw = value.get_secret_value() if isinstance(value, SecretStr) else value
        if not isinstance(raw, str) or not raw.strip():
            raise ValueError("密钥不能为空")
        return raw.strip()

    @field_validator("codex_wire_api")
    @classmethod
    def validate_wire_api(cls, value: str) -> str:
        if value not in {"chat", "responses"}:
            raise ValueError('CODEX_WIRE_API 仅允许 "chat" 或 "responses"')
        return value

    @field_validator("allowed_user_ids", mode="before")
    @classmethod
    def parse_allowed_user_ids(cls, value: Any) -> list[int]:
        if isinstance(value, str):
            value = value.strip()
            if not value:
                return []
            value = json.loads(value) if value.startswith("[") else value.split(",")
        if not isinstance(value, list):
            raise ValueError("白名单必须是整数列表、JSON 数组或逗号分隔的整数")
        parsed = []
        for item in value:
            # 拒绝布尔值、小数和空项，避免隐式截断或意外授权。
            if type(item) is int:
                user_id = item
            elif isinstance(item, str) and item.strip().isascii() and item.strip().isdecimal():
                user_id = int(item.strip())
            else:
                raise ValueError("白名单每一项必须是正整数用户 ID")
            if user_id <= 0:
                raise ValueError("白名单每一项必须是正整数用户 ID")
            parsed.append(user_id)
        return parsed

    @field_validator("target_repo_path", "worktree_base_path", "inbox_file_path", mode="before")
    @classmethod
    def validate_path(cls, value: Any) -> Any:
        if isinstance(value, str):
            if not value.strip():
                raise ValueError("路径不能为空")
            return Path(value.strip()).expanduser()
        return value

    @field_validator("preview_url", mode="before")
    @classmethod
    def parse_optional_url(cls, value: Any) -> Any:
        return None if isinstance(value, str) and not value.strip() else value

    @model_validator(mode="after")
    def validate_inbox_location(self) -> Settings:
        if self.inbox_file_path.resolve().is_relative_to(self.target_repo_path.resolve()):
            raise ValueError("INBOX_FILE_PATH 必须在 TARGET_REPO_PATH 之外")
        return self

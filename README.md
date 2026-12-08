# ai-dev-factory

全 AI 自动化开发项目，要求 Python 3.10+。当前为第一阶段：工程骨架、配置校验、LiteLLM 网关配置和协作文档模板。调度器、Telegram 机器人、并发锁执行逻辑及自动回滚尚未实现。

## 本地准备

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
cp .env.example .env
# 编辑 .env，填写密钥、白名单与目标仓库路径。
pytest
```

测试使用临时配置与假密钥，无需真实凭据或外部服务。

## 配置使用

```python
from orchestrator.config import Settings

settings = Settings()  # 从当前工作目录的 .env 读取，进程环境变量优先。
# 也可用 Settings(_env_file="/absolute/path/to/.env") 指定配置文件。
```

- 必填：`TELEGRAM_BOT_TOKEN`、`ASTRA_A_KEY`、`ASTRA_B_KEY`、`SOL_KEY`、`TARGET_REPO_PATH`。密钥和路径不得为空。密钥以 SecretStr 存储，默认输出隐藏内容。
- `ALLOWED_USER_IDS` 支持 `123,456` 或 `[123,456]`，解析为正整数列表；未设置、空值或 `[]` 均表示没有获准用户。无效项使配置加载失败。
- `LITELLM_BASE_URL` 默认 `http://127.0.0.1:4000/v1`；`WORKTREE_BASE_PATH` 默认 `./worktrees`；`PREVIEW_URL` 可空，否则必须是 HTTP(S) URL。
- `ASTRA_A_CONCURRENCY`、`ASTRA_B_CONCURRENCY`、`SOL_CONCURRENCY`、`LOCAL_TEST_CONCURRENCY` 默认分别为 `1 / 2 / 3 / 1`，均必须是正整数。这些是供后续实现使用的配置值，本阶段不实现信号量或测试锁。
- 相对路径以进程工作目录为基准；本阶段不检查目标仓库是否存在，也不创建 worktree。
- 仅在显式实例化时读取配置。导入包不会启动任何服务。

## LiteLLM 网关

`orchestrator/litellm_config.yaml` 提供 `astra-a`、`astra-b`、`sol` 三条独立路由，并发上限固定为 `1 / 2 / 3`。应用侧并发环境变量不会改写 YAML；后续调整时需要协调两个配置的上限。

网关重试次数为 4，最小重试等待为 15 秒，明确设置 429 重试策略。所有 fallback 列表为空，严禁 astra-b 自动降级到 sol；后续调用方也不得传入跨路由 fallback。

上游服务尚未指定，因此 `.env.example` 中的 `*_MODEL`、`*_API_BASE` 是占位值，部署前必须替换为实际的供应商模型标识及地址。这六个变量由网关消费，应用配置忽略它们。`*_KEY` 则对应各路由的密钥。

LiteLLM Proxy 由独立部署环境提供，不在本阶段应用依赖内。部署时将这些变量注入网关进程，并挂载该 YAML 作为配置文件。仅创建 `.env` 或实例化 `Settings` 不会把变量导出给其他进程。网关通常使用 `litellm --config orchestrator/litellm_config.yaml --port 4000` 启动；须先完成其独立安装及环境注入。

## 文档模板

将 `templates/` 中的文档复制到目标仓库根目录，按项目实际情况填写：

- `AGENTS.md`：一任务一会话、测试门禁、防测试作弊、三轮熔断和红队规则。
- `SPEC.md`：范围、需求、约束及可验证验收标准。
- `TASKS.md`：任务状态、会话关联、基线、失败轮数和验证记录。
- `INBOX.md`：新需求、问题和待人工决策事项。
- `MAINTENANCE.md`：环境、排障、回滚和维护记录。

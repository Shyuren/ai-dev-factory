# ai-dev-factory

全 AI 自动化开发项目，要求 Python 3.10+。当前已完成第二阶段：工程骨架、配置校验、LiteLLM 网关配置、核心异步调度器及协作文档模板。Telegram 机器人和常驻服务入口尚未实现。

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
- `ASTRA_A_CONCURRENCY`、`ASTRA_B_CONCURRENCY`、`SOL_CONCURRENCY`、`LOCAL_TEST_CONCURRENCY` 默认分别为 `1 / 2 / 3 / 1`，均必须是正整数。调度器读取这些值建立渠道并发信号量和本地测试锁。
- 相对路径以进程工作目录为基准；配置加载时不检查仓库是否存在；WorktreeManager 在创建 worktree 时校验 Git 仓库与 dev 分支。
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


## 异步调度器（第二阶段）

`orchestrator/scheduler.py` 提供库接口，由后续机器人或服务入口调用，不在导入时运行任务。

```python
import asyncio
from orchestrator.config import Settings
from orchestrator.scheduler import Alert, Scheduler

async def on_alert(alert: Alert):
    # 后续可接入 Telegram 告警；不要在回调中重新启动已熔断任务。
    print(alert.task_id, alert.summary, alert.evidence_path)

async def main():
    scheduler = Scheduler(Settings(), alert_callback=on_alert)
    worktree = await scheduler.worktrees.create("task-001")
    result = await scheduler.run_task(
        worktree,
        "根据 SPEC.md 实现 TASKS.md 中的 task-001",
        ["/absolute/path/to/project/.venv/bin/python", "-m", "pytest"],
        channel="astra-b",
    )
    print(result.commit, result.review)
    # 普通任务留在独立分支，供调用方决定何时合并。
    # await scheduler.worktrees.merge(worktree, result.commit)
    # await scheduler.worktrees.cleanup(worktree)

asyncio.run(main())
```

运行前，目标仓库必须已有 `dev` 分支和基线提交，且 Git 提交身份已配置。需要独立安装 `codex` CLI、部署 LiteLLM 并填写上游配置；默认 CLI provider 使用 Responses API，网关及上游必须支持该接口。测试命令使用参数列表，不经过 shell；worktree 不会自动复制目标仓库的虚拟环境。上面的路径应替换为目标项目实际使用的解释器。

### 渠道与本地资源

- `dispatch(channel, operation)` 接收可重复调用的异步函数。每次重试都可能重新执行操作，调用方应考虑操作幂等性。
- 三个渠道分别限流；同一渠道所有任务及重试的相邻派发间隔至少 5 秒。CLI 的 stdout/stderr、HTTP 响应状态、HTTP 异常状态和 `RateLimitError` 都可触发 429 处理。
- 429 最多重试三次，等待 `10 / 30 / 90` 秒，各加 `0–10%` 随机抖动；渠道内其他排队任务也遵守该退避截止时间。退避期间释放渠道并发名额。
- `astra-b` 触发 429 后降到单并发；已有任务继续完成，新派发等待。连续 600 秒没有渠道错误后，在下一次调度检查时恢复配置上限；期间新的接口、CLI 或本地测试错误重新开始计时。
- 核心实现只允许 `astra-a` / `astra-b`，重试绝不改用 `sol`。`sol` 仅承担独立红队等显式任务。
- `run_tests()` 和默认红队阶段共用 `test_lock`。该锁覆盖通过调度器启动的测试，不约束 CLI 私自在实现过程中启动的测试或其他系统进程；需要绝对资源隔离时，应由部署环境提供容器/系统资源限制。
- 网关自身也有重试配置；真实请求总重试次数可能叠加。本阶段测试验证调度器自身的四次尝试上限。

### CLI 与停止

`run_cli(task_id, channel, prompt, cwd)` 注入该渠道的 `OPENAI_API_KEY` 和网关 `OPENAI_BASE_URL`，并显式指定 CLI provider、路由模型及无交互审批策略。实现阶段使用 `workspace-write`，默认红队使用 `read-only`，密钥不会放入命令行参数。

`await scheduler.stop(task_id)` 取消该任务的排队、退避、CLI、测试及赛马子任务。子进程先收到 TERM，默认 3 秒未退出则 KILL；POSIX 环境会处理整个进程组。停止保留工作区，不触发测试失败计数或破坏现场。应用需要自行把 `/stop` 或 OS 信号映射到这个方法。

### 测试闭环、红队与熔断

`run_task()` 要求本管理器创建的干净 worktree，按“实现 → 测试”执行，测试通过后提交，再自动调用 `sol` 红队。默认红队使用独立 CLI 调用，要求 JSON 格式的显式批准结果；CLI 退出码 0 本身不代表通过。红队拒绝、输出无效或修改候选内容都会阻止交付。可注入异步 `red_team_hook(TaskResult) -> ReviewResult` 接入自定义审查器；钩子在 `sol` 渠道锁和本地测试锁内执行，不应再次获取这些锁。

同一任务连续三次本地测试失败会停止重试，将补丁、最后一次测试日志和 Git 状态写入 `WORKTREE_BASE_PATH/.failures/<task_id>/`，然后在该 worktree 执行 `git reset --mixed HEAD` 和 `git checkout -- .`，清理暂存和未暂存的已跟踪修改。未跟踪文件保留，不执行 `git clean`。随后调用告警回调并抛出 `CircuitOpen`。成功通过测试会清零连续失败数；CLI 或接口错误独立处理，不冒充一次测试失败。若 CLI 或测试擅自改变 HEAD，则停止并保留现场。

失败次数、熔断状态和管理器所有权目前存于内存，同一进程内熔断任务不能再次执行。进程重启后的任务恢复、持久化及人工解除熔断流程属于后续阶段；已有分支和目录不会被自动覆盖或删除。

### `[RACE]` 赛马框架

调用 `run_race(task_id, prompt, test_command, select)` 显式进入赛马流程；机器人对 `[RACE]` 文本的解析尚未实现。默认同时启动 `astra-a` 和 `astra-b`，两个候选从同一 `dev` 提交创建独立分支/worktree，分别完成测试、提交和红队审查。

`select` 是必填异步评审回调，接收通过门禁的 `tuple[RaceCandidate, ...]`（包含结果和完整 Diff），返回获选候选的 `task_id`。评审标准由调用方提供，不以行数等指标自动判定质量。如果仅一条候选成功，仍由回调决定是否选择；全部失败则不合并。

合并只允许目标仓库检出 `dev`、工作区干净、`dev` 仍等于创建时的基线、候选提交未变化，并使用 `--ff-only`。成功后移除通过门禁候选的 worktree，保留分支；失败候选和失败证据保留。返回结果中的 worktree 路径此时可能已清理，提交 ID 仍可用于追溯。若 `dev` 在评审期间改变，则停止合并，要求重新验证。

### 验证范围

测试使用虚拟时钟、`unittest.mock`、真实临时 Git 仓库和本地 Python 子进程，覆盖限流、退避、动态降档/恢复、本地测试锁、停止、熔断、红队门禁与赛马合并。测试不调用真实模型服务，也不替代部署时的 CLI—LiteLLM—上游连通性验证。

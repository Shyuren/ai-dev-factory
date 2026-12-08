# ai-dev-factory

全 AI 自动化开发项目，要求 Python 3.10+。当前已完成第三阶段：配置、LiteLLM 网关配置、核心异步调度器、Telegram 远程交互、服务主入口及独立午间终审脚本。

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

`orchestrator/scheduler.py` 提供库接口，由 Telegram 服务入口或其他调用方使用，不在导入时运行任务。

```python
import asyncio
from orchestrator.config import Settings
from orchestrator.scheduler import Alert, Scheduler

async def on_alert(alert: Alert):
    # 自定义告警示例；主入口已经注入 Telegram 推送。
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

`await scheduler.stop(task_id)` 取消该任务的排队、退避、CLI、测试及赛马子任务。子进程先收到 TERM，默认 3 秒未退出则 KILL；POSIX 环境会处理整个进程组。停止保留工作区，不触发测试失败计数或破坏现场。Telegram 入口使用 `stop_current()` 停止当前任务并暂停取新任务；SIGINT/SIGTERM 由主入口处理。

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


## Telegram 服务（第三阶段）

先填写 `.env`，准备好目标仓库的 `dev` 分支、Git 提交身份和项目测试环境，然后从本项目根目录运行：

```bash
.venv/bin/python -m orchestrator.main \
  --test-command /absolute/path/to/target/.venv/bin/python -m pytest
```

`--test-command` 后的全部参数作为目标项目测试命令，必须放在最后。省略时使用运行服务的 Python 解释器执行 `-m pytest`。服务在同一 asyncio 事件循环内运行 Telegram polling 和调度队列；SIGINT/SIGTERM 会停止 polling、结束当前任务并回收进程，最后关闭 Telegram 客户端。不会再启动一个嵌套的事件循环。

所有 Update 先经过白名单过滤，各指令入口也会重复校验 `effective_user.id`。无用户身份或不在 `ALLOWED_USER_IDS` 的更新不产生响应或文件修改。白名单用户需要先在 Telegram 中主动联系机器人，机器人才能向其私聊推送。

| 输入 | 行为 |
| --- | --- |
| 普通文本 | 带本地时区时间戳、任务 ID 和用户 ID 追加到目标仓库 `INBOX.md`，再入队；返回等待队列长度，不计当前任务 |
| `同意` / `确认` | 放行当前等待确认的方案；确认只消费一次，重复确认不会创建新任务 |
| `/status` | 返回 `TASKS.md`、队列和暂停状态、各渠道活跃数/当前上限、最近三条提交 |
| `/pause` | 暂停取新任务，当前任务继续运行 |
| `/resume` | 恢复消费等待队列 |
| `/stop` | 停止当前任务的 CLI/测试/等待确认，回收子进程并保持暂停；保留后续队列及工作现场 |

默认消费者按 FIFO 逐项处理：推送执行方案 → 等待任一白名单用户确认 → 从 `dev` 创建独立 worktree → `astra-b` 实现及测试 → 提交后由 `sol` 红队审查 → 推送交付分支、提交和 `PREVIEW_URL`。待确认期间仍可收新消息和执行控制指令。不同实现策略可以通过 `Scheduler.serve(handler)` 注入；只允许一个消费者。

普通任务交付保留独立分支，当前入口不会自动把它合入 `dev`；需要调用上一阶段的合并接口或经过项目整合流程。机器人写入的 `INBOX.md` 是用户输入记录，不会被自动提交；工作区有未提交文件时应先妥善处理，避免违反调度器的合并门禁。午间终审仅处理已经位于 `dev` 上的提交。

队列、待确认回调和失败计数目前保存在进程内存中。`INBOX.md` 追加记录会保留，但服务重启不会自动重放历史消息，以免重复执行已交付需求；需要恢复的需求应重新入队。`[RACE]` 的双路框架仍由 `run_race(..., select=...)` 显式调用，当前默认消费者不解析该前缀。

`TelegramBot.send_milestone(text)` 可直接接收文本，也可接收 `Milestone` 或调度器的 `Alert`。结构化类型为方案待确认、单任务交付、三轮熔断告警和午间终审报告；消息按 Telegram 长度限制分片并发送到去重后的白名单用户，单个用户发送失败不会跳过其他用户。主入口直接把该方法注入 `scheduler.alert_callback`。

## 每日午间终审

可手动启动独立进程验证配置：

```bash
.venv/bin/python -m orchestrator.daily_review
```

配置 crontab 示例（由部署者添加，项目不会自行修改系统 crontab）：

```cron
# 使用支持 CRON_TZ 的 cron；否则将系统时区设为预期时区。
CRON_TZ=America/New_York
30 12 * * * cd /srv/ai-dev-factory && /srv/ai-dev-factory/.venv/bin/python -m orchestrator.daily_review >> /srv/ai-dev-factory/daily_review.log 2>&1
```

脚本读取本地仓库的 `main` / `dev` 快照，不执行远端 fetch 或 push。过去 24 小时内有尚未合入 `main` 的 `dev` 提交时，通过 LiteLLM `/chat/completions` 调用 `astra-a`，对照已提交的 `main:SPEC.md` 和 `dev:SPEC.md` 审查完整的 `main..dev` Diff。24 小时窗口用于判断是否有新活动，审查完整待合并差异是为了覆盖更早的未合入变更；不会静默截断大 Diff。

仅接受明确的 JSON 布尔 `approved=true` 和非空摘要。打回、模型调用失败、无效输出、缺失 SPEC、过大输入或分支分叉时不合并。通过后重新核对两条分支 SHA，要求主分支工作区干净，并将获批的 `dev` SHA 以 `--ff-only` 合入 `main`；无法快进时需先人工整合并重新验证。

若 `main` 已在某个 worktree 检出，则在该干净 worktree 中合并；否则创建临时 `main` worktree，完成后安全移除。不会切换正在开发的 `dev` 工作区，不使用强制清理。审查通过/打回、无新提交以及运行异常都会通过 Telegram Bot API 推送给白名单用户。通知失败会返回非零退出状态，并保留“合并是否已完成”的信息；不会因通知失败回滚已经完成的合并。

终审与常驻服务是独立进程，本地信号量不跨进程共享，网关仍需保持 `astra-a` 的并发上限。终审是模型架构与安全审查，不执行项目测试，`dev` 上的变更仍须先通过项目测试和红队门禁。

新增测试位于 `tests/test_bot.py` 和 `tests/test_daily_review.py`，所有 Telegram、LiteLLM、Git 和 CLI 外部调用都使用 Mock；仅在临时目录验证文档追加。全量测试仍包含上一阶段真实临时 Git 仓库和本地子进程测试。

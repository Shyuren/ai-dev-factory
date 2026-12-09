# ai-dev-factory

Python 3.10+ 的后台自动化开发服务。新的分工是：T3 Code 负责实时交互开发和人工 Supervised 审批；Telegram 只做白名单 INBOX 反馈收集、应急控制和单向里程碑播报；后台队列负责 worktree、实现、测试、Sol 红队、自动合入 `dev` 及每日终审。模型在远端运行，服务器负责 CLI、Git、测试和本机网关转发。

## 系统架构与模型分工

```mermaid
flowchart TD
    U[T3 Code 开发者] --> I[实时交互开发与 Supervised 审批]
    I --> G[本机 LiteLLM 网关]
    F[Telegram 白名单用户] --> B[Bot：独立 INBOX / 应急指令]
    B -->|默认立即入队| Q[FIFO 后台任务队列]
    Q --> S[调度器：并发 / 错峰 / 退避]
    S --> W[独立 worktree + codex exec]
    W --> G
    G --> C[astra-b：普通实现 / 双路赛马 / 单次 Diff 裁判]
    G --> R[sol：独立红队]
    W --> T[本地测试与红队门禁]
    T --> D[快进合入 dev / 分叉保留]
    D --> N[Telegram 单向播报]
    CR[上海时间 12:30 / 16:30 / 21:30] --> DR[main..dev 完整 Diff + SPEC]
    D --> DR
    DR --> A[astra-a：直连架构与安全终审]
    A -->|不可用或冷却，同级回退 astra-b| G
    DR --> M[明确批准并复核 SHA 后快进合入 main]
    M --> N
```

| 路由 | 默认并发 | 职责 |
| --- | --- | --- |
| `astra-a` | 1 | 架构与安全终审；10:00–24:00 不固定可用，默认直连，不承担实时交互或 Telegram 赛马 |
| `astra-b` | 2 | 默认核心实现与修复；全天赛马的两个候选共享该渠道 |
| `sol` | 3 | 提交后的独立红队审查；禁止用作核心任务自动降级路由 |

防 429 分两层：

- 调度器为三个渠道分别建立信号量，同渠道相邻派发至少间隔 5 秒。`astra-b` / `sol` 遇到日志中的 429 / `RateLimitError` 或接口限流，仍在原渠道重试，依次等待 `10 / 30 / 90` 秒，各加 `0–10%` 抖动，最多四次尝试；退避期间释放并发名额。
- `astra-a` 只对 429、超时、5xx、连接错误进行最多两次重试：`20 / 60` 秒加 `0–10%` 抖动，总计最多三次尝试。耗尽后进入 `ASTRA_A_COOLDOWN_SECONDS` 冷却（默认 1800 秒）。冷却期间不发送请求，也不在冷却到期后自动探活；仅有真实任务时才会再次调用。401/403 访问拒绝立即冷却且不重试，终审可回退到 Astra-B；其他参数/配置错误直接报错。审查打回和无效 JSON 不触发同级回退。
- `astra-b` 触发 429 且配置并发大于 1 时临时降为 1。已有任务继续完成；连续 600 秒无渠道错误后恢复，新的错误会重置计时。
- 网关 YAML 的并发上限保持 `1 / 2 / 3`，Router 和底层 LiteLLM 的 `num_retries` 均为 `0`，移除旧的 429 retry_policy，所有 fallback 列表为空；Codex provider 的请求/流重试也设为 `0`。重试预算由应用管理，避免多层重试相乘。网关后台健康检查关闭，禁止添加针对 Astra-A 的定时测试请求。
- `.env` 中的并发值不会改写 YAML。修改上限时协调两处配置；Astra-B/Sol 的本地信号量不跨进程共享，仍需保留网关限制。Astra-A 的失败周期通过 Linux 文件锁跨进程串行化，冷却时间戳原子写入 `INBOX_FILE_PATH` 所在目录的 `astra-a-cooldown.json`，cron 和主服务必须使用相同状态目录与账户；重启不会清除冷却。损坏的状态文件会阻止请求，需人工检查，不能直接当作冷却结束。

## 仓库结构

```text
ai-dev-factory/
├── .env.example                 # 环境变量模板；真实 .env 不进 Git
├── requirements.txt
├── orchestrator/
│   ├── config.py                # pydantic-settings 配置校验
│   ├── astra_policy.py          # Astra-A 共享冷却与跨进程请求周期锁
│   ├── scheduler.py             # 队列、CLI、worktree、赛马、熔断
│   ├── bot.py                   # 白名单、控制指令、结构化通知
│   ├── main.py                  # 单事件循环主入口
│   ├── daily_review.py          # 独立终审进程
│   └── litellm_config.yaml
├── templates/                   # AGENTS / SPEC / TASKS / INBOX / MAINTENANCE
├── deploy/
│   ├── install.sh
│   ├── litellm.service
│   ├── ai-factory.service
│   └── crontab.example
└── tests/                       # 配置、调度、Bot、终审、安装器测试
```

## 从 git clone 到首次需求验证

下面以 Debian/Ubuntu、systemd、应用目录 `/srv/ai-dev-factory`、独立服务用户 `ai-factory` 为例。两个服务模板使用这些固定值；换目录或用户名时必须同步修改服务文件、cron 和配置中的路径。命令里的仓库 URL、邮箱和目标项目路径需要替换为实际值。

### 1. 准备服务账户与系统依赖

准备 Python 3.10+、Git、curl、cron、`flock`（util-linux）、Node.js/npm。Node.js 应使用仍受支持的 LTS；系统软件源版本过旧时先升级。Codex CLI 需要单独安装，不属于 Python requirements。

```bash
sudo apt-get update
sudo apt-get install -y git python3 python3-venv python3-pip curl cron util-linux nodejs npm
python3 --version
node --version

# 用户已存在时跳过创建，不要重复修改现有账户。
sudo useradd --system --user-group --create-home \
  --home-dir /var/lib/ai-factory --shell /usr/sbin/nologin ai-factory
sudo install -d -o ai-factory -g ai-factory /srv/ai-dev-factory
sudo -u ai-factory -H git clone \
  https://github.com/YOUR_GITHUB_USER/ai-dev-factory.git /srv/ai-dev-factory
```

私有仓库需先为该服务账户配置访问凭据，不要把 Token 嵌入 clone URL 或服务文件。目标仓库、worktree 目录和项目运行环境也应由该账户拥有。

### 2. 一键初始化 Python 环境并安装 CLI

```bash
sudo -u ai-factory -H bash /srv/ai-dev-factory/deploy/install.sh
sudo -u ai-factory -H npm install --global \
  --prefix /var/lib/ai-factory/.local @openai/codex
sudo -u ai-factory -H /var/lib/ai-factory/.local/bin/codex exec --help
```

安装脚本检查解释器版本，创建或复用 `.venv`，在同一次 pip 解析中安装 `requirements.txt` 与 `litellm[proxy]`，再执行 `pip check`。`.env` 仅在不存在时从模板复制；已有内容原样保留，权限设为 `600`。脚本不启动服务、不修改系统账户或 cron，也不会自动提交文件。

需要指定解释器时使用 `PYTHON_BIN`，例如 `sudo -u ai-factory -H env PYTHON_BIN=/usr/bin/python3.11 bash /srv/ai-dev-factory/deploy/install.sh`。已有虚拟环境版本过旧时，先停止服务并移走旧 `.venv`，再重新初始化。

### 3. 填写 .env

```bash
sudo -u ai-factory nano /srv/ai-dev-factory/.env
```

必须填写：

- `TELEGRAM_BOT_TOKEN`：从 BotFather 获取。
- `ALLOWED_USER_IDS`：获准用户的 Telegram 数字 ID，推荐逗号分隔，如 `123456789,987654321`；不是用户名或群聊 ID。
- `ASTRA_A_KEY`、`ASTRA_B_KEY`、`SOL_KEY`：三个上游渠道密钥。
- `ASTRA_A_MODEL` / `ASTRA_A_API_BASE`、`ASTRA_B_MODEL` / `ASTRA_B_API_BASE`、`SOL_MODEL` / `SOL_API_BASE`：真实供应商模型标识及 API 地址，不能保留模板中的占位值。OpenAI 兼容上游模型标识一般采用 `openai/<真实模型名>`。
- `TARGET_REPO_PATH=/srv/target-repo` 和 `WORKTREE_BASE_PATH=/srv/ai-dev-factory/worktrees`：建议使用绝对路径。
- `INBOX_FILE_PATH=/var/lib/ai-factory/state/INBOX.md`：必须位于目标仓库之外。Bot 自动创建父目录，不再改写目标仓库中的 INBOX；该目录也保存 Astra-A 冷却记录。
- `AUTO_ENQUEUE_INBOX=true`：白名单非指令消息写入成功后立即入队；设为 `false` 时只收集，回复明确标注未入队。
- `AUTO_MERGE_TO_DEV=true`：普通任务通过测试及明确红队批准后尝试快进合入 `dev` 并清理 worktree；设为 `false` 时只交付独立分支。
- `ASTRA_A_COOLDOWN_SECONDS=1800`：必须是正整数，三次可重试失败后的冷却秒数。
- `DAILY_REVIEW_FALLBACK_TO_ASTRA_B=true`：允许终审在 Astra-A 耗尽重试或仍在冷却时，经本地网关交由 Astra-B 完成；永不回退到 Sol。
- `LITELLM_BASE_URL=http://127.0.0.1:4000/v1`：与网关监听地址一致。
- `LITELLM_API_KEY`：本地网关专用密钥，生产环境必须将示例 `sk-local-factory` 替换为独立随机密钥。网关 `master_key`、CLI 的 `OPENAI_API_KEY`、赛马裁判及终审回退到 Astra-B 的鉴权使用同一值；CLI 环境会移除上游密钥。终审直连 Astra-A 时单独使用 `ASTRA_A_KEY`，不会把它发给本地网关。
- `CODEX_WIRE_API=chat`：CLI 的 wire API，严格只接受 `chat` 或 `responses`；根据安装的 Codex 版本及网关支持的协议选择。
- `PREVIEW_URL`：交付通知展示的预览链接；无预览部署时可留空。系统不会自动部署预览站点。

4 核 12 GB 服务器默认使用 `LOCAL_TEST_CONCURRENCY=2`，小内存服务器可覆盖为 `1`。渠道默认并发为 `ASTRA_A_CONCURRENCY=1`、`ASTRA_B_CONCURRENCY=2`、`SOL_CONCURRENCY=3`。

`.env` 同时供 pydantic-settings 和 systemd `EnvironmentFile` 使用：采用一行一个 `KEY=value`，不加 `export`，不使用 `$HOME`、`${VAR}`、`~` 或 shell 命令替换；复杂值用引号包裹。环境变量优先于 `.env`，相对路径以进程工作目录为准。不要 `source .env`，也不要把配置值写入命令行参数。

首次部署或升级先准备独立状态目录，保持主服务和 cron 的服务账户可写：

```bash
sudo install -d -m 700 -o ai-factory -g ai-factory /var/lib/ai-factory/state
```

已有目标仓库根目录中的 INBOX 是历史资料；迁移前暂停服务，备份并将需要保留的记录追加到新路径，再按项目流程提交/整理旧文件。程序不会删除或自动搬运旧 INBOX。

下面的检查只验证应用字段，不输出密钥；上游模型名和连通性需要后续验证：

```bash
sudo -u ai-factory -H /srv/ai-dev-factory/.venv/bin/python -c \
  'from orchestrator.config import Settings; Settings(_env_file="/srv/ai-dev-factory/.env"); print("configuration OK")'
```

### 4. 准备目标仓库与测试环境

目标仓库需要已提交的 `main` 和 `dev` 分支、有效的 `SPEC.md`、测试，以及 Git 提交身份。以下以已有 Python 项目的 `main` 为起点：

```bash
sudo install -d -o ai-factory -g ai-factory /srv/target-repo
sudo -u ai-factory -H git clone YOUR_TARGET_REPOSITORY_URL /srv/target-repo
sudo -u ai-factory -H git -C /srv/target-repo config user.name 'AI Factory'
sudo -u ai-factory -H git -C /srv/target-repo config user.email 'YOUR_COMMIT_EMAIL'
sudo -u ai-factory -H cp --no-clobber /srv/ai-dev-factory/templates/*.md /srv/target-repo/
```

按项目实际情况完善模板，尤其是需求、验收条件和测试命令。检查 Diff 后把这些文档提交到 `main`，再创建 `dev`；已有分支或文件应保留并合并所需约定，不要覆盖历史。仓库默认分支不是 `main` 时，先按项目约定准备 `main`。

```bash
# 新项目尚无 dev 时，在已经提交文档的 main 上执行：
sudo -u ai-factory -H git -C /srv/target-repo switch -c dev
# 已有 dev 则使用：git -C /srv/target-repo switch dev

# Python 项目测试环境示例；其他技术栈使用自己的安装和测试命令。
sudo -u ai-factory -H python3 -m venv /var/lib/ai-factory/target-venv
sudo -u ai-factory -H /var/lib/ai-factory/target-venv/bin/python -m pip install \
  -r /srv/target-repo/requirements.txt pytest
sudo -u ai-factory -H sh -c \
  'cd /srv/target-repo && /var/lib/ai-factory/target-venv/bin/python -m pytest'
```

确认基线测试通过后再交给自动化。worktree 不会复制目标仓库的虚拟环境；测试命令必须能在每个独立 worktree 中运行。

### 5. 安装并启用 systemd 服务

```bash
sudo install -m 644 /srv/ai-dev-factory/deploy/litellm.service \
  /srv/ai-dev-factory/deploy/ai-factory.service /etc/systemd/system/
sudo systemctl daemon-reload
```

主服务默认用应用解释器执行 `python -m pytest`。目标项目有独立环境时，使用 `sudo systemctl edit ai-factory.service` 写入以下 override；第一条空的 `ExecStart=` 用于清除原命令：

```ini
[Service]
ExecStart=
ExecStart=/srv/ai-dev-factory/.venv/bin/python -m orchestrator.main --test-command /var/lib/ai-factory/target-venv/bin/python -m pytest
```

然后启动：

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now litellm.service
curl --fail --silent --show-error http://127.0.0.1:4000/health/liveliness
sudo systemctl enable --now ai-factory.service
sudo systemctl status litellm.service ai-factory.service --no-pager
sudo journalctl -u litellm.service -u ai-factory.service -n 100 --no-pager
```

网关只监听 `127.0.0.1:4000`，网关已启用 `LITELLM_API_KEY` 鉴权，仍建议保持仅本机可访问。健康检查只验证代理存活；CLI 默认选择 `chat`，可通过 `CODEX_WIRE_API=responses` 切换，终审使用 Chat Completions 和 JSON Schema 输出，安装的 CLI、网关及上游必须支持所选接口。

模板采用单个 LiteLLM worker、`Restart=always`、`RestartSec=5` 和开机启用。主服务通过 `Wants`/`After` 排在网关后启动，但启动顺序不代表上游已就绪。首次部署先确认网关健康，配置有误时查看日志修复，避免一直重启。

systemd 使用自己的 PATH，模板已包含 Codex 的安装目录。SIGINT/SIGTERM 会触发应用退出和 CLI 回收；45 秒后仍未结束时 systemd 清理整个服务 cgroup。进程意外退出可以自动重启，进程内部无响应并不等于退出，当前没有 watchdog 心跳。

### 6. 配置 T3 Code 连接本机 LiteLLM

T3 Code 的 Codex provider 在服务端启动 Codex CLI。把 T3 Code 服务端与 LiteLLM 部署在同一主机，在服务端的私有环境配置中设置以下两项（这是配置示例，不是 shell 命令；替换密钥占位符）：

```dotenv
OPENAI_BASE_URL=http://127.0.0.1:4000/v1
OPENAI_API_KEY=<LITELLM_API_KEY>
```

这里使用本地网关密钥。环境必须传到 T3 Code 启动的 Codex 进程；浏览器中的环境变量不生效。用 systemd 运行时，在 T3 Code 服务的私有 `EnvironmentFile` 中配置，权限设为 `600`，修改后重启该服务。容器中的 `127.0.0.1` 指向容器本身，需要确保服务端与网关共享本机网络或配置可达的私有地址。

在 T3 Code 服务账户所用的 Codex `config.toml` 中显式选择本地 provider，避免已有 ChatGPT 登录或默认 provider 覆盖路由。合并下面配置，不要覆盖已有文件中的其他设置：

```toml
model = "astra-b"
model_provider = "factory"

[model_providers.factory]
name = "Local LiteLLM"
base_url = "http://127.0.0.1:4000/v1"
env_key = "OPENAI_API_KEY"
wire_api = "responses"
request_max_retries = 0
stream_max_retries = 0
```

T3 Code 使用 Codex app-server，当前官方 Codex provider 配置使用 `responses` 协议；部署前确认本机 LiteLLM 与上游支持 Responses 转换及流式工具调用。后台的 `CODEX_WIRE_API` 是单独的 CLI 配置，按已安装版本设置，不能以 Chat Completions 裁判成功代替交互协议验证。

在 T3 Code 的 **Settings → Providers** 中启用服务端的 Codex CLI 实例，必要时指定 Binary path 与对应的 Codex 配置目录；在模型选择器中选择或添加自定义模型 ID `astra-b` 并设为新线程默认值。在 **Settings → Threads → New threads → Permissions** 中选择 **Supervised**，并检查当前线程的 Permissions 也为 **Supervised**。该模式会对需要批准的命令和文件修改发起审批，部分只读操作可以直接进行。

创建一条小型开发需求，核对线程使用 `astra-b`、网关收到该路由，并在 T3 Code 内完成审批、查看 Diff 和测试结果。实时开发使用独立 worktree，变更经项目测试与红队流程后再整合到 `dev`；T3 Code 不会自动把会话送入本仓库的后台队列。Telegram 的自动队列无需 T3 Code 审批，也不再有方案确认步骤。

对接参考官方文档：

```text
https://github.com/pingdotgg/t3code/blob/main/docs/user/providers-codex.md
https://github.com/pingdotgg/t3code/blob/main/docs/user/permission-modes.md
https://developers.openai.com/codex/config-reference/
```

### 7. 在 Telegram 验证 INBOX 与应急控制

1. 使用白名单中的账号打开机器人并先发送 `/start` 建立私聊；当前没有 `/start` 业务回复，随后发送 `/status` 检查状态。
2. 确认能看到 `TASKS.md`、渠道活跃数和最近三条提交。非白名单账号发送消息应无回复、无入队。
3. 发送任意非指令文本，例如“补充输入边界校验”。Bot 立即生成 `inbox-YYYYMMDD-HHMMSS-<随机串>`，追加到 `INBOX_FILE_PATH`，并在 `AUTO_ENQUEUE_INBOX=true` 时自动入队；回复包含 task_id、模式和当前排队数。`INBOX_FILE_PATH` 位于目标仓库之外，目标仓库工作区保持原状。
4. 发送 `[RACE] 你的需求`（前缀不区分大小写）可固定启动两个 `astra-b` 候选；通过测试和 `sol` 红队后，由 `astra-b` 经本地网关单次 JSON Schema Diff 裁判并尝试快进合入 `dev`。
5. 用 `/pause`、`/resume` 和 `/stop` 做应急干预。后台交付通过后会单向播报；3 轮熔断、合并失败和终审结果也会推送。

Telegram 不再等待“同意/确认”状态；`同意`、`确认` 等文字和其他反馈一样会作为新的 INBOX 条目。设置 `AUTO_ENQUEUE_INBOX=false` 时仍会写入独立收件箱，但只收集、不自动入队。

`AUTO_MERGE_TO_DEV` 控制普通任务，显式 `[RACE]` 请求包含胜出者合入 `dev`。裁判只接收通过测试和红队的候选 Diff，使用一次 Chat Completions JSON Schema 调用；若只有一个候选通过则评判该候选，全部失败则不调用裁判。无效输出或调用失败保留候选、不合并。赛马仍受 Astra-B 的 5 秒错峰和并发/动态降档约束。普通合并和赛马合并均保留分支历史，不覆盖变化后的 `dev`，不自动 push 远端；需重新验证后再处理合并失败的候选。

## 上海时间每日三个终审窗口

参考 `deploy/crontab.example`，使用 `sudo crontab -u ai-factory -e` 将其中配置合并到服务用户的 crontab，保留已有任务。示例是用户级 crontab，不带用户名字段，采用 `flock` 防止重叠执行，日志写到 `/srv/ai-dev-factory/daily_review.log`。

确认 cron 服务已启动，例如 Debian/Ubuntu 使用 `sudo systemctl enable --now cron`。示例使用 `CRON_TZ=Asia/Shanghai` 和 `30 12,16,21 * * *`，在每天 12:30、16:30、21:30 检查未合并提交；`CRON_TZ` 需要 cron 实现支持。不支持时按系统/cron 守护进程时区调度，应核对 `timedatectl` 和服务器时区。仅给命令设置 `TZ` 并不会改变不支持 `CRON_TZ` 的 cron 调度时间。

手动执行也会在获批后合并，请在准备好验收条件后运行：

```bash
sudo -u ai-factory -H sh -c \
  'cd /srv/ai-dev-factory && .venv/bin/python -m orchestrator.daily_review'
```

脚本只读取本地 `main` / `dev`，不自动 fetch/push。每个窗口先检查全部 `main..dev` 未合并提交（不再限定过去 24 小时，避免停机漏审）。没有未合并提交时只写日志，不访问模型、不推送 Telegram；三个窗口不是渠道探活。

有待审提交时，用 `httpx` 直接请求 `ASTRA_A_API_BASE` + `/v1/chat/completions`，鉴权用 `ASTRA_A_KEY`，模型名取 `ASTRA_A_MODEL`（去除 LiteLLM 的 `openai/` 前缀）。API base 可配置为服务根地址、`/v1` 或完整 Chat Completions 地址；无需在终审直连请求中使用代理路由名。请求包含完整 Diff 与两条分支已提交的 SPEC。

直连请求遵守共享的 `20 / 60` 秒重试与 30 分钟冷却策略。Astra-A 不可用且配置允许时，本次终审回退到同级 Astra-B，地址为本地网关、鉴权为 `LITELLM_API_KEY`、模型为 `astra-b`。回退结果在报告中明确标注；绝不把审查拒绝或无效输出当作不可用并换模型求批准。

仅接受明确的布尔 `approved=true` 和非空摘要。通过后复核两个 SHA、要求 `main` 工作区干净并以 `--ff-only` 合入获批快照；分支变化、分叉、无效输出、缺失 SPEC 或超大输入都会停止合并。`main` 未检出时使用临时 worktree，不切换正在开发的 `dev` 工作区。

实际审查通过合并、打回和异常失败才推送 Telegram，无新提交静默跳过；通知失败不回滚已完成的合并，错误中保留合并状态。终审不会执行项目测试，`dev` 变更仍须事先通过测试和红队门禁。应定期轮转终审日志，避免长期追加占满磁盘；服务日志由 journald 管理。

## 小内存服务器：1.5 核 / 4 GB

保持 `LOCAL_TEST_CONCURRENCY=1`，不要在测试命令中另开大量并行 worker。这个锁仅控制 `run_tests()` 启动的本地测试，不限制红队远程审查、CLI 自行执行的命令、cron 或其他进程。红队远程思考及 429 退避不会占用测试名额；红队需要受控本地测试时应调用 `run_tests()`。必要时将 `ASTRA_B_CONCURRENCY` 和 `SOL_CONCURRENCY` 都降至 1，并同步调整网关 YAML，再重启两个服务。

先用 `free -h`、`swapon --show` 和 `df -h /` 检查内存、已有 Swap 与磁盘空间。没有 Swap 时，可在支持普通 swapfile 的文件系统（如 ext4）上配置 2 GiB；Btrfs 等文件系统应使用对应发行版的配置方法。下列命令只在 `/swapfile` 不存在时创建，不覆盖现有文件：

```bash
sudo test ! -e /swapfile && \
  sudo dd if=/dev/zero of=/swapfile bs=1M count=2048 conv=excl status=progress && \
  sudo chmod 600 /swapfile && \
  sudo mkswap /swapfile && \
  sudo swapon /swapfile
swapon --show
free -h
```

确认启用成功后，用 `sudoedit /etc/fstab` 添加一次以下条目，避免重复追加：

```fstab
/swapfile none swap sw 0 0
```

Swap 用来缓冲内存峰值，不能替代物理内存或提高测试速度。安装器不会自动修改 Swap、内核参数或系统内存限制。

## 运行约定与接口

- `Settings()` 显式读取当前工作目录 `.env`，支持 `_env_file=` 指定路径；导入模块无启动副作用。白名单为空时没有任何获准用户，无效配置加载即报错。
- `Scheduler.enqueue(QueuedTask(...))` / `serve(handler)` 提供单消费者 FIFO 队列。`pause()` 不打断当前任务，`stop_current()` 停止当前任务并暂停。
- `run_task(worktree, prompt, test_command)` 要求干净且归本管理器所有的 worktree。连续三次测试失败将保存补丁/日志，执行 `git reset --mixed HEAD` 和 `git checkout -- .`，回调告警并熔断；未跟踪文件保留，不执行 `git clean`。
- 默认红队使用独立 `sol` CLI 和结构化批准结果；退出码 0 不代表批准，审查后修改了候选内容也不能交付。`red_team_hook` 可替换审查器，在 `sol` 渠道调度内执行，不占本地测试锁；需要本地测试时可调用 `run_tests()`，不要重复获取 `sol` 渠道锁。
- `run_race(task_id, prompt, test_command, select)` 默认用 `("astra-b", "astra-b")` 运行两个独立候选；Telegram `[RACE]` 已接入，并固定两个 B 渠道。通过测试和红队门禁后由单次结构化 Diff 裁判选择候选，尝试安全快进合并。
- `send_milestone()` 接收文本、`Milestone` 或 `Alert`，支持单任务交付、三轮熔断告警和终审报告。消息分片、去重后仅向白名单推送。

当前的任务队列和熔断计数存于内存；systemd 重启不会恢复执行状态，也不会自动重放 `INBOX.md`。重启后先查看 `/status`、INBOX 与 worktree，确认未完成需求再重新入队，避免重复执行。失败现场和历史分支不会被自动覆盖或删除。

## 验证、维护与安全交付

```bash
cd /srv/ai-dev-factory
.venv/bin/python -m pytest -q
.venv/bin/python -m pip check
bash -n deploy/install.sh
# 在具备 systemd 且已安装依赖的服务器上检查 unit：
systemd-analyze verify deploy/litellm.service deploy/ai-factory.service
```

测试使用 Mock 网络、可控时钟、临时文件和临时 Git 仓库/本地子进程，不调用真实 Telegram 或模型服务。安装器测试使用模拟解释器，不安装系统服务。部署时仍需完成前述真实网关与 Telegram 验证。

升级到本次生产配置时，在已有 `.env` 中补齐 `INBOX_FILE_PATH`、`AUTO_ENQUEUE_INBOX`、`AUTO_MERGE_TO_DEV`、`ASTRA_A_COOLDOWN_SECONDS`、`DAILY_REVIEW_FALLBACK_TO_ASTRA_B`、`ASTRA_A_API_BASE` / `ASTRA_A_MODEL`、`LITELLM_API_KEY` 和 `CODEX_WIRE_API`，确认独立状态目录可写并更新 cron 的时区及三个时间窗口，按服务器资源设置 `LOCAL_TEST_CONCURRENCY=2`；安装器不会覆盖已有 `.env`。Python 的默认网关 Key 不会自动导出给 LiteLLM 进程。

修改 `.env` 后执行 `sudo systemctl restart litellm.service ai-factory.service`，让 systemd 重新读取环境。升级应用前先暂停任务、查看状态并停止主服务；检查 INBOX 中未完成的需求和 worktree 后再更新依赖、运行测试、启动服务。

`.gitignore` 忽略 `.env`、日志、`.venv/`、`worktrees/` 和测试缓存；这些规则不能阻止 `git add -f`。提交前检查：

```bash
git status --short
git ls-files
git ls-files -- .env '*.log' '.venv/*' 'worktrees/*'
git diff --cached --check
```

真实密钥只放在未跟踪的 `.env` 中，权限应为 `600`；不要打印配置、提交服务账户凭据或在 Git 远端 URL 中嵌入 Token。测试中的 `*-test-secret`、`test-*-key` 和模拟 Bot Token 是固定假数据。若曾误提交真实凭据，删除文件不能撤销泄漏，应先轮换凭据并处理历史。

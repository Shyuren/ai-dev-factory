#!/usr/bin/env bash
# Run as the account that will own the application, not via a root pip install.
set -euo pipefail
umask 077

PROJECT_ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)"
PYTHON_BIN="${PYTHON_BIN:-python3}"
VENV_PATH="$PROJECT_ROOT/.venv"
ENV_PATH="$PROJECT_ROOT/.env"

fail() {
    printf '错误：%s\n' "$*" >&2
    exit 1
}

[[ "$(uname -s)" == "Linux" ]] || fail '此脚本用于 Linux 服务器。'
command -v "$PYTHON_BIN" >/dev/null 2>&1 || fail "找不到 $PYTHON_BIN；请先安装 Python 3.10+。"
command -v git >/dev/null 2>&1 || fail '请先安装 Git。'
"$PYTHON_BIN" -c 'import sys; sys.exit(0 if sys.version_info >= (3, 10) else 1)' \
    || fail '需要 Python 3.10+；可用 PYTHON_BIN=/path/to/python3 指定解释器。'
[[ -f "$PROJECT_ROOT/requirements.txt" && -f "$PROJECT_ROOT/.env.example" ]] \
    || fail '项目缺少 requirements.txt 或 .env.example。'
[[ ! -L "$ENV_PATH" ]] || fail '.env 是符号链接，请先确认其位置并改用项目内普通文件。'
[[ ! -e "$ENV_PATH" || -f "$ENV_PATH" ]] || fail '.env 必须是普通文件。'

printf '项目目录：%s\n' "$PROJECT_ROOT"
"$PYTHON_BIN" --version
if [[ ! -e "$VENV_PATH" ]]; then
    "$PYTHON_BIN" -m venv "$VENV_PATH" \
        || fail '无法创建虚拟环境；Debian/Ubuntu 可先安装匹配版本的 python3-venv。'
fi
[[ -x "$VENV_PATH/bin/python" ]] || fail '.venv 不完整，请检查或移走旧环境后重试。'
"$VENV_PATH/bin/python" -c 'import sys; sys.exit(0 if sys.version_info >= (3, 10) else 1)' \
    || fail '现有 .venv 的 Python 低于 3.10，请用新解释器重新创建。'

# 同一次解析应用与网关依赖，避免分两次安装互相覆盖约束。
"$VENV_PATH/bin/python" -m pip install -r "$PROJECT_ROOT/requirements.txt" 'litellm[proxy]'
"$VENV_PATH/bin/python" -m pip check

if [[ ! -e "$ENV_PATH" ]]; then
    cp -- "$PROJECT_ROOT/.env.example" "$ENV_PATH"
    printf '已创建 .env，请填写真实配置。\n'
else
    printf '保留已有 .env，未覆盖任何配置。\n'
fi
chmod 600 "$ENV_PATH"

cat <<EOF_MESSAGE

初始化完成。下一步：
1. 编辑 "$ENV_PATH"，填写 Telegram Token、白名单、各渠道密钥、模型名和上游地址。
   TARGET_REPO_PATH 和 WORKTREE_BASE_PATH 建议使用绝对路径。
2. 为服务用户安装 codex CLI，准备目标仓库的 main/dev、SPEC.md 和测试环境。
3. 服务模板默认 User/Group=ai-factory、目录=/srv/ai-dev-factory。
   当前目录为 "$PROJECT_ROOT"；若与默认值不同，请先修改两个 .service 文件。
   在 ai-factory.service 中配置目标项目的实际测试命令，具体见 README.md。
4. 配置完成后执行（需要管理员权限）：
EOF_MESSAGE
printf 'sudo install -m 644 %q %q /etc/systemd/system/\n' \
    "$PROJECT_ROOT/deploy/litellm.service" "$PROJECT_ROOT/deploy/ai-factory.service"
cat <<'EOF_MESSAGE'
sudo systemctl daemon-reload
sudo systemctl enable --now litellm.service
# 网关就绪后再启用主服务：
curl --fail --silent --show-error http://127.0.0.1:4000/health/liveliness
sudo systemctl enable --now ai-factory.service
sudo systemctl status litellm.service ai-factory.service --no-pager

安装器不会创建系统账户、修改 systemd/crontab、开启 Swap 或发起模型请求。
请按 README.md 完成服务账户、网关连通性和 Telegram 首个需求验证。
EOF_MESSAGE

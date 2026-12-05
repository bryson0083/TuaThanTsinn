#!/usr/bin/env bash
# =============================================================
# TuaThanTsinn Prefect 一鍵啟動腳本
#   1. 啟用虛擬環境 (.venv)
#   2. 背景啟動 Prefect 服務（已在執行則略過）
#   3. 等服務就緒後部署所有排程 (simple_deploy.py)
#
# 用法：./start_prefect.sh
# 停止服務：./start_prefect.sh stop
# =============================================================
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SERVICE_DIR="$PROJECT_DIR/src/TuaThanTsinn/prefect_service"
ENV_FILE="$PROJECT_DIR/src/TuaThanTsinn/proj_util_pkg/config/.env"
LOG_FILE="$SERVICE_DIR/server.log"
PID_FILE="$SERVICE_DIR/server.pid"
WAIT_SECONDS=90

# 從 .env 讀取設定值（去除引號與空白）
read_env() {
    [[ -f "$ENV_FILE" ]] || return 0
    grep -E "^[[:space:]]*$1[[:space:]]*=" "$ENV_FILE" | tail -n1 \
        | sed -E "s/^[^=]*=[[:space:]]*//; s/^[\"']//; s/[\"'][[:space:]]*$//"
}

API_URL="$(read_env PREFECT_API_URL)"
API_URL="${API_URL:-http://127.0.0.1:4200/api}"
AUTH_STRING="$(read_env PREFECT_API_AUTH_STRING)"

# 檢查 Prefect 服務是否已就緒
server_ready() {
    local args=(-s -o /dev/null -w "%{http_code}" --max-time 3)
    [[ -n "$AUTH_STRING" ]] && args+=(-u "$AUTH_STRING")
    [[ "$(curl "${args[@]}" "$API_URL/health" || true)" == "200" ]]
}

# ---------- stop 子命令 ----------
if [[ "${1:-}" == "stop" ]]; then
    if [[ -f "$PID_FILE" ]] && kill -0 "$(cat "$PID_FILE")" 2>/dev/null; then
        kill "$(cat "$PID_FILE")"
        rm -f "$PID_FILE"
        echo "⏹️  已停止 Prefect 服務"
    else
        echo "⚠️  找不到由本腳本啟動的 Prefect 服務程序"
    fi
    exit 0
fi

# ---------- 1. 啟用虛擬環境 ----------
echo "📝 步驟 1: 啟用虛擬環境"
if [[ ! -f "$PROJECT_DIR/.venv/bin/activate" ]]; then
    echo "❌ 找不到 .venv，請先執行 uv sync"
    exit 1
fi
# shellcheck disable=SC1091
source "$PROJECT_DIR/.venv/bin/activate"
echo "✅ 已啟用：$(python --version) @ $VIRTUAL_ENV"

# ---------- 2. 啟動 Prefect 服務 ----------
echo ""
echo "📝 步驟 2: 啟動 Prefect 服務"
cd "$SERVICE_DIR"   # start_server.py 以目前目錄下的 data/ 作為 PREFECT_HOME

if server_ready; then
    echo "✅ Prefect 服務已在執行中（$API_URL），略過啟動"
else
    nohup python start_server.py > "$LOG_FILE" 2>&1 &
    echo $! > "$PID_FILE"
    echo "🚀 已於背景啟動（PID $(cat "$PID_FILE")），日誌：$LOG_FILE"

    echo -n "⏳ 等待服務就緒"
    for ((i = 0; i < WAIT_SECONDS; i++)); do
        if server_ready; then
            echo ""
            echo "✅ Prefect 服務已就緒"
            break
        fi
        if ! kill -0 "$(cat "$PID_FILE")" 2>/dev/null; then
            echo ""
            echo "❌ Prefect 服務啟動失敗，最後日誌："
            tail -n 30 "$LOG_FILE"
            exit 1
        fi
        echo -n "."
        sleep 1
    done
    if ! server_ready; then
        echo ""
        echo "❌ 等待 ${WAIT_SECONDS} 秒仍未就緒，請檢查 $LOG_FILE"
        exit 1
    fi
fi

# ---------- 3. 部署排程 ----------
echo ""
echo "📝 步驟 3: 部署 Prefect 排程"
python simple_deploy.py

echo ""
echo "🌐 Web UI：${API_URL%/api}"
echo "⏹️  停止服務：$PROJECT_DIR/start_prefect.sh stop"

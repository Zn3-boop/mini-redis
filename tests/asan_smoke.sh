#!/usr/bin/env bash
# ASan 冒烟：用 AddressSanitizer 构建跑一轮协议 / 过期 / 扩容负载，确认无内存错误。
#
# 用途：把「argv 池迁移期 heap-use-after-free 已由 ASan 定位并修复」这条结论
#       变成可复跑的事实（原先只记录在未入库的 docs/ 里）。
#
# 用法：make test-asan        （会自动先做 ASan 构建）
#       bash tests/asan_smoke.sh [port]
# 判定：stderr 中出现 AddressSanitizer 报告即失败（非零退出）。
set -u

PORT="${1:-7788}"
BIN="./mini-redis"
LOG=$(mktemp)
ASAN_OPTIONS="${ASAN_OPTIONS:-detect_leaks=0:halt_on_error=1:abort_on_error=1}"
export ASAN_OPTIONS

echo "== ASan 冒烟环境 =="
gcc --version | head -1
echo "ASAN_OPTIONS=$ASAN_OPTIONS"
echo

if ! command -v redis-cli >/dev/null 2>&1; then
    echo "SKIP: 未安装 redis-cli（需要 redis-tools），无法施加负载"
    exit 0
fi

"$BIN" "$PORT" 2>"$LOG" &
SRV=$!
trap 'kill $SRV 2>/dev/null' EXIT

for _ in $(seq 1 50); do
    if redis-cli -p "$PORT" PING >/dev/null 2>&1; then break; fi
    sleep 0.1
done

echo "== 负载 1/3：单 key 读写 + 过期链路 =="
redis-cli -p "$PORT" SET smoke 1 >/dev/null
redis-cli -p "$PORT" GET smoke >/dev/null
redis-cli -p "$PORT" EXPIRE smoke 100 >/dev/null
redis-cli -p "$PORT" TTL smoke >/dev/null
redis-cli -p "$PORT" INFO >/dev/null
redis-cli -p "$PORT" DEL smoke >/dev/null

echo "== 负载 2/3：2000 key 写入（跨 5 次扩容，压 argv 池 + rehash）=="
seq 1 2000 | awk '{printf "SET k:%d v:%d\r\n", $1, $1}' | redis-cli -p "$PORT" --pipe

echo "== 负载 3/3：2000 key 回读 + 混合删除 =="
seq 1 2000 | awk '{printf "GET k:%d\r\n", $1}' | redis-cli -p "$PORT" --pipe >/dev/null
seq 1 500  | awk '{printf "DEL k:%d\r\n", $1}' | redis-cli -p "$PORT" --pipe >/dev/null
redis-cli -p "$PORT" INFO >/dev/null

# 优雅退出（触发 atexit 统计输出），给 ASan 一点时间落盘
kill -TERM "$SRV" 2>/dev/null
wait "$SRV" 2>/dev/null
sleep 0.3

echo
echo "== server stderr =="
cat "$LOG"
echo

if grep -qE "ERROR: AddressSanitizer|SUMMARY: AddressSanitizer" "$LOG"; then
    echo "ASAN: FAIL —— 检出内存错误（见上方 stderr）"
    exit 1
fi

echo "ASAN: PASS —— 全流程无 AddressSanitizer 报告"
exit 0

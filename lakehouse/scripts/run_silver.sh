#!/usr/bin/env bash
# run_silver.sh — Chạy toàn bộ tầng Silver theo thứ tự: catalog → orders → inventory → shopee.
#
# Dùng trong Git Bash, đứng ở thư mục lakehouse:
#   bash scripts/run_silver.sh            # chạy thường (orders: 14 ngày gần nhất, inventory: 7 ngày gần nhất)
#   bash scripts/run_silver.sh --full     # tính lại toàn bộ (lần đầu, hoặc sau khi đổi logic / nạp lại Bronze)
#
# Thứ tự: catalog trước vì Gold cần danh mục mới nhất; các job không phụ thuộc nhau ở Silver nên job nào lỗi
# thì ghi lại và chạy tiếp job sau, cuối cùng báo tổng kết.

set -u
cd "$(dirname "$0")/.." || exit 1
export MSYS_NO_PATHCONV=1          # Git Bash: không đổi /opt/spark/... thành C:/Program Files/Git/opt/...

FULL=""
[ "${1:-}" = "--full" ] && FULL="--full"

LOG_DIR="logs/silver/$(date +%Y%m%d_%H%M%S)"
mkdir -p "$LOG_DIR"

run() {   # run <job.py> [tham số]
    local job=$1; shift
    local log="$LOG_DIR/${job%.py}.log"
    echo
    echo "=== $job $* ==="
    local t0=$SECONDS
    # Log đầy đủ (kể cả INFO/WARN, stack trace) vào file; màn hình chỉ hiện dòng job tự in ra.
    # Bỏ: dòng log Spark có " INFO/WARN/ERROR ", dòng stack trace (bắt đầu bằng tab hoặc ≥ 4 dấu cách; dòng của job chỉ thụt 2 dấu cách),
    #     dòng tên exception mà Spark tự thử lại thành công (MetadataFetchFailed, dấu ")" thừa).
    docker compose exec -T spark-master /opt/spark/bin/spark-submit "/opt/spark/jobs/$job" "$@" > "$log" 2>&1
    local rc=$?
    grep -v -E " (INFO|WARN|ERROR) |^(	|    )|^[[:space:]]*\)[[:space:]]*$|^[a-z]+(\.[A-Za-z0-9_$]+)+(Exception|Error)\b|^Traceback|^$" "$log"
    if [ "$rc" -ne 0 ]; then
        echo "  --- 25 dòng lỗi cuối trong $log:"
        grep -E "Error|Exception|error:" "$log" | tail -25 | sed 's/^/    /'
    fi
    echo "--- $job: $([ "$rc" -eq 0 ] && echo OK || echo "LỖI (mã $rc)") — $((SECONDS - t0)) giây  (log: $log)"
    [ "$rc" -eq 0 ] || FAILED+=("$job")
}

FAILED=()
run silver_catalog.py
run silver_orders.py $FULL
run silver_inventory.py $FULL
run silver_shopee.py

echo
if [ ${#FAILED[@]} -eq 0 ]; then
    echo "KẾT QUẢ: tất cả job Silver chạy xong"
else
    echo "KẾT QUẢ: job lỗi: ${FAILED[*]}"
    exit 1
fi

#!/usr/bin/env bash
# binlog_cli 端到端冒烟测试：
#   MySQL DDL/DML -> binlog 订阅 -> 中继日志 segment -> JSONL sink -> checkpoint
# 并验证停止后能从 checkpoint 恢复继续消费。
#
# 默认用 docker compose 启动 MySQL 8.0；设置 CDC_TEST_MYSQL_HOST 等环境变量可复用已有 MySQL。
# 设置 CDC_E2E_SKIP_BUILD=1 可跳过 cargo build。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=scripts/lib/mysql-test-env.sh
source "$ROOT/scripts/lib/mysql-test-env.sh"

TMP_DIR="$(mktemp -d)"
CLI_PID=""

cleanup() {
    if [ -n "$CLI_PID" ] && kill -0 "$CLI_PID" 2>/dev/null; then
        kill -KILL "$CLI_PID" 2>/dev/null || true
        wait "$CLI_PID" 2>/dev/null || true
    fi
    rm -rf "$TMP_DIR"
    mysql_test_stop
}
trap cleanup EXIT

fail() {
    echo "E2E FAILED: $*" >&2
    if [ -f "$TMP_DIR/cli.log" ]; then
        echo "--- cli.log tail ---" >&2
        tail -60 "$TMP_DIR/cli.log" >&2
    fi
    exit 1
}

cd "$ROOT"
mysql_test_start

echo "== preparing database =="
cat <<'SQL' | mysql_test_exec
DROP DATABASE IF EXISTS cdc_e2e;
CREATE DATABASE cdc_e2e;
CREATE TABLE cdc_e2e.t_order (
    id INT PRIMARY KEY,
    name VARCHAR(64) NOT NULL,
    amount INT NOT NULL
) ENGINE=InnoDB;
SQL

# 取当前 binlog 位点作为起点，避免重放服务器历史 binlog
binlog_row="$(printf 'SHOW BINARY LOG STATUS;\n' | mysql_test_exec --batch --skip-column-names 2>/dev/null || true)"
if [ -z "$binlog_row" ]; then
    binlog_row="$(printf 'SHOW MASTER STATUS;\n' | mysql_test_exec --batch --skip-column-names 2>/dev/null)"
fi
BINLOG_FILE="$(printf '%s\n' "$binlog_row" | awk 'NR==1{print $1}')"
BINLOG_POS="$(printf '%s\n' "$binlog_row" | awk 'NR==1{print $2}')"
if [ -z "$BINLOG_FILE" ] || [ -z "$BINLOG_POS" ]; then
    fail "cannot read current binlog position; output was: ${binlog_row}"
fi
echo "start position: ${BINLOG_FILE}@${BINLOG_POS}"

if [ "${CDC_E2E_SKIP_BUILD:-0}" != "1" ]; then
    echo "== building binlog_cli =="
    cargo build -p mysql-cdc-cli
fi
BIN="$ROOT/target/debug/binlog_cli"
if [ ! -x "$BIN" ]; then
    fail "binary not found: $BIN"
fi

BASE_DIR="$TMP_DIR/base"
SINK="$TMP_DIR/sink.jsonl"
CLI_LOG="$TMP_DIR/cli.log"
CONFIG="$TMP_DIR/cli.toml"
cat > "$CONFIG" <<EOF
app_name = "cdc-e2e"

[base]
log_dir = "$BASE_DIR"

[binlog]
host = "$MYSQL_TEST_HOST"
port = $MYSQL_TEST_PORT
username = "$MYSQL_TEST_USER"
password = "$MYSQL_TEST_PASSWORD"
payload_buffer_size = 4194304
file = "$BINLOG_FILE"
position = $BINLOG_POS

[rc_mysql]
addr = ["127.0.0.1:3001"]
username = "unused"
password = "unused"

[rc_metadata]
addr = "127.0.0.1:3306"
username = "unused"
password = "unused"
database = "unused"
EOF

start_cli() {
    "$BIN" -c "$CONFIG" \
        --sink file --sink-file "$SINK" \
        --checkpoint-interval 1 \
        --read-timeout-ms 200 \
        --heartbeat-interval-secs 1 \
        --server-id 9001 \
        >"$CLI_LOG" 2>&1 &
    CLI_PID=$!

    for _ in $(seq 1 100); do
        if ! kill -0 "$CLI_PID" 2>/dev/null; then
            fail "binlog_cli exited before becoming ready"
        fi
        if grep -q "load_read_ptr" "$CLI_LOG" 2>/dev/null; then
            return 0
        fi
        sleep 0.1
    done
    fail "binlog_cli did not become ready in time"
}

stop_cli() {
    if [ -z "$CLI_PID" ]; then
        return 0
    fi
    if kill -0 "$CLI_PID" 2>/dev/null; then
        kill -INT "$CLI_PID" 2>/dev/null || true
        for _ in $(seq 1 80); do
            if ! kill -0 "$CLI_PID" 2>/dev/null; then
                break
            fi
            sleep 0.1
        done
    fi
    if kill -0 "$CLI_PID" 2>/dev/null; then
        kill -TERM "$CLI_PID" 2>/dev/null || true
        sleep 0.5
    fi
    if kill -0 "$CLI_PID" 2>/dev/null; then
        kill -KILL "$CLI_PID" 2>/dev/null || true
    fi
    wait "$CLI_PID" 2>/dev/null || true
    CLI_PID=""
}

sink_lines() {
    if [ -f "$SINK" ]; then
        wc -l < "$SINK" | tr -d ' '
    else
        echo 0
    fi
}

wait_for_sink_lines() {
    local expected="$1"
    local timeout_steps="${2:-150}"
    local lines=0
    for _ in $(seq 1 "$timeout_steps"); do
        lines="$(sink_lines)"
        if [ "$lines" -ge "$expected" ]; then
            return 0
        fi
        if ! kill -0 "$CLI_PID" 2>/dev/null; then
            fail "binlog_cli exited while waiting for sink lines"
        fi
        sleep 0.1
    done
    fail "timed out waiting for sink lines >= ${expected}, got ${lines}"
}

checkpoint_path="$BASE_DIR/relay_log/checkpoint.json"
read_checkpoint_pos() {
    sed -n 's/.*"position":\([0-9][0-9]*\).*/\1/p' "$checkpoint_path" | head -1
}

echo "== first run: DML -> relay log -> sink -> checkpoint =="
start_cli

cat <<'SQL' | mysql_test_exec
INSERT INTO cdc_e2e.t_order VALUES (1, 'alpha', 100);
INSERT INTO cdc_e2e.t_order VALUES (2, 'beta', 200);
UPDATE cdc_e2e.t_order SET amount = 150 WHERE id = 1;
DELETE FROM cdc_e2e.t_order WHERE id = 2;
SQL

wait_for_sink_lines 4
sleep 0.2
stop_cli

for needle in \
    '"database_name":"cdc_e2e"' \
    '"table_name":"t_order"' \
    '"event_name":"WriteRowsEvent"' \
    '"event_name":"UpdateRowsEvent"' \
    '"event_name":"DeleteRowsEvent"' \
    '"Int":150'; do
    grep -qF "$needle" "$SINK" || fail "sink missing: ${needle}"
done

segment_files="$(find "$BASE_DIR/relay_log" -type f -name 'rlog-*.log' | wc -l | tr -d ' ')"
if [ "$segment_files" -lt 1 ]; then
    fail "no relay log segment file was created"
fi
if [ ! -f "$checkpoint_path" ]; then
    fail "checkpoint file not found: $checkpoint_path"
fi
grep -qF "\"file_name\":\"${BINLOG_FILE}\"" "$checkpoint_path" || fail "checkpoint file_name mismatch"
cp_pos_1="$(read_checkpoint_pos)"
if [ -z "$cp_pos_1" ]; then
    fail "checkpoint position missing"
fi
if [ "$cp_pos_1" -le "$BINLOG_POS" ]; then
    fail "checkpoint position ${cp_pos_1} did not advance from ${BINLOG_POS}"
fi
lines_after_first_run="$(sink_lines)"
id1_count_before="$(grep -oF '"Int":1' "$SINK" | wc -l | tr -d ' ')"
echo "first run ok: sink_lines=${lines_after_first_run}, segments=${segment_files}, checkpoint=${cp_pos_1}"

echo "== second run: resume from checkpoint =="
start_cli

cat <<'SQL' | mysql_test_exec
INSERT INTO cdc_e2e.t_order VALUES (3, 'gamma', 300);
SQL

wait_for_sink_lines "$((lines_after_first_run + 1))"
sleep 0.2
stop_cli

lines_after_resume="$(sink_lines)"
if [ "$lines_after_resume" -ne "$((lines_after_first_run + 1))" ]; then
    fail "resume should append exactly one event: before=${lines_after_first_run}, after=${lines_after_resume}"
fi
grep -qF '"Int":300' "$SINK" || fail "resume did not deliver new row"
id1_count_after="$(grep -oF '"Int":1' "$SINK" | wc -l | tr -d ' ')"
if [ "$id1_count_before" != "$id1_count_after" ]; then
    fail "resume replayed already-consumed events: ${id1_count_before} -> ${id1_count_after}"
fi
cp_pos_2="$(read_checkpoint_pos)"
if [ "$cp_pos_2" -le "$cp_pos_1" ]; then
    fail "checkpoint did not advance on resume: ${cp_pos_1} -> ${cp_pos_2}"
fi

echo "e2e ok: sink_lines=${lines_after_resume}, checkpoint=${cp_pos_2}"
echo "sink sample:"
head -1 "$SINK"

#!/usr/bin/env bash
# 运行 connection crate 的 MySQL 集成测试。
#
# 默认用 docker compose 启动 MySQL 8.0 测试实例；
# 设置 CDC_TEST_MYSQL_HOST 等环境变量可复用已有 MySQL。
# 设置 CDC_KEEP_MYSQL=1 可在测试结束后保留 docker 容器。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=scripts/lib/mysql-test-env.sh
source "$ROOT/scripts/lib/mysql-test-env.sh"

TMP_DIR="$(mktemp -d)"
cleanup() {
    rm -rf "$TMP_DIR"
    mysql_test_stop
}
trap cleanup EXIT

cd "$ROOT"
mysql_test_start

CONFIG="$TMP_DIR/test-config.toml"
mysql_test_write_config "$CONFIG" cdc_test

echo "== running connection integration tests against ${MYSQL_TEST_HOST}:${MYSQL_TEST_PORT} =="
CDC_TEST_CONFIG="$CONFIG" CDC_REQUIRE_MYSQL=1 \
    cargo test -p mysql-cdc-connection --test integration_tests -- --test-threads=1 --nocapture

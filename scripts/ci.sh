#!/usr/bin/env bash
# 工程与测试基线检查，本地与 CI 共用。
#
# 用法:
#   ./scripts/ci.sh                 静态检查 + 单元/集成测试
#   ./scripts/ci.sh --with-mysql    额外运行真实 MySQL 集成测试与端到端测试
#
# 说明:
# - 编译器警告作为错误处理(-D warnings)
# - clippy 仅将 correctness 组作为门禁；历史 style 告警暂不阻断
# - --with-mysql 默认使用 docker compose 启动 MySQL 8.0，
#   也可通过 CDC_TEST_MYSQL_HOST/PORT/USER/PASSWORD 复用已有实例
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

WITH_MYSQL=0
for arg in "$@"; do
    case "$arg" in
        --with-mysql)
            WITH_MYSQL=1
            ;;
        -h|--help)
            sed -n '2,15p' "$0"
            exit 0
            ;;
        *)
            echo "unknown argument: $arg" >&2
            exit 2
            ;;
    esac
done

echo "== cargo check (warnings as errors) =="
RUSTFLAGS="${RUSTFLAGS:+$RUSTFLAGS }-D warnings" cargo check --locked --workspace --all-targets

echo "== cargo clippy (correctness) =="
cargo clippy --locked --workspace --all-targets -- -A warnings -D clippy::correctness

echo "== cargo test =="
cargo test --locked --workspace --no-fail-fast

if [ "$WITH_MYSQL" = "1" ]; then
    echo "== MySQL integration tests =="
    "$ROOT/scripts/test-integration-mysql.sh"

    echo "== End-to-end CDC test =="
    "$ROOT/scripts/e2e-cdc.sh"
fi

echo "ci checks passed"

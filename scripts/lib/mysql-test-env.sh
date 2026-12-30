#!/usr/bin/env bash
# MySQL 测试环境公共函数。
#
# 默认通过 docker compose 启动 docker-compose.yml 中的 MySQL 服务；
# 设置 CDC_TEST_MYSQL_HOST 后改为连接已有的 MySQL，便于本机或 CI 复用。
#
# 调用方需先定义 ROOT 为仓库根目录，并自行调用 mysql_test_start / mysql_test_stop。

MYSQL_TEST_REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
MYSQL_TEST_COMPOSE_FILE="${MYSQL_TEST_COMPOSE_FILE:-$MYSQL_TEST_REPO_ROOT/docker-compose.yml}"
MYSQL_TEST_SERVICE="${CDC_MYSQL_SERVICE:-mysql80}"
MYSQL_TEST_USER="${CDC_TEST_MYSQL_USER:-root}"
MYSQL_TEST_PASSWORD="${CDC_TEST_MYSQL_PASSWORD:-cdc_test_password}"
MYSQL_TEST_HOST="${CDC_TEST_MYSQL_HOST:-}"
MYSQL_TEST_PORT="${CDC_TEST_MYSQL_PORT:-}"
MYSQL_TEST_USING_DOCKER=0
MYSQL_TEST_STARTED_DOCKER=0

mysql_test_log() {
    printf '[mysql-test] %s\n' "$*"
}

mysql_test_compose_args() {
    if [ "$MYSQL_TEST_SERVICE" = "mysql57" ]; then
        printf '%s\n' --profile mysql57
    fi
}

mysql_test_start() {
    if [ -n "$MYSQL_TEST_HOST" ]; then
        : "${MYSQL_TEST_PORT:=3306}"
        mysql_test_log "using external MySQL ${MYSQL_TEST_HOST}:${MYSQL_TEST_PORT}"
        return 0
    fi

    if ! command -v docker >/dev/null 2>&1; then
        echo "docker not found; set CDC_TEST_MYSQL_HOST/PORT/USER/PASSWORD to use an existing MySQL" >&2
        return 1
    fi

    MYSQL_TEST_HOST=127.0.0.1
    case "$MYSQL_TEST_SERVICE" in
        mysql57) : "${MYSQL_TEST_PORT:=${CDC_MYSQL57_PORT:-33307}}" ;;
        *) : "${MYSQL_TEST_PORT:=${CDC_MYSQL80_PORT:-33306}}" ;;
    esac

    local compose_args=()
    while IFS= read -r line; do
        [ -n "$line" ] && compose_args+=("$line")
    done < <(mysql_test_compose_args)

    mysql_test_log "starting docker service ${MYSQL_TEST_SERVICE} on 127.0.0.1:${MYSQL_TEST_PORT}"
    docker compose -f "$MYSQL_TEST_COMPOSE_FILE" "${compose_args[@]}" up -d "$MYSQL_TEST_SERVICE"
    MYSQL_TEST_USING_DOCKER=1
    MYSQL_TEST_STARTED_DOCKER=1

    local cid
    cid=$(docker compose -f "$MYSQL_TEST_COMPOSE_FILE" "${compose_args[@]}" ps -q "$MYSQL_TEST_SERVICE")
    if [ -z "$cid" ]; then
        echo "failed to find container for service ${MYSQL_TEST_SERVICE}" >&2
        return 1
    fi

    local status="starting"
    for _ in $(seq 1 90); do
        status=$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$cid" 2>/dev/null || echo unknown)
        if [ "$status" = "healthy" ]; then
            break
        fi
        sleep 2
    done

    if [ "$status" != "healthy" ]; then
        docker compose -f "$MYSQL_TEST_COMPOSE_FILE" "${compose_args[@]}" logs "$MYSQL_TEST_SERVICE" | tail -80 >&2
        return 1
    fi

    mysql_test_log "MySQL is healthy"
}

mysql_test_stop() {
    if [ "$MYSQL_TEST_STARTED_DOCKER" = "1" ] && [ "${CDC_KEEP_MYSQL:-0}" != "1" ]; then
        local compose_args=()
        while IFS= read -r line; do
            [ -n "$line" ] && compose_args+=("$line")
        done < <(mysql_test_compose_args)
        docker compose -f "$MYSQL_TEST_COMPOSE_FILE" "${compose_args[@]}" down >/dev/null 2>&1 || true
        MYSQL_TEST_STARTED_DOCKER=0
    fi
}

# 从标准输入读取 SQL 并执行；额外参数原样传给 mysql 客户端。
mysql_test_exec() {
    if [ "$MYSQL_TEST_USING_DOCKER" = "1" ]; then
        local compose_args=()
        while IFS= read -r line; do
            [ -n "$line" ] && compose_args+=("$line")
        done < <(mysql_test_compose_args)
        docker compose -f "$MYSQL_TEST_COMPOSE_FILE" "${compose_args[@]}" exec -T \
            -e MYSQL_PWD="$MYSQL_TEST_PASSWORD" "$MYSQL_TEST_SERVICE" \
            mysql -uroot --default-character-set=utf8mb4 "$@"
    else
        if ! command -v mysql >/dev/null 2>&1; then
            echo "mysql client not found; install it or omit CDC_TEST_MYSQL_HOST to use docker" >&2
            return 1
        fi
        MYSQL_PWD="$MYSQL_TEST_PASSWORD" mysql -h "$MYSQL_TEST_HOST" -P "$MYSQL_TEST_PORT" \
            -u "$MYSQL_TEST_USER" --default-character-set=utf8mb4 "$@"
    fi
}

mysql_test_write_config() {
    local path="$1"
    local database="${2:-cdc_test}"
    cat > "$path" <<EOF
[mysql]
host = "${MYSQL_TEST_HOST}"
port = ${MYSQL_TEST_PORT}
username = "${MYSQL_TEST_USER}"
password = "${MYSQL_TEST_PASSWORD}"
database = "${database}"
timeout = 30
ssl = false

[test]
enabled = true
verbose = false

[binlog]
enabled = true
buffer_size = 4096
EOF
}

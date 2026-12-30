# 测试基线

本文件描述本仓库的本地与 CI 测试基线：工具链、静态检查、MySQL 集成测试与端到端脚本。

## 工具链

仓库根目录 `rust-toolchain.toml` 锁定 `nightly-2026-09-10`，并包含 `rustfmt` 与 `clippy` 组件。本地首次使用执行：

```bash
rustup toolchain install nightly-2026-09-10
```

## 基线检查入口

```bash
# 静态检查 + 单元/离线测试
./scripts/ci.sh

# 额外运行真实 MySQL 集成测试与端到端测试
./scripts/ci.sh --with-mysql
```

`scripts/ci.sh` 依次执行：

1. `RUSTFLAGS="-D warnings" cargo check --workspace --all-targets`：编译器警告作为门禁
2. `cargo clippy --workspace --all-targets -- -A warnings -D clippy::correctness`：clippy 正确性规则作为门禁
3. `cargo test --workspace --no-fail-fast`：全部单元与离线集成测试
4. `--with-mysql` 时运行 `scripts/test-integration-mysql.sh` 与 `scripts/e2e-cdc.sh`

## MySQL 测试环境

默认通过仓库根目录 `docker-compose.yml` 启动 MySQL 实例：

```bash
# 启动 MySQL 8.0（端口 33306）
docker compose up -d mysql80

# 启动 MySQL 5.7（端口 33307，Apple Silicon 上使用 amd64 镜像）
docker compose --profile mysql57 up -d mysql57

# 查看状态与清理
docker compose ps
docker compose down
```

实例参数：

- `log_bin=ON`、`binlog_format=ROW`、`binlog_row_image=FULL`
- `binlog_checksum=CRC32`
- GTID 开启
- MySQL 8.0 使用 `binlog_row_metadata=MINIMAL`
- 账号 `root`，密码 `cdc_test_password`，允许任意主机连接

也可以通过环境变量复用已有 MySQL：

```bash
export CDC_TEST_MYSQL_HOST=127.0.0.1
export CDC_TEST_MYSQL_PORT=3306
export CDC_TEST_MYSQL_USER=root
export CDC_TEST_MYSQL_PASSWORD=your_password
```

脚本会跳过 docker compose 启动，直接连接该实例。

其他环境变量：

| 变量 | 作用 |
|---|---|
| `CDC_MYSQL_SERVICE` | 选择 compose 服务，默认 `mysql80`，可设为 `mysql57` |
| `CDC_MYSQL80_PORT` / `CDC_MYSQL57_PORT` | 覆盖宿主机映射端口 |
| `CDC_KEEP_MYSQL=1` | 测试结束后保留 docker 容器 |
| `CDC_TEST_CONFIG` | 指定集成测试配置文件路径 |
| `CDC_REQUIRE_MYSQL=1` | 缺少配置或 MySQL 不可用时让测试失败，取代静默跳过 |

## 集成测试

`connection/tests/integration_tests.rs` 需要真实 MySQL。推荐入口：

```bash
./scripts/test-integration-mysql.sh
```

脚本会生成临时测试配置并设置 `CDC_TEST_CONFIG` 与 `CDC_REQUIRE_MYSQL=1`，然后以单线程运行：

```bash
cargo test -p mysql-cdc-connection --test integration_tests -- --test-threads=1 --nocapture
```

测试覆盖：基础连接与查询、binlog 连接、binlog 流式读取、配置解析与错误处理。

未配置 MySQL 且未设置 `CDC_REQUIRE_MYSQL=1` 时，测试会打印 `Skipping integration test` 并返回；`./scripts/ci.sh` 默认不运行该组测试，`./scripts/ci.sh --with-mysql` 会强制运行。

## 端到端测试

```bash
./scripts/e2e-cdc.sh
```

流程：

1. 准备数据库 `cdc_e2e` 与表 `t_order`
2. 读取当前 binlog 位点作为起点
3. 构建并启动 `binlog_cli`，输出 JSON Lines 到临时文件，位点间隔为 1
4. 执行 INSERT/UPDATE/DELETE
5. 断言 sink 包含写/更新/删除事件、中继日志 segment 文件存在、checkpoint 已推进
6. 再次启动 `binlog_cli`，验证从 checkpoint 恢复后只追加新事件、不重放旧事件、checkpoint 继续推进

可用环境变量：

- `CDC_E2E_SKIP_BUILD=1`：跳过 `cargo build -p mysql-cdc-cli`
- `CDC_TEST_MYSQL_*`：复用已有 MySQL，用法同集成测试

## 事件与样本

- `tests/events/5.7/` 与 `tests/events/8.0/`：真实 binlog 文件样本
- `tests/src/binlog/`、`tests/src/relay_log/`：跨 crate 集成测试
- 各 crate 内 `#[cfg(test)]`：解析器、连接协议、中继日志存储等单元测试

## 已知基线缺口

- `binlog_checksum=NONE` 的解析测试尚未纳入基线，阻塞于校验和类型处理（`LogEventDecoder` 尚未按协商的 checksum 类型读取与校验）
- `binlog_row_metadata=FULL` 的 CRC32 回归测试已纳入：`tests/events/8.0/table_map_full_metadata/` 与 `test_table_map_event_full_metadata`
- 仓库尚未统一执行 `cargo fmt`，当前不把 `cargo fmt --check` 作为门禁
- 在 macOS/arm64 上 MySQL 5.7 镜像需要 amd64 模拟；CI 默认使用 MySQL 8.0

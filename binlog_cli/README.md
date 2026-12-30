# Binlog CLI 操作手册

`binlog_cli` 是 mysql-cdc-rs 的命令行入口：连接 MySQL，订阅 binlog，解析为 `RelayLog`，写入本地中继日志 segment，投递到下游 Sink，并持久化 binlog 位点用于断点续传。

## 功能特性

- 实时读取 MySQL binlog 事件
- 按 `db#table` 写入本地中继日志 segment 文件（CRC32 校验 + mmap 位置索引）
- 下游 Sink 支持 stdout、JSON Lines 文件、null
- checkpoint 原子写入与断点续传
- 主库心跳、空闲存活检测、socket 读超时与 Ctrl+C 优雅停机
- SSL/TLS 连接选项
- `--debug` 调试输出，支持 YAML/JSON 格式

## 环境要求

- Rust nightly 工具链，使用仓库根目录 `rust-toolchain.toml` 锁定的版本
- MySQL 5.7+ 或 MySQL 8.0+
- 复制用户需要 `REPLICATION SLAVE`、`REPLICATION CLIENT` 权限
- MySQL 需开启 binlog（`log_bin=ON`、`binlog_format=ROW`）

## 安装和使用

### 开发环境构建与运行

```bash
# 编译 CLI
cargo build --release -p mysql-cdc-cli

# 查看帮助
./target/release/binlog_cli --help

# 开发模式直接运行
cargo run -p mysql-cdc-cli -- --help
```

### 生产环境安装

```bash
# 从 release 下载预编译二进制后
chmod +x binlog_cli
sudo mv binlog_cli /usr/local/bin/

# 从 crates.io 安装
cargo install mysql-cdc-cli

# 或本地编译安装
cargo install --path ./binlog_cli

# 验证安装
binlog_cli --version
```

## 命令行选项

```text
Usage: binlog_cli [OPTIONS] [COMMAND]

Options:
  -c, --config <FILE>
          Path to loaded configuration file
      --stop
          shut down binlog cli（当前实现直接退出当前进程）
  -d, --debug
          enable debug mode
  -f, --format <FORMAT>
          output format: [yaml | json], default Yaml
      --host <host>
          mysql host
      --port <port>
          mysql port, [1-65535]
  -u, --username <username>
          mysql username
  -p, --password <password>
          mysql password
      --read-timeout-ms <READ_TIMEOUT_MS>
          socket read timeout in ms for binlog streaming, controls shutdown latency (0 = driver default) [default: 1000]
      --heartbeat-interval-secs <HEARTBEAT_INTERVAL_SECS>
          master heartbeat interval in seconds for idle liveness detection (0 = disable) [default: 30]
      --server-id <SERVER_ID>
          replica server id, must be non-zero to keep streaming [default: 65535]
      --ssl-mode <SSL_MODE>
          ssl mode: [DISABLED | IF_AVAILABLE | REQUIRED | VERIFY_CA | VERIFY_IDENTITY] [default: DISABLED]
      --ssl-root-cert <FILE>
          CA root certificate path (.pem/.der)
      --ssl-client-pkcs12 <FILE>
          client certificate path (pkcs12)
      --ssl-client-pkcs12-password <PASSWORD>
          client certificate password
      --sink <SINK>
          downstream sink: [stdout | file | null], default stdout [default: stdout]
      --sink-file <FILE>
          json-lines output file, required when --sink=file
      --pipeline-capacity <PIPELINE_CAPACITY>
          bounded pipeline queue capacity (backpressure) [default: 1024]
      --print-events
          print each binlog event
      --checkpoint-interval <CHECKPOINT_INTERVAL>
          persist binlog position every N events (0 = disable) [default: 1000]
      --no-resume
          ignore existing checkpoint, start from configured position
  -h, --help
          Print help
  -V, --version
          Print version
```

命令行参数优先级高于配置文件。`--format` 只影响 `--debug` 模式下的详细事件打印；数据输出始终是 JSON Lines。

## 使用方式

### 1. 使用命令行参数连接数据库

```bash
# 输出到标准输出
binlog_cli --host 127.0.0.1 --port 3306 -u root -p your_password

# 输出 JSON Lines 到文件，并每 100 个事件写一次位点
binlog_cli --host 127.0.0.1 --port 3306 -u root -p your_password \
  --sink file --sink-file ./cdc.jsonl --checkpoint-interval 100

# 调试模式查看事件详情
binlog_cli -d --format json --host 127.0.0.1 --port 3306 -u root -p your_password
```

启动后会打印连接与起始位点信息，并在收到 Ctrl+C 后刷写剩余事件、写入 checkpoint 并退出。

### 2. 使用配置文件

未传 `--config` 时默认读取当前目录的 `conf/replayer.toml`，文件不存在时使用默认配置。配置模板见 `examples/config_template.toml`。

```bash
# 使用默认配置文件
binlog_cli

# 指定配置文件
binlog_cli -c /path/to/config.toml

# 配置文件 + 命令行覆盖
binlog_cli -c conf/replayer.toml --host 127.0.0.1 --sink file --sink-file ./out.jsonl
```

配置字段：

```toml
app_name = "cdc-cli"

[base]
log_dir = "./logs"

[binlog]
host = "127.0.0.1"
port = 3306
username = "root"
password = "your_password"
payload_buffer_size = 4194304
# 可选：断点续传起点
# file = "mysql-bin.000001"
# position = 4
# read_timeout_millis = 1000
# heartbeat_interval_secs = 30
# server_id = 65535

# 可选：SSL/TLS
# [binlog.ssl]
# mode = "VERIFY_CA"
# root_cert_path = "/path/to/ca.pem"
# client_pkcs12_path = "/path/to/client.p12"
# client_pkcs12_password = "secret"

# 以下两节当前仅用于兼容配置结构，CLI 暂未使用
[rc_mysql]
addr = ["127.0.0.1:3001"]
username = "root"
password = "unused"

[rc_metadata]
addr = "127.0.0.1:3306"
username = "root"
password = "unused"
database = "hdb_meta"
```

### 3. 断点续传

- 中继日志目录为 `${base.log_dir}/relay_log`
- 位点文件为 `${base.log_dir}/relay_log/checkpoint.json`
- 默认每 1000 个事件写一次位点，`--checkpoint-interval 0` 关闭位点持久化
- 默认启动时读取 checkpoint 并设置起始位点；`--no-resume` 忽略已有 checkpoint
- 位点写入使用“临时文件 + rename”原子替换

```bash
# 首次运行
binlog_cli -c config.toml --sink file --sink-file cdc.jsonl

# 重启后自动从 checkpoint 续传
binlog_cli -c config.toml --sink file --sink-file cdc.jsonl

# 忽略 checkpoint，从配置中的 file/position 重新开始
binlog_cli -c config.toml --no-resume
```

### 4. 下游输出

```bash
binlog_cli --sink stdout
binlog_cli --sink file --sink-file ./cdc.jsonl
binlog_cli --sink null
```

输出为 JSON Lines，一行一条 `RelayLog`，格式如下：

```json
{"index":1,"log":{"src_type":"Mysql","event_log_pos":3883,"event_name":"WriteRowsEvent","database_name":"cdc_e2e","table_name":"t_order","columns":[{"column_type":"Long","column_name":""},{"column_type":"String","column_name":""},{"column_type":"Long","column_name":""}],"relay_command":{"Insert":[{"values":[{"Int":1},{"String":"alpha"},{"Int":100}]}]}}}
```

字段说明：

- `index`: 中继日志自增索引，可作为下游幂等键
- `log.event_log_pos`: binlog 事件结束位点
- `log.src_type` / `event_name` / `database_name` / `table_name`
- `log.columns`: 列类型与列名，列名依赖源库列元数据或 DDL 缓存
- `log.relay_command`: `Insert` / `Update` / `Delete`，以及 DDL 命令占位（DDL 尚在开发中）
- 该记录对应本地中继日志 segment 中的一条持久化记录

### 5. SSL/TLS

```bash
binlog_cli --host 10.0.0.5 -u cdc -p password \
  --ssl-mode VERIFY_CA \
  --ssl-root-cert /etc/mysql/ca.pem
```

`--ssl-mode` 支持 `DISABLED`、`IF_AVAILABLE`、`REQUIRED`、`VERIFY_CA`、`VERIFY_IDENTITY`。配置文件中通过 `[binlog.ssl]` 设置同一组选项。

## 测试

```bash
# 编译与单元测试
cargo test --workspace

# 真实 MySQL 集成测试（需要 Docker 或 CDC_TEST_MYSQL_HOST 环境变量）
./scripts/test-integration-mysql.sh

# 端到端冒烟测试（MySQL DML -> 中继日志 -> JSONL -> checkpoint -> 断点续传）
./scripts/e2e-cdc.sh
```

## 常见问题

1. **连接失败**：确认 MySQL 地址、端口、用户名、密码正确，并开启 binlog。
2. **权限不足**：复制用户需要 `REPLICATION SLAVE` 与 `REPLICATION CLIENT` 权限。
3. **收不到新事件**：确认 `--server-id` 非 0，且源库 `binlog_format=ROW`。
4. **空闲后退出**：默认心跳间隔 30 秒，持续收不到数据会触发空闲存活检测；本地调试可增大 `--heartbeat-interval-secs` 或设为 0 关闭。
5. **找不到配置文件**：`conf/replayer.toml` 不存在时会回退默认配置，可用 `-c` 显式指定路径。

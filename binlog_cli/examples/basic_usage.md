# Binlog CLI 基本使用示例

## 1. 快速开始

### 使用命令行参数连接数据库

```bash
# 输出到标准输出（JSON Lines）
binlog_cli --host 127.0.0.1 --port 3306 -u root -p your_password

# 启用调试模式查看事件详情
binlog_cli -d --format yaml --host 127.0.0.1 --port 3306 -u root -p your_password

# 调试模式使用 JSON 格式输出事件详情
binlog_cli -d --format json --host 127.0.0.1 --port 3306 -u root -p your_password
```

### 使用配置文件

```bash
# 默认读取当前目录 conf/replayer.toml
binlog_cli

# 指定自定义配置文件
binlog_cli -c /path/to/your/config.toml

# 配置文件 + 调试模式
binlog_cli -d -c conf/replayer.toml
```

## 2. 配置文件示例

### 基本配置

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

### 完整配置示例

见 `config_template.toml`。常用的可选字段：

```toml
[binlog]
host = "127.0.0.1"
port = 3306
username = "replication_user"
password = "secure_password"
payload_buffer_size = 4194304

# 可选：从指定 binlog 位点开始（checkpoint 存在时由 checkpoint 覆盖）
# file = "mysql-bin.000001"
# position = 4

# 可选：网络与存活检测
# read_timeout_millis = 1000
# heartbeat_interval_secs = 30
# server_id = 1001

# 可选：SSL/TLS
# [binlog.ssl]
# mode = "VERIFY_CA"
# root_cert_path = "/etc/mysql/ca.pem"
```

## 3. 常见使用场景

### 输出到 JSON Lines 文件

```bash
binlog_cli --host prod-mysql --port 3306 -u replication -p password \
  --sink file --sink-file ./changes.jsonl
```

每条记录包含中继日志索引、事件位点、库表、列信息和 `relay_command`，格式见下节。

### 断点续传

默认每 1000 个事件持久化一次位点到 `<log_dir>/relay_log/checkpoint.json`，重启后自动从 checkpoint 续传：

```bash
# 首次运行
binlog_cli -c config.toml --sink file --sink-file ./changes.jsonl

# 重启后自动续传
binlog_cli -c config.toml --sink file --sink-file ./changes.jsonl

# 调整位点落盘间隔（0 表示关闭位点持久化）
binlog_cli -c config.toml --checkpoint-interval 100

# 忽略已有 checkpoint，从配置中的 file/position 开始
binlog_cli -c config.toml --no-resume
```

### 调试与事件查看

```bash
# 查看配置与每条事件的详细解析结果
binlog_cli -d -c config.toml

# 只打印每条事件类型与位点
binlog_cli --print-events -c config.toml
```

### SSL/TLS 连接

```bash
binlog_cli --host 10.0.0.5 -u replication -p password \
  --ssl-mode VERIFY_CA \
  --ssl-root-cert /etc/mysql/ca.pem
```

### 性能测试

```bash
# 跳过下游输出，只保留解析与中继日志落盘
binlog_cli -c config.toml --sink null --pipeline-capacity 4096
```

## 4. 输出格式示例

所有 Sink 的输出都是 JSON Lines，一行对应一条中继日志记录：

```json
{"index":1,"log":{"src_type":"Mysql","event_log_pos":3883,"event_name":"WriteRowsEvent","database_name":"cdc_e2e","table_name":"t_order","columns":[{"column_type":"Long","column_name":""},{"column_type":"String","column_name":""},{"column_type":"Long","column_name":""}],"relay_command":{"Insert":[{"values":[{"Int":1},{"String":"alpha"},{"Int":100}]}]}}}
```

- `index`: 中继日志自增索引，可用于下游幂等
- `log.relay_command`: `Insert`、`Update`、`Delete`（DDL 尚在开发中）
- `log.columns`: 列类型与列名；列名依赖源库列元数据或 DDL 缓存

## 5. 故障排除

### 连接被拒绝

```bash
# 检查 MySQL 服务状态
systemctl status mysql

# 检查端口是否开放
netstat -tlnp | grep 3306
```

### 权限不足

```sql
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'replication_user'@'%';
FLUSH PRIVILEGES;
```

### Binlog 未启用

```sql
SHOW VARIABLES LIKE 'log_bin';
SHOW VARIABLES LIKE 'binlog_format';
```

## 6. 测试

```bash
# 单元测试
cargo test --workspace

# 集成测试与端到端测试
./scripts/test-integration-mysql.sh
./scripts/e2e-cdc.sh
```

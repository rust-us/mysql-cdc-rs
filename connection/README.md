# Connection Module

This module provides MySQL connection functionality for the binlog parser.

## Running Tests

### Unit Tests

Most tests are unit tests that don't require external dependencies:

```bash
cargo test -p mysql-cdc-connection --lib
```

### Integration Tests with MySQL

Integration tests require a running MySQL server and are located in `connection/tests/integration_tests.rs`.
By default they are skipped when no configuration is found; set `CDC_REQUIRE_MYSQL=1` to fail instead of skipping.

The simplest way to run them is the repository script (uses Docker Compose or an existing MySQL):

```bash
# Docker MySQL 8.0 (default) or existing MySQL via CDC_TEST_MYSQL_* env vars
./scripts/test-integration-mysql.sh
```

To run manually:

1. Create a configuration file (or point `CDC_TEST_CONFIG` to an existing one):

   ```bash
   cp connection/tests/test-config.toml.example /tmp/cdc-test-config.toml
   ```

2. Edit the configuration:

   ```toml
   [mysql]
   host = "127.0.0.1"
   port = 33306
   username = "root"
   password = "cdc_test_password"
   database = "cdc_test"
   timeout = 30
   ssl = false

   [test]
   enabled = true
   verbose = false

   [binlog]
   enabled = true
   buffer_size = 4096
   ```

3. Run with the config path:

   ```bash
   CDC_TEST_CONFIG=/tmp/cdc-test-config.toml CDC_REQUIRE_MYSQL=1 \
     cargo test -p mysql-cdc-connection --test integration_tests -- --test-threads=1 --nocapture
   ```

### Docker MySQL for Testing

Repository root `docker-compose.yml` provides the test instances:

```bash
# MySQL 8.0 on 127.0.0.1:33306
docker compose up -d mysql80

# MySQL 5.7 on 127.0.0.1:33307 (amd64; use a profile explicitly)
docker compose --profile mysql57 up -d mysql57

# Stop and remove
docker compose down
```

Both instances use `root` / `cdc_test_password` and enable binary logging in ROW format with GTID and CRC32 checksum.

See `doc/testing.md` for the full test baseline, environment variables, and end-to-end script.

## Test Categories

- **Unit Tests** (`src/**/*.rs`): test individual components without external dependencies
- **Integration Tests** (`tests/integration_tests.rs`): test complete workflows with a MySQL server
  - `test_mysql_connection`: basic connection and query
  - `test_mysql_binlog_connection`: binlog connection setup and query
  - `test_mysql_binlog_events`: binlog event reading (requires REPLICATION privileges)
  - `test_binlog_events_detailed`: detailed binlog event inspection
  - `test_connection_error_handling`: connection failure handling

## Configuration Options

### MySQL Connection (`[mysql]`)

- `host`: MySQL server hostname (default: `localhost`)
- `port`: MySQL server port (default: `3306`)
- `username`: database username
- `password`: database password
- `database`: database name (default: `test`)
- `timeout`: connection timeout in seconds (default: `30`)
- `ssl`: enable SSL (default: `false`)

### Test Settings (`[test]`)

- `enabled`: enable/disable integration tests (default: `true`)
- `verbose`: verbose logging (default: `false`)

### Binlog Settings (`[binlog]`)

- `enabled`: enable/disable binlog tests (default: `true`)
- `buffer_size`: binlog read buffer size in bytes (default: `3072`)

## Requirements for Integration Tests

- MySQL server running on the configured host/port
- Valid user credentials
- For binlog tests: `REPLICATION CLIENT` and `REPLICATION SLAVE` privileges
- For binlog tests: binlog enabled (`log_bin=ON`, `binlog_format=ROW`)

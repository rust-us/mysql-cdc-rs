# mysql-cdc-all

Umbrella crate for the `mysql-cdc-rs` workspace. It re-exports the core libraries under their short crate names:

- `binlog` → `mysql-cdc-binlog`
- `common` → `mysql-cdc-common`
- `connection` → `mysql-cdc-connection`
- `relay_log` → `mysql-cdc-relay-log`

## Usage

```toml
[dependencies]
mysql-cdc-all = "0.0.3"
```

```rust
use mysql_cdc_all::binlog::events::binlog_event::BinlogEvent;
use mysql_cdc_all::common::err::decode_error::ReError;
```

Repository: https://github.com/rust-us/mysql-cdc-rs

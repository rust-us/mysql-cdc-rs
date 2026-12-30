//! Umbrella crate for the `mysql-cdc-rs` workspace.
//!
//! Re-exports the core library crates under their short names so consumers can
//! depend on a single package:
//!
//! - [`binlog`]: `mysql-cdc-binlog`
//! - [`common`]: `mysql-cdc-common`
//! - [`connection`]: `mysql-cdc-connection`
//! - [`relay_log`]: `mysql-cdc-relay-log`

pub use binlog;
pub use common;
pub use connection;
pub use relay_log;

#[cfg(test)]
mod tests {
    #[test]
    fn reexports_core_libraries() {
        let _ = std::any::type_name::<crate::common::err::decode_error::ReError>();
        let _ = std::any::type_name::<crate::binlog::events::binlog_event::BinlogEvent>();
        let _ = std::any::type_name::<crate::connection::conn::connection::Connection>();
        let _ = std::any::type_name::<crate::relay_log::relay_log::RelayLog>();
    }
}

#![allow(non_camel_case_types)]
#![feature(const_trait_impl)]

pub mod b_type;
pub mod events;
pub mod utils;
// pub mod connection;
// pub mod cli;
pub mod alias;
pub mod ast;
pub mod binlog_server;
pub mod column;
pub mod decoder;
pub mod dump;
pub mod ext;
pub mod factory;
pub mod metadata;
pub mod relay_log;
pub mod row;

pub use events::query::{QueryStatusVar, Q_FLAGS2_CODE_VAL, Q_SQL_MODE_CODE_VAL};

pub use row::rows::{ExtraData, ExtraDataFormat, Flags, Payload};

pub const NULL_TERMINATOR: u8 = 0;

#[cfg(test)]
mod test {
    #[test]
    fn test() {
        assert_eq!(1, 1);
        println!("binlog lib test:{}", 0x21);
    }
}

use crate::web_error::WResult;
use std::sync::Arc;
use tokio::runtime::Runtime;

pub mod factory;
mod ignore;
pub mod register;
mod unknow;

pub trait WSSStrategy {
    fn action(&mut self, rt: Arc<Runtime>) -> WResult<Option<String>>;

    fn code(&self) -> i16;
}

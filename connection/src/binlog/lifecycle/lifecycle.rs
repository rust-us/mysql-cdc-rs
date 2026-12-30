use crate::binlog::binlog_events_wrapper::BinlogEventsWrapper;
use common::config::BinlogConfig;
use common::err::decode_error::ReError;
use common::err::CResult;
use common::server::Server;

#[async_trait::async_trait]
pub trait BinlogLifecycle: Server {
    /// 初始化
    fn setup(&mut self, binlog_config: &BinlogConfig) -> CResult<()>;

    async fn binlogs(&mut self) -> Result<BinlogEventsWrapper, ReError>;

    /// 暂停服务，服务挂起
    async fn pause(&mut self) -> CResult<()>;
}

use async_trait::async_trait;

use crate::common::message::Message;
use crate::error::Result;

#[async_trait]
pub(crate) trait NotifyProvider: Send + Sync {
    async fn send(&self, msg: &Message) -> Result<()>;
}

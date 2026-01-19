use async_trait::async_trait;

use crate::common::message::Message;
use crate::error::Result;

/// Interface for notification providers
#[async_trait]
pub trait NotifyProvider: Send + Sync {
    /// Send a notification message
    async fn send(&self, msg: &Message) -> Result<()>;
}

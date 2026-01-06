//! Transform trait and implementations

use async_trait::async_trait;

use crate::error::Result;
use crate::message::Message;

pub mod filter;
pub mod remap;

/// Transform processes messages from upstream and emits to downstream
#[async_trait]
pub trait Transform: Send + Sync {
    /// Unique node identifier
    fn id(&self) -> &str;

    /// Process a single message
    ///
    /// Returns:
    /// - `Ok(vec![...])` - emit transformed messages (can be 0, 1, or more)
    /// - `Err(e)` - transform error (message will be sent to DLQ)
    async fn process(&self, msg: Message) -> Result<Vec<Message>>;
}

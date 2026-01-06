//! Sink trait and implementations

use async_trait::async_trait;

use crate::buffer::DiskBuffer;
use crate::error::Result;
use crate::message::Message;

pub mod blackhole;
pub mod console;
pub mod file;
pub mod internal;

/// Sink consumes messages from the pipeline
#[async_trait]
pub trait Sink: Send + Sync {
    /// Unique node identifier
    fn id(&self) -> &str;

    /// Process a single message
    async fn process(&self, msg: Message) -> Result<()>;

    /// Optional disk buffer for reliable delivery
    fn buffer(&self) -> Option<&dyn DiskBuffer> {
        None
    }
}

//! Source trait and implementations

use async_trait::async_trait;
use tokio::sync::broadcast;

use crate::error::Result;
use crate::message::SharedMessage;

#[cfg(feature = "http-client")]
pub mod http_client;
pub mod internal;
#[cfg(feature = "database")]
pub mod sql;

// Re-export internal source types for public access
pub use internal::{
    ALERT_SOURCE_ID, Alert, AlertSeverity, AlertSource, DLQ_SOURCE_ID, DlqSource, EVENT_SOURCE_ID,
    Event, EventSource,
};

/// Source produces messages into the pipeline
#[async_trait]
pub trait Source: Send + Sync {
    /// Unique node identifier
    fn id(&self) -> &str;

    /// Start the source and send messages to the provided sender
    ///
    /// This method runs until shutdown is signaled or an unrecoverable error occurs.
    /// Sources should wrap messages in Arc before sending to avoid expensive clones
    /// when broadcasting to multiple sinks.
    async fn run(
        &self,
        sender: broadcast::Sender<SharedMessage>,
        shutdown: broadcast::Receiver<()>,
    ) -> Result<()>;
}

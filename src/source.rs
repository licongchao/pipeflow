//! Source trait and implementations

use async_trait::async_trait;
use std::sync::Arc;
use tokio::sync::broadcast;

use crate::error::Result;
use crate::message::SharedMessage;

#[cfg(feature = "file")]
pub mod file;
#[cfg(feature = "http-client")]
pub mod http_client;
#[cfg(feature = "http-server")]
pub mod http_server;
#[cfg(feature = "redis")]
pub mod redis;
#[cfg(feature = "database")]
pub mod sql;
pub mod system;

// Re-export system source types for public access
pub use system::{
    DLQ_SOURCE_ID, DlqSource, EVENT_SOURCE_ID, Event, EventSource, NOTIFY_SOURCE_ID, Notify,
    NotifySeverity, NotifySource,
};

/// Callback invoked when a source sends a message successfully.
pub type SendHook = Arc<dyn Fn() + Send + Sync>;

/// Sender wrapper that allows metric hooks without changing source behavior.
#[derive(Clone)]
pub struct MessageSender {
    inner: broadcast::Sender<SharedMessage>,
    on_send: Option<SendHook>,
}

impl MessageSender {
    /// Create a new message sender with an optional send hook.
    pub fn new(inner: broadcast::Sender<SharedMessage>, on_send: Option<SendHook>) -> Self {
        Self { inner, on_send }
    }

    /// Send a message and invoke the hook on success.
    pub fn send(&self, msg: SharedMessage) -> Result<usize> {
        let result = self
            .inner
            .send(msg)
            .map_err(|err| crate::error::Error::source(format!("failed to send message: {err}")));
        if result.is_ok()
            && let Some(ref hook) = self.on_send
        {
            hook();
        }
        result
    }
}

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
    async fn run(&self, sender: MessageSender, shutdown: broadcast::Receiver<()>) -> Result<()>;
}

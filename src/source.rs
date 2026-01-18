//! Source trait and implementations

use async_trait::async_trait;
use serde_json::Value;
use std::sync::Arc;
use tokio::sync::broadcast;

use crate::common::message::SharedMessage;
use crate::error::Result;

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

// Re-export system source IDs and implementations
pub use system::{
    AUDIT_SOURCE_ID, AuditSource, DLQ_SOURCE_ID, DlqSource, EVENT_SOURCE_ID, EventSource,
};

/// Callback invoked when a source sends a message successfully.
pub type SendHook = Arc<dyn Fn() + Send + Sync>;

/// Audit hook for sending audit records when a source emits a message.
pub type AuditHook = Arc<dyn Fn(&str) + Send + Sync>;

/// Error hook for reporting source errors to the system channel.
/// Called with error message when a source encounters an error.
pub type ErrorHook = Arc<dyn Fn(String) + Send + Sync>;

/// Sender wrapper that allows metric hooks without changing source behavior.
#[derive(Clone)]
pub struct MessageSender {
    inner: broadcast::Sender<SharedMessage>,
    on_send: Option<SendHook>,
    on_audit: Option<AuditHook>,
    on_error: Option<ErrorHook>,
    ttl: Option<Value>,
}

impl MessageSender {
    /// Create a new message sender with an optional send hook.
    pub fn new(inner: broadcast::Sender<SharedMessage>, on_send: Option<SendHook>) -> Self {
        Self {
            inner,
            on_send,
            on_audit: None,
            on_error: None,
            ttl: None,
        }
    }

    /// Set the audit hook for this sender.
    pub fn with_audit_hook(mut self, hook: AuditHook) -> Self {
        self.on_audit = Some(hook);
        self
    }

    /// Set the TTL to attach to outgoing messages.
    pub fn with_ttl(mut self, ttl: Option<Value>) -> Self {
        self.ttl = ttl;
        self
    }

    /// Set the error hook for this sender.
    pub fn with_error_hook(mut self, hook: ErrorHook) -> Self {
        self.on_error = Some(hook);
        self
    }

    /// Report an error through the error hook.
    ///
    /// This is used by sources to report fetch/read errors to the system
    /// event and audit channels, ensuring consistent error handling across
    /// source/transform/sink.
    pub fn report_error(&self, error: &str) {
        if let Some(ref hook) = self.on_error {
            hook(error.to_string());
        }
    }

    /// Send a message and invoke the hook on success.
    pub fn send(&self, msg: SharedMessage) -> Result<usize> {
        let mut msg = msg;
        if let Some(ttl) = &self.ttl {
            let meta = &mut Arc::make_mut(&mut msg).meta;
            if meta.ttl.is_none() {
                meta.ttl = Some(ttl.clone());
            }
        }

        let message_id = msg.meta.id.to_string();
        let result = self
            .inner
            .send(msg)
            .map_err(|err| crate::error::Error::source(format!("failed to send message: {err}")));
        if result.is_ok() {
            if let Some(ref hook) = self.on_send {
                hook();
            }
            if let Some(ref audit_hook) = self.on_audit {
                audit_hook(&message_id);
            }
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

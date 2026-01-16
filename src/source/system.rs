//! System sources for receiving messages from system channels.
//!
//! System sources use built-in IDs that correspond to specific data structures:
//! - `dlq`: Dead Letter Queue source, receives failed messages
//! - `event`: Event source, receives system events
//! - `audit`: Audit source, receives operation audit records

use std::sync::Arc;

use async_trait::async_trait;
use serde::Serialize;
use tokio::sync::broadcast;
use tokio::sync::mpsc::Receiver;

use crate::common::message::{Message, SharedMessage};
use crate::common::types::{Audit, Event};
use crate::error::Result;
use crate::source::{MessageSender, Source};

// ============================================================================
// Built-in system source IDs
// ============================================================================

/// Built-in system source ID for Dead Letter Queue
pub const DLQ_SOURCE_ID: &str = "source::system::dlq";

/// Built-in system source ID for events
pub const EVENT_SOURCE_ID: &str = "source::system::event";

/// Built-in system source ID for audit records
pub const AUDIT_SOURCE_ID: &str = "source::system::audit";

/// All valid system source IDs
pub const VALID_SYSTEM_SOURCE_IDS: &[&str] = &[DLQ_SOURCE_ID, EVENT_SOURCE_ID, AUDIT_SOURCE_ID];

/// Check if an ID is a valid system source ID
pub fn is_valid_system_source_id(id: &str) -> bool {
    VALID_SYSTEM_SOURCE_IDS.contains(&id)
}

// ============================================================================
// Generic System Source - shared implementation for DLQ, Event, Audit
// ============================================================================

/// Generic system source that receives messages from an mpsc channel.
struct SystemSource<T: Serialize + Send + 'static> {
    source_id: &'static str,
    type_name: &'static str,
    receiver: tokio::sync::Mutex<Receiver<T>>,
}

impl<T: Serialize + Send + 'static> SystemSource<T> {
    fn new(source_id: &'static str, type_name: &'static str, receiver: Receiver<T>) -> Self {
        Self {
            source_id,
            type_name,
            receiver: tokio::sync::Mutex::new(receiver),
        }
    }

    async fn run_loop(
        &self,
        sender: MessageSender,
        mut shutdown: broadcast::Receiver<()>,
    ) -> Result<()> {
        let mut receiver = self.receiver.lock().await;

        loop {
            tokio::select! {
                biased;

                _ = shutdown.recv() => {
                    tracing::info!("{} source shutting down", self.type_name);
                    break;
                }

                item = receiver.recv() => {
                    match item {
                        Some(data) => {
                            let payload = serde_json::to_value(&data)
                                .unwrap_or_else(|e| {
                                    serde_json::json!({
                                        "error": format!("Failed to serialize {}", self.type_name),
                                        "details": e.to_string()
                                    })
                                });

                            let message: SharedMessage =
                                Arc::new(Message::new(self.source_id, payload));

                            if sender.send(message).is_err() {
                                tracing::debug!(
                                    source_id = %self.source_id,
                                    "{} message dropped (no downstream subscribers)",
                                    self.type_name
                                );
                                continue;
                            }
                        }
                        None => {
                            tracing::debug!("{} channel closed", self.type_name);
                            break;
                        }
                    }
                }
            }
        }

        Ok(())
    }
}

// ============================================================================
// DLQ Source - receives failed messages
// ============================================================================

/// System source that receives failed messages from the DLQ channel
///
/// DLQ receives the original Message that failed processing.
/// Error details are sent to the Event channel separately.
pub struct DlqSource(SystemSource<Message>);

impl DlqSource {
    /// Create a new DLQ source with the given receiver
    pub fn new(receiver: Receiver<Message>) -> Self {
        Self(SystemSource::new(DLQ_SOURCE_ID, "DLQ", receiver))
    }
}

#[async_trait]
impl Source for DlqSource {
    fn id(&self) -> &str {
        DLQ_SOURCE_ID
    }

    async fn run(&self, sender: MessageSender, shutdown: broadcast::Receiver<()>) -> Result<()> {
        self.0.run_loop(sender, shutdown).await
    }
}

// ============================================================================
// Event Source - receives system events
// ============================================================================

/// System source that receives Event messages from the event channel
pub struct EventSource(SystemSource<Event>);

impl EventSource {
    /// Create a new event source with the given receiver
    pub fn new(receiver: Receiver<Event>) -> Self {
        Self(SystemSource::new(EVENT_SOURCE_ID, "Event", receiver))
    }
}

#[async_trait]
impl Source for EventSource {
    fn id(&self) -> &str {
        EVENT_SOURCE_ID
    }

    async fn run(&self, sender: MessageSender, shutdown: broadcast::Receiver<()>) -> Result<()> {
        self.0.run_loop(sender, shutdown).await
    }
}

// ============================================================================
// Audit Source - receives audit records
// ============================================================================

/// System source that receives Audit messages from the audit channel
pub struct AuditSource(SystemSource<Audit>);

impl AuditSource {
    /// Create a new audit source with the given receiver
    pub fn new(receiver: Receiver<Audit>) -> Self {
        Self(SystemSource::new(AUDIT_SOURCE_ID, "Audit", receiver))
    }
}

#[async_trait]
impl Source for AuditSource {
    fn id(&self) -> &str {
        AUDIT_SOURCE_ID
    }

    async fn run(&self, sender: MessageSender, shutdown: broadcast::Receiver<()>) -> Result<()> {
        self.0.run_loop(sender, shutdown).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_is_valid_system_source_id() {
        assert!(is_valid_system_source_id(DLQ_SOURCE_ID));
        assert!(is_valid_system_source_id(EVENT_SOURCE_ID));
        assert!(is_valid_system_source_id(AUDIT_SOURCE_ID));
    }

    #[test]
    fn test_invalid_system_source_id() {
        assert!(!is_valid_system_source_id("unknown"));
        assert!(!is_valid_system_source_id("system::unknown"));
        assert!(!is_valid_system_source_id(""));
    }
}

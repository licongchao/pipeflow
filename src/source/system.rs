//! System sources for receiving messages from system channels.
//!
//! System sources use built-in IDs that correspond to specific data structures:
//! - `dlq`: Dead Letter Queue source, receives failed messages
//! - `event`: Event source, receives system events
//! - `notify`: Notify source, receives notification messages

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;
use tokio::sync::mpsc::Receiver;

use crate::error::Result;
use crate::message::{Message, SharedMessage};
use crate::source::{MessageSender, Source};

// ============================================================================
// Built-in system source IDs
// ============================================================================

/// Built-in system source ID for Dead Letter Queue
pub const DLQ_SOURCE_ID: &str = "source::system::dlq";

/// Built-in system source ID for events
pub const EVENT_SOURCE_ID: &str = "source::system::event";

/// Built-in system source ID for notifications
pub const NOTIFY_SOURCE_ID: &str = "source::system::notify";

/// All valid system source IDs
pub const VALID_SYSTEM_SOURCE_IDS: &[&str] = &[DLQ_SOURCE_ID, EVENT_SOURCE_ID, NOTIFY_SOURCE_ID];

/// Check if an ID is a valid system source ID
pub fn is_valid_system_source_id(id: &str) -> bool {
    VALID_SYSTEM_SOURCE_IDS.contains(&id)
}

// ============================================================================
// Event data structure
// ============================================================================

/// System event data
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Event {
    /// Event name/type
    pub name: String,
    /// Event payload
    pub payload: serde_json::Value,
    /// Event labels/tags
    #[serde(default)]
    pub labels: HashMap<String, String>,
    /// Timestamp in milliseconds
    pub timestamp: i64,
}

impl Event {
    /// Create a new event
    pub fn new(name: impl Into<String>, payload: serde_json::Value) -> Self {
        Self {
            name: name.into(),
            payload,
            labels: HashMap::new(),
            timestamp: chrono::Utc::now().timestamp_millis(),
        }
    }

    /// Add a label to the event
    pub fn with_label(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.labels.insert(key.into(), value.into());
        self
    }
}

// ============================================================================
// Notify data structure
// ============================================================================

/// Notify severity level
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum NotifySeverity {
    /// Informational notification
    Info,
    /// Warning notification
    Warning,
    /// Error notification
    Error,
    /// Critical notification
    Critical,
}

/// System notify data
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Notify {
    /// Notification name/type
    pub name: String,
    /// Notification severity
    pub severity: NotifySeverity,
    /// Notification message
    pub message: String,
    /// Notification labels/tags
    #[serde(default)]
    pub labels: HashMap<String, String>,
    /// Timestamp in milliseconds
    pub timestamp: i64,
}

impl Notify {
    /// Create a new notification
    pub fn new(
        name: impl Into<String>,
        severity: NotifySeverity,
        message: impl Into<String>,
    ) -> Self {
        Self {
            name: name.into(),
            severity,
            message: message.into(),
            labels: HashMap::new(),
            timestamp: chrono::Utc::now().timestamp_millis(),
        }
    }

    /// Add a label to the notification
    pub fn with_label(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.labels.insert(key.into(), value.into());
        self
    }
}

// ============================================================================
// Generic System Source - shared implementation for DLQ, Event, Notify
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
                                tracing::error!(
                                    "Failed to send {} message downstream (no receivers)",
                                    self.type_name
                                );
                                break;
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
// Notify Source - receives system notifications
// ============================================================================

/// System source that receives Notify messages from the notify channel
pub struct NotifySource(SystemSource<Notify>);

impl NotifySource {
    /// Create a new notify source with the given receiver
    pub fn new(receiver: Receiver<Notify>) -> Self {
        Self(SystemSource::new(NOTIFY_SOURCE_ID, "Notify", receiver))
    }
}

#[async_trait]
impl Source for NotifySource {
    fn id(&self) -> &str {
        NOTIFY_SOURCE_ID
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
        assert!(is_valid_system_source_id(NOTIFY_SOURCE_ID));
    }

    #[test]
    fn test_invalid_system_source_id() {
        assert!(!is_valid_system_source_id("unknown"));
        assert!(!is_valid_system_source_id("system::unknown"));
        assert!(!is_valid_system_source_id(""));
    }

    #[test]
    fn test_event_new() {
        let event = Event::new("test_event", serde_json::json!({"value": 42}));

        assert_eq!(event.name, "test_event");
        assert_eq!(event.payload["value"], 42);
        assert!(event.labels.is_empty());
        assert!(event.timestamp > 0);
    }

    #[test]
    fn test_event_with_label() {
        let event = Event::new("evt", serde_json::json!({}))
            .with_label("key1", "val1")
            .with_label("key2", "val2");

        assert_eq!(event.labels.get("key1"), Some(&"val1".to_string()));
        assert_eq!(event.labels.get("key2"), Some(&"val2".to_string()));
    }

    #[test]
    fn test_notify_new() {
        let notify = Notify::new("cpu_high", NotifySeverity::Warning, "CPU usage > 90%");

        assert_eq!(notify.name, "cpu_high");
        assert_eq!(notify.severity, NotifySeverity::Warning);
        assert_eq!(notify.message, "CPU usage > 90%");
        assert!(notify.labels.is_empty());
    }

    #[test]
    fn test_notify_with_label() {
        let notify = Notify::new("test", NotifySeverity::Info, "msg").with_label("host", "server1");

        assert_eq!(notify.labels.get("host"), Some(&"server1".to_string()));
    }

    #[test]
    fn test_notify_severity_serde() {
        let json = serde_json::to_string(&NotifySeverity::Critical).unwrap();
        assert_eq!(json, "\"critical\"");

        let severity: NotifySeverity = serde_json::from_str("\"warning\"").unwrap();
        assert_eq!(severity, NotifySeverity::Warning);
    }

    #[test]
    fn test_event_serialization() {
        let event = Event::new("test", serde_json::json!({"x": 1})).with_label("env", "prod");

        let json = serde_json::to_string(&event).unwrap();
        let parsed: Event = serde_json::from_str(&json).unwrap();

        assert_eq!(parsed.name, "test");
        assert_eq!(parsed.labels.get("env"), Some(&"prod".to_string()));
    }

    #[test]
    fn test_notify_serialization() {
        let notify = Notify::new("test", NotifySeverity::Error, "error msg");

        let json = serde_json::to_string(&notify).unwrap();
        let parsed: Notify = serde_json::from_str(&json).unwrap();

        assert_eq!(parsed.name, "test");
        assert_eq!(parsed.severity, NotifySeverity::Error);
    }
}

//! Internal source for receiving messages from internal channels
//!
//! Internal sources use built-in IDs that correspond to specific data structures:
//! - `dlq`: Dead Letter Queue source, receives failed messages
//! - `event`: Event source, receives internal system events
//! - `alert`: Alert source, receives alert messages

use std::collections::HashMap;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;

use crate::error::Result;
use crate::message::{DeadLetter, Message, SharedMessage};
use crate::source::Source;
use tokio::sync::mpsc::Receiver;

// ============================================================================
// Built-in internal source IDs
// ============================================================================

/// Built-in internal source ID for Dead Letter Queue
pub const DLQ_SOURCE_ID: &str = "internal::dlq";

/// Built-in internal source ID for events
pub const EVENT_SOURCE_ID: &str = "internal::event";

/// Built-in internal source ID for alerts
pub const ALERT_SOURCE_ID: &str = "internal::alert";

/// All valid internal source IDs
pub const VALID_INTERNAL_IDS: &[&str] = &[DLQ_SOURCE_ID, EVENT_SOURCE_ID, ALERT_SOURCE_ID];

/// Check if an ID is a valid internal source ID
pub fn is_valid_internal_id(id: &str) -> bool {
    VALID_INTERNAL_IDS.contains(&id)
}

// ============================================================================
// Event data structure
// ============================================================================

/// Internal event data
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
// DLQ Source - receives failed messages
// ============================================================================

/// Internal source that receives DeadLetter messages from the DLQ channel
pub struct DlqSource {
    receiver: tokio::sync::Mutex<Receiver<DeadLetter>>,
}

impl DlqSource {
    /// Create a new DLQ source with the given receiver
    pub fn new(receiver: Receiver<DeadLetter>) -> Self {
        Self {
            receiver: tokio::sync::Mutex::new(receiver),
        }
    }
}

#[async_trait]
impl Source for DlqSource {
    fn id(&self) -> &str {
        DLQ_SOURCE_ID
    }

    async fn run(
        &self,
        sender: broadcast::Sender<SharedMessage>,
        mut shutdown: broadcast::Receiver<()>,
    ) -> Result<()> {
        let mut receiver = self.receiver.lock().await;

        loop {
            tokio::select! {
                biased;

                _ = shutdown.recv() => {
                    tracing::info!("DLQ source shutting down");
                    break;
                }

                dead_letter = receiver.recv() => {
                    match dead_letter {
                        Some(dl) => {
                            let payload = serde_json::to_value(&dl)
                                .unwrap_or_else(|e| {
                                    serde_json::json!({
                                        "error": "Failed to serialize DeadLetter",
                                        "details": e.to_string()
                                    })
                                });

                            let message: SharedMessage =
                                std::sync::Arc::new(Message::new(DLQ_SOURCE_ID, payload));

                            if sender.send(message).is_err() {
                                tracing::error!("Failed to send DLQ message downstream (no receivers)");
                                break;
                            }
                        }
                        None => {
                            tracing::debug!("DLQ channel closed");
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
// Event Source - receives internal events
// ============================================================================

/// Internal source that receives Event messages from the event channel
pub struct EventSource {
    receiver: tokio::sync::Mutex<Receiver<Event>>,
}

impl EventSource {
    /// Create a new event source with the given receiver
    pub fn new(receiver: Receiver<Event>) -> Self {
        Self {
            receiver: tokio::sync::Mutex::new(receiver),
        }
    }
}

#[async_trait]
impl Source for EventSource {
    fn id(&self) -> &str {
        EVENT_SOURCE_ID
    }

    async fn run(
        &self,
        sender: broadcast::Sender<SharedMessage>,
        mut shutdown: broadcast::Receiver<()>,
    ) -> Result<()> {
        let mut receiver = self.receiver.lock().await;

        loop {
            tokio::select! {
                biased;

                _ = shutdown.recv() => {
                    tracing::info!("Event source shutting down");
                    break;
                }

                event = receiver.recv() => {
                    match event {
                        Some(e) => {
                            let payload = serde_json::to_value(&e)
                                .unwrap_or_else(|e| {
                                    serde_json::json!({
                                        "error": "Failed to serialize Event",
                                        "details": e.to_string()
                                    })
                                });

                            let message: SharedMessage =
                                std::sync::Arc::new(Message::new(EVENT_SOURCE_ID, payload));

                            if sender.send(message).is_err() {
                                tracing::error!("Failed to send event message downstream (no receivers)");
                                break;
                            }
                        }
                        None => {
                            tracing::debug!("Event channel closed");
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
// Alert data structure
// ============================================================================

/// Alert severity level
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum AlertSeverity {
    /// Informational alert
    Info,
    /// Warning alert
    Warning,
    /// Error alert
    Error,
    /// Critical alert
    Critical,
}

/// Internal alert data
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Alert {
    /// Alert name/type
    pub name: String,
    /// Alert severity
    pub severity: AlertSeverity,
    /// Alert message
    pub message: String,
    /// Alert labels/tags
    #[serde(default)]
    pub labels: HashMap<String, String>,
    /// Timestamp in milliseconds
    pub timestamp: i64,
}

impl Alert {
    /// Create a new alert
    pub fn new(
        name: impl Into<String>,
        severity: AlertSeverity,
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

    /// Add a label to the alert
    pub fn with_label(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.labels.insert(key.into(), value.into());
        self
    }
}

// ============================================================================
// Alert Source - receives internal alerts
// ============================================================================

/// Internal source that receives Alert messages from the alert channel
pub struct AlertSource {
    receiver: tokio::sync::Mutex<Receiver<Alert>>,
}

impl AlertSource {
    /// Create a new alert source with the given receiver
    pub fn new(receiver: Receiver<Alert>) -> Self {
        Self {
            receiver: tokio::sync::Mutex::new(receiver),
        }
    }
}

#[async_trait]
impl Source for AlertSource {
    fn id(&self) -> &str {
        ALERT_SOURCE_ID
    }

    async fn run(
        &self,
        sender: broadcast::Sender<SharedMessage>,
        mut shutdown: broadcast::Receiver<()>,
    ) -> Result<()> {
        let mut receiver = self.receiver.lock().await;

        loop {
            tokio::select! {
                biased;

                _ = shutdown.recv() => {
                    tracing::info!("Alert source shutting down");
                    break;
                }

                alert = receiver.recv() => {
                    match alert {
                        Some(a) => {
                            let payload = serde_json::to_value(&a)
                                .unwrap_or_else(|e| {
                                    serde_json::json!({
                                        "error": "Failed to serialize Alert",
                                        "details": e.to_string()
                                    })
                                });

                            let message: SharedMessage =
                                std::sync::Arc::new(Message::new(ALERT_SOURCE_ID, payload));

                            if sender.send(message).is_err() {
                                tracing::error!("Failed to send alert message downstream (no receivers)");
                                break;
                            }
                        }
                        None => {
                            tracing::debug!("Alert channel closed");
                            break;
                        }
                    }
                }
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_is_valid_internal_id() {
        assert!(is_valid_internal_id(DLQ_SOURCE_ID));
        assert!(is_valid_internal_id(EVENT_SOURCE_ID));
        assert!(is_valid_internal_id(ALERT_SOURCE_ID));
    }

    #[test]
    fn test_invalid_internal_id() {
        assert!(!is_valid_internal_id("unknown"));
        assert!(!is_valid_internal_id("internal::unknown"));
        assert!(!is_valid_internal_id(""));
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
    fn test_alert_new() {
        let alert = Alert::new("cpu_high", AlertSeverity::Warning, "CPU usage > 90%");

        assert_eq!(alert.name, "cpu_high");
        assert_eq!(alert.severity, AlertSeverity::Warning);
        assert_eq!(alert.message, "CPU usage > 90%");
        assert!(alert.labels.is_empty());
    }

    #[test]
    fn test_alert_with_label() {
        let alert = Alert::new("test", AlertSeverity::Info, "msg").with_label("host", "server1");

        assert_eq!(alert.labels.get("host"), Some(&"server1".to_string()));
    }

    #[test]
    fn test_alert_severity_serde() {
        let json = serde_json::to_string(&AlertSeverity::Critical).unwrap();
        assert_eq!(json, "\"critical\"");

        let severity: AlertSeverity = serde_json::from_str("\"warning\"").unwrap();
        assert_eq!(severity, AlertSeverity::Warning);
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
    fn test_alert_serialization() {
        let alert = Alert::new("test", AlertSeverity::Error, "error msg");

        let json = serde_json::to_string(&alert).unwrap();
        let parsed: Alert = serde_json::from_str(&json).unwrap();

        assert_eq!(parsed.name, "test");
        assert_eq!(parsed.severity, AlertSeverity::Error);
    }
}

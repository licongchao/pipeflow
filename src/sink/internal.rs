//! Internal sink for sending messages to internal source channels
//!
//! This sink sends pipeline messages to internal sources (DLQ, Event, Alert).
//! The message payload must already match the target type's schema - use a `remap`
//! step in your transform to convert data before sending to this sink.

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::engine::InternalChannels;
use crate::error::{Error, Result};
use crate::message::{DeadLetter, SharedMessage};
use crate::sink::Sink;
use crate::source::internal::{
    ALERT_SOURCE_ID, Alert, DLQ_SOURCE_ID, EVENT_SOURCE_ID, Event, VALID_INTERNAL_IDS,
};

/// Internal sink configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InternalSinkConfig {
    /// Target internal source ID (e.g., "internal::event", "internal::alert", "internal::dlq")
    pub target: String,
}

/// Internal sink that sends messages to internal source channels
#[derive(Debug)]
pub struct InternalSink {
    id: String,
    target: String,
    channels: InternalChannels,
}

impl InternalSink {
    /// Create a new internal sink
    ///
    /// # Arguments
    /// * `id` - Unique sink ID
    /// * `config` - Sink configuration with target internal source ID
    /// * `channels` - Internal channels to send messages to
    ///
    /// # Errors
    /// Returns an error if the target is not a valid internal source ID
    pub fn new(
        id: impl Into<String>,
        config: InternalSinkConfig,
        channels: InternalChannels,
    ) -> Result<Self> {
        let target = config.target;

        if !VALID_INTERNAL_IDS.contains(&target.as_str()) {
            return Err(Error::config(format!(
                "Invalid internal sink target '{}'. Valid targets are: {}",
                target,
                VALID_INTERNAL_IDS.join(", ")
            )));
        }

        let id = id.into();
        tracing::info!(id = %id, target = %target, "Created internal sink");

        Ok(Self {
            id,
            target,
            channels,
        })
    }
}

#[async_trait]
impl Sink for InternalSink {
    fn id(&self) -> &str {
        &self.id
    }

    async fn process(&self, msg: SharedMessage) -> Result<()> {
        let payload = &msg.payload;

        match self.target.as_str() {
            EVENT_SOURCE_ID => {
                let event: Event = serde_json::from_value(payload.clone()).map_err(|e| {
                    Error::config(format!(
                        "Failed to deserialize message payload as Event: {}. \
                         Use a remap step to transform data to Event schema: \
                         {{name: string, payload: any, labels?: object, timestamp: number (milliseconds)}}",
                        e
                    ))
                })?;
                self.channels.event.send(event).await.map_err(|e| {
                    Error::sink(format!("Failed to send to internal::event channel: {}", e))
                })?;
            }
            ALERT_SOURCE_ID => {
                let alert: Alert = serde_json::from_value(payload.clone()).map_err(|e| {
                    Error::config(format!(
                        "Failed to deserialize message payload as Alert: {}. \
                         Use a remap step to transform data to Alert schema: \
                         {{name: string, severity: string, message: string, labels?: object, timestamp: number (milliseconds)}}",
                        e
                    ))
                })?;
                self.channels.alert.send(alert).await.map_err(|e| {
                    Error::sink(format!("Failed to send to internal::alert channel: {}", e))
                })?;
            }
            DLQ_SOURCE_ID => {
                let dead_letter: DeadLetter =
                    serde_json::from_value(payload.clone()).map_err(|e| {
                        Error::config(format!(
                            "Failed to deserialize message payload as DeadLetter: {}. \
                         Use a remap step to transform data to DeadLetter schema.",
                            e
                        ))
                    })?;
                self.channels.dlq.send(dead_letter).await.map_err(|e| {
                    Error::sink(format!("Failed to send to internal::dlq channel: {}", e))
                })?;
            }
            _ => {
                // Should not happen due to validation in new()
                return Err(Error::config(format!(
                    "Unknown internal target: {}",
                    self.target
                )));
            }
        }

        tracing::debug!(sink_id = %self.id, target = %self.target, "Sent message to internal channel");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mock_channels() -> InternalChannels {
        let (dlq_tx, _) = tokio::sync::mpsc::channel(10);
        let (event_tx, _) = tokio::sync::mpsc::channel(10);
        let (alert_tx, _) = tokio::sync::mpsc::channel(10);
        InternalChannels {
            dlq: dlq_tx,
            event: event_tx,
            alert: alert_tx,
        }
    }

    #[test]
    fn test_config_deserialize() {
        let yaml = r#"target: "internal::event""#;
        let config: InternalSinkConfig = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(config.target, "internal::event");
    }

    #[test]
    fn test_new_valid_target_event() {
        let config = InternalSinkConfig {
            target: "internal::event".to_string(),
        };
        let sink = InternalSink::new("test", config, mock_channels());
        assert!(sink.is_ok());
        assert_eq!(sink.unwrap().id(), "test");
    }

    #[test]
    fn test_new_valid_target_alert() {
        let config = InternalSinkConfig {
            target: "internal::alert".to_string(),
        };
        let sink = InternalSink::new("test", config, mock_channels());
        assert!(sink.is_ok());
    }

    #[test]
    fn test_new_valid_target_dlq() {
        let config = InternalSinkConfig {
            target: "internal::dlq".to_string(),
        };
        let sink = InternalSink::new("test", config, mock_channels());
        assert!(sink.is_ok());
    }

    #[test]
    fn test_new_invalid_target() {
        let config = InternalSinkConfig {
            target: "internal::invalid".to_string(),
        };
        let result = InternalSink::new("test", config, mock_channels());
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("Invalid internal sink target"));
    }

    #[tokio::test]
    async fn test_process_event() {
        let (event_tx, mut event_rx) = tokio::sync::mpsc::channel(10);
        let (dlq_tx, _) = tokio::sync::mpsc::channel(10);
        let (alert_tx, _) = tokio::sync::mpsc::channel(10);

        let channels = InternalChannels {
            dlq: dlq_tx,
            event: event_tx,
            alert: alert_tx,
        };

        let config = InternalSinkConfig {
            target: "internal::event".to_string(),
        };
        let sink = InternalSink::new("test", config, channels).unwrap();

        // Create a valid Event payload
        let payload = serde_json::json!({
            "name": "test_event",
            "payload": {"data": 123},
            "labels": {},
            "timestamp": 1234567890
        });
        let msg = std::sync::Arc::new(crate::message::Message::new("source", payload));

        let result = sink.process(msg).await;
        assert!(result.is_ok());

        // Verify event was received
        let received = event_rx.try_recv().unwrap();
        assert_eq!(received.name, "test_event");
    }

    #[tokio::test]
    async fn test_process_invalid_event_payload() {
        let channels = mock_channels();
        let config = InternalSinkConfig {
            target: "internal::event".to_string(),
        };
        let sink = InternalSink::new("test", config, channels).unwrap();

        // Invalid payload (missing required fields)
        let payload = serde_json::json!({"invalid": "data"});
        let msg = std::sync::Arc::new(crate::message::Message::new("source", payload));

        let result = sink.process(msg).await;
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("Failed to deserialize"));
    }
}

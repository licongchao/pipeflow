//! Internal sink for sending messages to internal source channels
//!
//! This sink sends pipeline messages to internal sources (DLQ, Event, Alert).
//! Supports optional field mappings to transform incoming data to the target schema.
//!
//! # Usage
//!
//! Without mappings (payload must already match target schema):
//! ```yaml
//! sinks:
//!   - id: to_event
//!     type: internal
//!     config:
//!       target: internal::event
//! ```
//!
//! With mappings (transform data inline):
//! ```yaml
//! sinks:
//!   - id: to_event
//!     type: internal
//!     config:
//!       target: internal::event
//!       mappings:
//!         - from: "$.data.name"
//!           to: "$.name"
//!         - from: "$.data.content"
//!           to: "$.payload"
//!         - value: "$TIMESTAMP"
//!           to: "$.timestamp"
//! ```

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::engine::InternalChannels;
use crate::error::{Error, Result};
use crate::message::{DeadLetter, Message, SharedMessage};
use crate::sink::Sink;
use crate::source::internal::{
    ALERT_SOURCE_ID, Alert, DLQ_SOURCE_ID, EVENT_SOURCE_ID, Event, VALID_INTERNAL_IDS,
};
use crate::transform::value::{CompiledMapping, FieldMapping, ValueSource};

/// Internal sink configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InternalSinkConfig {
    /// Target internal source ID (e.g., "internal::event", "internal::alert", "internal::dlq")
    pub target: String,
    /// Optional field mappings to transform data to target schema
    #[serde(default)]
    pub mappings: Vec<FieldMapping>,
}

/// Internal sink that sends messages to internal source channels
pub struct InternalSink {
    id: String,
    target: String,
    channels: InternalChannels,
    /// Compiled mappings (if provided)
    mappings: Vec<CompiledMapping>,
}

impl std::fmt::Debug for InternalSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InternalSink")
            .field("id", &self.id)
            .field("target", &self.target)
            .field("mappings_count", &self.mappings.len())
            .finish()
    }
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

        // Compile mappings if provided
        let mappings = Self::compile_mappings(&config.mappings)?;

        let id = id.into();
        tracing::info!(
            id = %id,
            target = %target,
            mappings = mappings.len(),
            "Created internal sink"
        );

        Ok(Self {
            id,
            target,
            channels,
            mappings,
        })
    }

    fn compile_mappings(mappings: &[FieldMapping]) -> Result<Vec<CompiledMapping>> {
        mappings
            .iter()
            .map(|m| {
                m.compile()
                    .map_err(|e| Error::config(format!("Mapping to '{}': {}", m.to, e)))
            })
            .collect()
    }

    /// Apply mappings to build a new payload from the message
    fn apply_mappings(&self, msg: &Message) -> Value {
        let mut payload = Value::Object(serde_json::Map::new());

        for mapping in &self.mappings {
            let value = mapping.source.resolve(msg);
            // Match remap semantics: skip missing JsonPath/template values.
            if value.is_null() {
                if let ValueSource::JsonPath(_) = &mapping.source {
                    tracing::debug!(to = %mapping.to, "Source field not found, skipping mapping");
                    continue;
                }
                if let ValueSource::Template(_) = &mapping.source {
                    tracing::debug!(to = %mapping.to, "Template field missing, skipping mapping");
                    continue;
                }
            }

            mapping.to.set(&mut payload, value);
        }

        payload
    }
}

#[async_trait]
impl Sink for InternalSink {
    fn id(&self) -> &str {
        &self.id
    }

    async fn process(&self, msg: SharedMessage) -> Result<()> {
        // Build payload: use mappings if provided, otherwise use original payload
        let payload = if self.mappings.is_empty() {
            msg.payload.clone()
        } else {
            // Need to dereference Arc to get &Message for apply_mappings
            self.apply_mappings(&msg)
        };

        match self.target.as_str() {
            EVENT_SOURCE_ID => {
                let event: Event = serde_json::from_value(payload).map_err(|e| {
                    Error::config(format!(
                        "Failed to deserialize message payload as Event: {}. \
                         Use mappings or a remap step to transform data to Event schema: \
                         {{name: string, payload: any, labels?: object, timestamp: number (milliseconds)}}",
                        e
                    ))
                })?;
                self.channels.event.send(event).await.map_err(|e| {
                    Error::sink(format!("Failed to send to internal::event channel: {}", e))
                })?;
            }
            ALERT_SOURCE_ID => {
                let alert: Alert = serde_json::from_value(payload).map_err(|e| {
                    Error::config(format!(
                        "Failed to deserialize message payload as Alert: {}. \
                         Use mappings or a remap step to transform data to Alert schema: \
                         {{name: string, severity: string, message: string, labels?: object, timestamp: number (milliseconds)}}",
                        e
                    ))
                })?;
                self.channels.alert.send(alert).await.map_err(|e| {
                    Error::sink(format!("Failed to send to internal::alert channel: {}", e))
                })?;
            }
            DLQ_SOURCE_ID => {
                let dead_letter: DeadLetter = serde_json::from_value(payload).map_err(|e| {
                    Error::config(format!(
                        "Failed to deserialize message payload as DeadLetter: {}. \
                         Use mappings or a remap step to transform data to DeadLetter schema.",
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
        assert!(config.mappings.is_empty());
    }

    #[test]
    fn test_config_deserialize_with_mappings() {
        let yaml = r#"
target: "internal::event"
mappings:
  - from: "$.data.name"
    to: "$.name"
  - value: "$TIMESTAMP"
    to: "$.timestamp"
"#;
        let config: InternalSinkConfig = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(config.target, "internal::event");
        assert_eq!(config.mappings.len(), 2);
    }

    #[test]
    fn test_new_valid_target_event() {
        let config = InternalSinkConfig {
            target: "internal::event".to_string(),
            mappings: vec![],
        };
        let sink = InternalSink::new("test", config, mock_channels());
        assert!(sink.is_ok());
        assert_eq!(sink.unwrap().id(), "test");
    }

    #[test]
    fn test_new_valid_target_alert() {
        let config = InternalSinkConfig {
            target: "internal::alert".to_string(),
            mappings: vec![],
        };
        let sink = InternalSink::new("test", config, mock_channels());
        assert!(sink.is_ok());
    }

    #[test]
    fn test_new_valid_target_dlq() {
        let config = InternalSinkConfig {
            target: "internal::dlq".to_string(),
            mappings: vec![],
        };
        let sink = InternalSink::new("test", config, mock_channels());
        assert!(sink.is_ok());
    }

    #[test]
    fn test_new_invalid_target() {
        let config = InternalSinkConfig {
            target: "internal::invalid".to_string(),
            mappings: vec![],
        };
        let result = InternalSink::new("test", config, mock_channels());
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("Invalid internal sink target"));
    }

    #[test]
    fn test_new_with_valid_mappings() {
        let config = InternalSinkConfig {
            target: "internal::event".to_string(),
            mappings: vec![
                FieldMapping {
                    from: Some("$.name".to_string()),
                    value: None,
                    to: "$.name".to_string(),
                },
                FieldMapping {
                    from: None,
                    value: Some(serde_json::json!("$TIMESTAMP")),
                    to: "$.timestamp".to_string(),
                },
            ],
        };
        let sink = InternalSink::new("test", config, mock_channels());
        assert!(sink.is_ok());
        assert_eq!(sink.unwrap().mappings.len(), 2);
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
            mappings: vec![],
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
    async fn test_process_event_with_mappings() {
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
            mappings: vec![
                FieldMapping {
                    from: Some("$.event_name".to_string()),
                    value: None,
                    to: "$.name".to_string(),
                },
                FieldMapping {
                    from: Some("$.data".to_string()),
                    value: None,
                    to: "$.payload".to_string(),
                },
                FieldMapping {
                    from: None,
                    value: Some(serde_json::json!(1234567890)),
                    to: "$.timestamp".to_string(),
                },
            ],
        };
        let sink = InternalSink::new("test", config, channels).unwrap();

        // Create payload that needs mapping
        let payload = serde_json::json!({
            "event_name": "mapped_event",
            "data": {"key": "value"}
        });
        let msg = std::sync::Arc::new(crate::message::Message::new("source", payload));

        let result = sink.process(msg).await;
        assert!(result.is_ok(), "Process failed: {:?}", result.err());

        // Verify event was received with mapped fields
        let received = event_rx.try_recv().unwrap();
        assert_eq!(received.name, "mapped_event");
        assert_eq!(received.payload["key"], "value");
    }

    #[tokio::test]
    async fn test_process_invalid_event_payload() {
        let channels = mock_channels();
        let config = InternalSinkConfig {
            target: "internal::event".to_string(),
            mappings: vec![],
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

use std::collections::HashMap;
use std::sync::Arc;

use serde_json::{Map, Value};
use tokio::sync::mpsc;

use crate::common::message::Message;
use crate::common::types::{Audit, Event, Severity};
use crate::config::SystemConfig;
use crate::error::{Error, Result};
use crate::sink::Sink;
use crate::source::Source;
use crate::source::system::{AUDIT_SOURCE_ID, DLQ_SOURCE_ID, EVENT_SOURCE_ID};

use super::PipelineMetrics;

/// Maximum chain depth to prevent infinite DLQ loops.
pub const MAX_CHAIN_DEPTH: u8 = 8;

/// Check if a message should be routed to DLQ.
///
/// Returns false if:
/// - The message originated from DLQ (prevents feedback loops)
/// - The message has exceeded the maximum chain depth
pub fn should_route_to_dlq(msg: &Message) -> bool {
    msg.meta.source_node != DLQ_SOURCE_ID && msg.meta.chain_depth < MAX_CHAIN_DEPTH
}

/// Create a copy of the message with incremented chain depth.
pub fn bump_chain_depth(msg: &Message) -> Message {
    let mut updated = msg.clone();
    updated.meta.chain_depth = updated.meta.chain_depth.saturating_add(1);
    updated
}

/// Handles to send messages to system sources.
#[derive(Clone, Debug)]
pub struct SystemChannels {
    /// Sender for Dead Letter Queue - receives original failed messages.
    pub dlq: mpsc::Sender<Message>,
    /// Sender for system events - receives structured error/event data.
    pub event: mpsc::Sender<Event>,
    /// Sender for audit records - receives operation audit data.
    pub audit: mpsc::Sender<Audit>,
}

impl SystemChannels {
    /// Try to send an audit record without awaiting.
    pub fn try_send_audit(&self, audit: Audit) -> bool {
        self.audit.try_send(audit).is_ok()
    }

    /// Send an audit record and ignore channel closure.
    pub async fn send_audit(&self, audit: Audit) {
        let _ = self.audit.send(audit).await;
    }

    /// Try to send a system event without awaiting.
    pub fn try_send_event(&self, event: Event) -> bool {
        self.event.try_send(event).is_ok()
    }

    /// Send a system event and ignore channel closure.
    pub async fn send_event(&self, event: Event) {
        let _ = self.event.send(event).await;
    }

    /// Send a message to the DLQ and ignore channel closure.
    pub async fn send_dlq(&self, msg: Message) {
        let _ = self.dlq.send(msg).await;
    }
}

pub(crate) fn format_error_summary(
    node_id: &str,
    node_type: &str,
    operation: Option<&str>,
    message_id: Option<&str>,
    steps: Option<&str>,
    error: &str,
) -> String {
    let operation = operation.unwrap_or(node_type);
    let steps = match steps {
        Some(steps) if !steps.is_empty() => Some(steps),
        _ => None,
    };
    let mut summary = format!("[{}:{}] {} failed", node_type, node_id, operation);
    let mut extras = Vec::new();
    if let Some(message_id) = message_id {
        extras.push(format!("msg_id={}", message_id));
    }
    if let Some(steps) = steps {
        extras.push(format!("steps={}", steps));
    }
    if !extras.is_empty() {
        summary.push_str(" (");
        summary.push_str(&extras.join(","));
        summary.push(')');
    }
    summary.push_str(": ");
    summary.push_str(error);
    summary
}

pub(crate) fn build_error_event_payload(
    node_id: &str,
    node_type: &str,
    operation: Option<&str>,
    error: &str,
    message: Option<&Message>,
    steps: Option<&str>,
) -> Value {
    let message_id = message.map(|msg| msg.meta.id.to_string());
    let summary = format_error_summary(
        node_id,
        node_type,
        operation,
        message_id.as_deref(),
        steps,
        error,
    );

    let mut payload = Map::new();
    payload.insert("error".to_string(), Value::String(error.to_string()));
    payload.insert("summary".to_string(), Value::String(summary));
    payload.insert("node_id".to_string(), Value::String(node_id.to_string()));
    payload.insert(
        "node_type".to_string(),
        Value::String(node_type.to_string()),
    );

    if let Some(operation) = operation {
        payload.insert(
            "operation".to_string(),
            Value::String(operation.to_string()),
        );
    }
    if let Some(steps) = steps
        && !steps.is_empty()
    {
        payload.insert("steps".to_string(), Value::String(steps.to_string()));
    }
    if let Some(msg) = message {
        payload.insert(
            "message_id".to_string(),
            Value::String(msg.meta.id.to_string()),
        );
        payload.insert(
            "source_node".to_string(),
            Value::String(msg.meta.source_node.clone()),
        );
        payload.insert(
            "chain_depth".to_string(),
            Value::Number(serde_json::Number::from(msg.meta.chain_depth as u64)),
        );
        if let Some(correlation_id) = msg.meta.correlation_id {
            payload.insert(
                "correlation_id".to_string(),
                Value::String(correlation_id.to_string()),
            );
        }
    }

    Value::Object(payload)
}

pub fn make_audit_success(
    node_id: &str,
    node_type: &str,
    operation: &str,
    message_id: Option<&str>,
    duration_ms: u64,
) -> Audit {
    let mut audit = Audit::new(node_id, node_type, operation).success(duration_ms);
    if let Some(message_id) = message_id {
        audit = audit.with_message_id(message_id);
    }
    audit
}

pub fn make_audit_failure(
    node_id: &str,
    node_type: &str,
    operation: &str,
    message_id: Option<&str>,
    duration_ms: u64,
    error: &str,
) -> Audit {
    let mut audit = Audit::new(node_id, node_type, operation).failure(duration_ms, error);
    if let Some(message_id) = message_id {
        audit = audit.with_message_id(message_id);
    }
    audit
}

/// Route a processing error to system channels (Event + DLQ).
#[allow(clippy::too_many_arguments)]
pub async fn route_error_to_system(
    channels: &SystemChannels,
    metrics: &PipelineMetrics,
    node_id: &str,
    node_type: &str,
    operation: Option<&str>,
    steps: Option<&str>,
    error: &str,
    msg: &Message,
) {
    let payload = build_error_event_payload(node_id, node_type, operation, error, Some(msg), steps);
    let event = Event::new(format!("{}_error", node_type), payload)
        .with_severity(Severity::Error)
        .with_label("node_id", node_id)
        .with_label("node_type", node_type);
    channels.send_event(event).await;

    if should_route_to_dlq(msg) {
        channels.send_dlq(bump_chain_depth(msg)).await;
        metrics.record_dlq();
    }
}

/// Route a buffer overflow event to system channels (Event + Audit).
///
/// Records both an Event (Critical severity) and an Audit (failure) for consistency.
pub async fn route_overflow_to_system(
    channels: &SystemChannels,
    node_id: &str,
    node_type: &str,
    dropped_count: u64,
) {
    let error_msg = format!("{} messages dropped due to buffer overflow", dropped_count);
    let mut payload = match build_error_event_payload(
        node_id,
        node_type,
        Some("buffer_overflow"),
        &error_msg,
        None,
        None,
    ) {
        Value::Object(map) => map,
        _ => Map::new(),
    };
    payload.insert(
        "dropped_count".to_string(),
        Value::Number(serde_json::Number::from(dropped_count)),
    );

    // 1. Record Event (Critical severity for buffer overflow)
    let event = Event::new("buffer_overflow", Value::Object(payload))
        .with_severity(Severity::Critical)
        .with_label("node_id", node_id)
        .with_label("node_type", node_type);
    channels.send_event(event).await;

    // 2. Record Audit (failure, consistent with error handling)
    let mut audit = Audit::new(node_id, node_type, "buffer_overflow").failure(0, &error_msg);
    audit
        .labels
        .insert("dropped_count".to_string(), dropped_count.to_string());
    channels.send_audit(audit).await;
}

pub fn build_system_source(
    source_id: &str,
    pending_system_receivers: &mut HashMap<String, Box<dyn std::any::Any + Send>>,
) -> Result<Arc<dyn Source>> {
    use crate::source::system::{AuditSource, DlqSource, EventSource, is_valid_system_source_id};
    use tokio::sync::mpsc::Receiver;

    if !is_valid_system_source_id(source_id) {
        return Err(Error::config(format!(
            "Invalid system source ID '{}'",
            source_id
        )));
    }

    let receiver = pending_system_receivers.remove(source_id).ok_or_else(|| {
        Error::config(format!(
            "System receiver for '{}' not found. This may indicate a duplicate source ID.",
            source_id
        ))
    })?;

    match source_id {
        DLQ_SOURCE_ID => {
            let rx = receiver
                .downcast::<Receiver<Message>>()
                .map_err(|_| Error::config("Failed to downcast DLQ receiver"))?;
            Ok(Arc::new(DlqSource::new(*rx)) as Arc<dyn Source>)
        }
        EVENT_SOURCE_ID => {
            let rx = receiver
                .downcast::<Receiver<Event>>()
                .map_err(|_| Error::config("Failed to downcast Event receiver"))?;
            Ok(Arc::new(EventSource::new(*rx)) as Arc<dyn Source>)
        }
        AUDIT_SOURCE_ID => {
            let rx = receiver
                .downcast::<Receiver<Audit>>()
                .map_err(|_| Error::config("Failed to downcast Audit receiver"))?;
            Ok(Arc::new(AuditSource::new(*rx)) as Arc<dyn Source>)
        }
        _ => Err(Error::config(format!(
            "Unknown system source ID: {}",
            source_id
        ))),
    }
}

/// Build a system sink if it's enabled.
///
/// Returns `None` if the sink is disabled via configuration.
pub async fn build_system_sink(
    sink_id: &str,
    system_config: &SystemConfig,
) -> Result<Option<Arc<dyn Sink>>> {
    use crate::sink::system::{SystemSink, is_valid_system_sink_id};

    if !is_valid_system_sink_id(sink_id) {
        return Err(Error::config(format!(
            "Invalid system sink ID '{}'",
            sink_id
        )));
    }

    // Check if the sink is enabled
    if !system_config.sinks.is_enabled(sink_id) {
        tracing::info!(sink_id = %sink_id, "System sink disabled by configuration");
        return Ok(None);
    }

    let sink = SystemSink::new(
        sink_id,
        system_config.data_dir(),
        Some(&system_config.sinks),
    )
    .await?;
    Ok(Some(Arc::new(sink) as Arc<dyn Sink>))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::message::Message;
    use crate::common::types::{Audit, Event};

    #[tokio::test]
    async fn test_audit_overflow_redundancy() {
        let (dlq_tx, _dlq_rx) = mpsc::channel::<Message>(10);
        let (event_tx, _event_rx) = mpsc::channel::<Event>(10);
        let (audit_tx, mut audit_rx) = mpsc::channel::<Audit>(10);

        let channels = SystemChannels {
            dlq: dlq_tx,
            event: event_tx,
            audit: audit_tx,
        };

        route_overflow_to_system(&channels, "test_node", "transform", 100).await;

        let audit = audit_rx.recv().await.expect("Should receive audit");

        // Verification: "error_summary" should NOT be in labels
        assert!(
            !audit.labels.contains_key("error_summary"),
            "Audit labels should not contain redundant 'error_summary'"
        );

        // It should still have dropped_count
        assert_eq!(audit.labels.get("dropped_count"), Some(&"100".to_string()));
    }
}

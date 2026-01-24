use std::sync::Arc;

use serde_json::{Map, Value};
use tokio::sync::mpsc;

use crate::common::message::{Message, SharedMessage};
use crate::common::types::{Audit, Event, Metric, Notify, Severity};
use crate::internal::{
    INTERNAL_AUDIT_ID, INTERNAL_DLQ_ID, INTERNAL_EVENT_ID, INTERNAL_METRIC_ID, INTERNAL_NOTIFY_ID,
};

use super::PipelineMetrics;

/// Maximum chain depth to prevent infinite DLQ loops.
pub const MAX_CHAIN_DEPTH: u8 = 8;

/// Check if a message should be routed to DLQ.
///
/// Returns false if:
/// - The message originated from DLQ (prevents feedback loops)
/// - The message has exceeded the maximum chain depth
pub fn should_route_to_dlq(msg: &Message) -> bool {
    msg.meta.source_node != INTERNAL_DLQ_ID && msg.meta.chain_depth < MAX_CHAIN_DEPTH
}

/// Create a copy of the message with incremented chain depth.
pub fn bump_chain_depth(msg: &Message) -> Message {
    let mut updated = msg.clone();
    updated.meta.chain_depth = updated.meta.chain_depth.saturating_add(1);
    updated
}

/// Handles to send messages to internal channels.
#[derive(Clone, Debug)]
pub struct SystemChannels {
    /// Sender for Dead Letter Queue - receives original failed messages.
    pub dlq: mpsc::Sender<SharedMessage>,
    /// Sender for system events - receives structured error/event data.
    pub event: mpsc::Sender<SharedMessage>,
    /// Sender for audit records - receives operation audit data.
    pub audit: mpsc::Sender<SharedMessage>,
    /// Sender for notify records.
    pub notify: mpsc::Sender<SharedMessage>,
    /// Sender for metric records.
    pub metric: mpsc::Sender<SharedMessage>,
}

impl SystemChannels {
    fn build_internal_message(id: &str, payload: serde_json::Value) -> SharedMessage {
        Arc::new(Message::new(id, payload))
    }

    /// Try to send an audit record without awaiting.
    pub fn try_send_audit(&self, audit: Audit) -> bool {
        let payload = serde_json::to_value(&audit).unwrap_or_else(
            |e| serde_json::json!({"error": "audit_serialize_failed", "details": e.to_string()}),
        );
        let msg = Self::build_internal_message(INTERNAL_AUDIT_ID, payload);
        self.audit.try_send(msg).is_ok()
    }

    /// Send an audit record and ignore channel closure.
    pub async fn send_audit(&self, audit: Audit) {
        let payload = serde_json::to_value(&audit).unwrap_or_else(
            |e| serde_json::json!({"error": "audit_serialize_failed", "details": e.to_string()}),
        );
        let msg = Self::build_internal_message(INTERNAL_AUDIT_ID, payload);
        let _ = self.audit.send(msg).await;
    }

    /// Try to send a system event without awaiting.
    pub fn try_send_event(&self, event: Event) -> bool {
        let payload = serde_json::to_value(&event).unwrap_or_else(
            |e| serde_json::json!({"error": "event_serialize_failed", "details": e.to_string()}),
        );
        let msg = Self::build_internal_message(INTERNAL_EVENT_ID, payload);
        self.event.try_send(msg).is_ok()
    }

    /// Send a system event and ignore channel closure.
    pub async fn send_event(&self, event: Event) {
        let payload = serde_json::to_value(&event).unwrap_or_else(
            |e| serde_json::json!({"error": "event_serialize_failed", "details": e.to_string()}),
        );
        let msg = Self::build_internal_message(INTERNAL_EVENT_ID, payload);
        let _ = self.event.send(msg).await;
    }

    /// Try to send a notify record without awaiting.
    pub fn try_send_notify(&self, notify: Notify) -> bool {
        let payload = serde_json::to_value(&notify).unwrap_or_else(
            |e| serde_json::json!({"error": "notify_serialize_failed", "details": e.to_string()}),
        );
        let msg = Self::build_internal_message(INTERNAL_NOTIFY_ID, payload);
        self.notify.try_send(msg).is_ok()
    }

    /// Send a notify record and ignore channel closure.
    pub async fn send_notify(&self, notify: Notify) {
        let payload = serde_json::to_value(&notify).unwrap_or_else(
            |e| serde_json::json!({"error": "notify_serialize_failed", "details": e.to_string()}),
        );
        let msg = Self::build_internal_message(INTERNAL_NOTIFY_ID, payload);
        let _ = self.notify.send(msg).await;
    }

    /// Try to send a metric record without awaiting.
    pub fn try_send_metric(&self, metric: Metric) -> bool {
        let payload = serde_json::to_value(&metric).unwrap_or_else(
            |e| serde_json::json!({"error": "metric_serialize_failed", "details": e.to_string()}),
        );
        let msg = Self::build_internal_message(INTERNAL_METRIC_ID, payload);
        self.metric.try_send(msg).is_ok()
    }

    /// Send a metric record and ignore channel closure.
    pub async fn send_metric(&self, metric: Metric) {
        let payload = serde_json::to_value(&metric).unwrap_or_else(
            |e| serde_json::json!({"error": "metric_serialize_failed", "details": e.to_string()}),
        );
        let msg = Self::build_internal_message(INTERNAL_METRIC_ID, payload);
        let _ = self.metric.send(msg).await;
    }

    /// Send a message to the DLQ and ignore channel closure.
    pub async fn send_dlq(&self, msg: Message) {
        let payload = serde_json::to_value(&msg).unwrap_or_else(
            |e| serde_json::json!({"error": "dlq_serialize_failed", "details": e.to_string()}),
        );
        let wrapper = Self::build_internal_message(INTERNAL_DLQ_ID, payload);
        let _ = self.dlq.send(wrapper).await;
    }

    /// Try to send a message to the DLQ without awaiting.
    pub fn try_send_dlq(&self, msg: Message) -> bool {
        let payload = serde_json::to_value(&msg).unwrap_or_else(
            |e| serde_json::json!({"error": "dlq_serialize_failed", "details": e.to_string()}),
        );
        let wrapper = Self::build_internal_message(INTERNAL_DLQ_ID, payload);
        self.dlq.try_send(wrapper).is_ok()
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

#[derive(Debug, Clone, Copy, Default)]
pub struct SystemRouteSuppress {
    pub event: bool,
    pub audit: bool,
    pub dlq: bool,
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
    suppress: SystemRouteSuppress,
) {
    if !suppress.event {
        let payload =
            build_error_event_payload(node_id, node_type, operation, error, Some(msg), steps);
        let event = Event::new(format!("{}_error", node_type), payload)
            .with_severity(Severity::Error)
            .with_label("node_id", node_id)
            .with_label("node_type", node_type);
        channels.send_event(event).await;
    }

    if !suppress.dlq && should_route_to_dlq(msg) {
        channels.send_dlq(bump_chain_depth(msg)).await;
        metrics.record_dlq();
    }
}

fn build_overflow_records(node_id: &str, node_type: &str, dropped_count: u64) -> (Event, Audit) {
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

    // 2. Record Audit (failure, consistent with error handling)
    let mut audit = Audit::new(node_id, node_type, "buffer_overflow").failure(0, &error_msg);
    audit
        .labels
        .insert("dropped_count".to_string(), dropped_count.to_string());
    (event, audit)
}

/// Route a buffer overflow event to system channels (Event + Audit).
///
/// Records both an Event (Critical severity) and an Audit (failure) for consistency.
#[allow(dead_code)]
pub async fn route_overflow_to_system(
    channels: &SystemChannels,
    node_id: &str,
    node_type: &str,
    dropped_count: u64,
    suppress: SystemRouteSuppress,
) {
    let (event, audit) = build_overflow_records(node_id, node_type, dropped_count);
    if !suppress.event {
        channels.send_event(event).await;
    }
    if !suppress.audit {
        channels.send_audit(audit).await;
    }
}

pub fn try_route_overflow_to_system(
    channels: &SystemChannels,
    node_id: &str,
    node_type: &str,
    dropped_count: u64,
    suppress: SystemRouteSuppress,
) {
    let (event, audit) = build_overflow_records(node_id, node_type, dropped_count);
    if !suppress.event {
        let _ = channels.try_send_event(event);
    }
    if !suppress.audit {
        let _ = channels.try_send_audit(audit);
    }
}

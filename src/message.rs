//! Message types for the pipeline

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use uuid::Uuid;

/// Message flowing through the pipeline
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Message {
    /// Message metadata
    pub meta: MessageMeta,
    /// Message payload as JSON
    pub payload: serde_json::Value,
}

/// Metadata attached to every message
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MessageMeta {
    /// Unique message identifier (UUIDv7 for time-ordering)
    pub id: Uuid,
    /// Unix timestamp in milliseconds when message was created
    pub timestamp: i64,
    /// Source node ID that produced this message
    pub source_node: String,
    /// Optional correlation ID for tracing message chains
    pub correlation_id: Option<Uuid>,
    /// Chain depth to prevent infinite loops in internal routing
    pub chain_depth: u8,
    /// Custom key-value tags
    #[serde(default)]
    pub tags: HashMap<String, String>,
}

impl Message {
    /// Create a new message with the given source node and payload
    pub fn new(source_node: impl Into<String>, payload: serde_json::Value) -> Self {
        Self {
            meta: MessageMeta::new(source_node),
            payload,
        }
    }

    /// Create a derived message with correlation to this message
    pub fn derive(&self, source_node: impl Into<String>, payload: serde_json::Value) -> Self {
        Self {
            meta: MessageMeta {
                id: Uuid::now_v7(),
                timestamp: chrono::Utc::now().timestamp_millis(),
                source_node: source_node.into(),
                correlation_id: Some(self.meta.id),
                chain_depth: self.meta.chain_depth + 1,
                tags: HashMap::new(),
            },
            payload,
        }
    }
}

impl MessageMeta {
    /// Create new metadata for a source node
    pub fn new(source_node: impl Into<String>) -> Self {
        Self {
            id: Uuid::now_v7(),
            timestamp: chrono::Utc::now().timestamp_millis(),
            source_node: source_node.into(),
            correlation_id: None,
            chain_depth: 0,
            tags: HashMap::new(),
        }
    }

    /// Add a tag to the metadata
    pub fn with_tag(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.tags.insert(key.into(), value.into());
        self
    }
}

/// Node type for error reporting
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum NodeType {
    /// Source node
    Source,
    /// Transform node
    Transform,
    /// Sink node
    Sink,
}

/// Error message written to the Dead Letter Queue
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeadLetter {
    /// Original message that failed
    pub original: Message,
    /// Error description
    pub error: String,
    /// Node ID where the error occurred
    pub node_id: String,
    /// Type of node where the error occurred
    pub node_type: NodeType,
    /// Timestamp when the error occurred
    pub timestamp: i64,
    /// Number of retry attempts
    pub retry_count: u32,
}

impl DeadLetter {
    /// Create a new dead letter from a failed message
    pub fn new(
        original: Message,
        error: impl Into<String>,
        node_id: impl Into<String>,
        node_type: NodeType,
    ) -> Self {
        Self {
            original,
            error: error.into(),
            node_id: node_id.into(),
            node_type,
            timestamp: chrono::Utc::now().timestamp_millis(),
            retry_count: 0,
        }
    }

    /// Create a dead letter for chain depth exceeded
    pub fn chain_depth_exceeded(original: Message, node_id: impl Into<String>) -> Self {
        Self::new(
            original,
            "Maximum chain depth exceeded",
            node_id,
            NodeType::Source,
        )
    }
}

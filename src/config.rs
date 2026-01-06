//! Pipeline configuration parsing

use serde::{Deserialize, Serialize};
use std::collections::HashMap;

use crate::channel::BackpressureStrategy;
use crate::error::Result;

/// Root pipeline configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PipelineConfig {
    /// Pipeline name
    pub name: String,
    /// Pipeline version
    #[serde(default = "default_version")]
    pub version: String,
    /// Channel configuration
    #[serde(default)]
    pub channel: ChannelConfig,
    /// Dead letter queue configuration
    #[serde(default)]
    pub dead_letter: DeadLetterConfig,
    /// Source definitions
    #[serde(default)]
    pub sources: Vec<SourceConfig>,
    /// Transform definitions
    #[serde(default)]
    pub transforms: Vec<TransformConfig>,
    /// Sink definitions
    #[serde(default)]
    pub sinks: Vec<SinkConfig>,
}

fn default_version() -> String {
    "1.0".to_string()
}

impl PipelineConfig {
    /// Load configuration from a YAML string
    pub fn from_yaml(yaml: &str) -> Result<Self> {
        Ok(serde_yaml::from_str(yaml)?)
    }

    /// Load configuration from a file
    pub fn from_file(path: impl AsRef<std::path::Path>) -> Result<Self> {
        let content = std::fs::read_to_string(path)?;
        Self::from_yaml(&content)
    }
}

/// Channel configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChannelConfig {
    /// Buffer capacity
    #[serde(default = "default_capacity")]
    pub capacity: usize,
    /// Backpressure strategy
    #[serde(default)]
    pub strategy: BackpressureStrategyConfig,
}

fn default_capacity() -> usize {
    1024
}

impl Default for ChannelConfig {
    fn default() -> Self {
        Self {
            capacity: default_capacity(),
            strategy: BackpressureStrategyConfig::default(),
        }
    }
}

/// Backpressure strategy configuration
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BackpressureStrategyConfig {
    /// Block sender
    #[default]
    Block,
    /// Drop oldest
    DropOldest,
}

impl From<BackpressureStrategyConfig> for BackpressureStrategy {
    fn from(config: BackpressureStrategyConfig) -> Self {
        match config {
            BackpressureStrategyConfig::Block => BackpressureStrategy::Block,
            BackpressureStrategyConfig::DropOldest => BackpressureStrategy::DropOldest,
        }
    }
}

/// Dead letter queue configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeadLetterConfig {
    /// Enable DLQ
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Default sink configuration
    #[serde(default)]
    pub default_sink: DeadLetterSinkConfig,
}

fn default_true() -> bool {
    true
}

impl Default for DeadLetterConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            default_sink: DeadLetterSinkConfig::default(),
        }
    }
}

/// Default DLQ sink configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeadLetterSinkConfig {
    /// Sink type (default: file)
    #[serde(rename = "type", default = "default_file_type")]
    pub sink_type: String,
    /// File path
    #[serde(default = "default_dlq_path")]
    pub path: String,
}

fn default_file_type() -> String {
    "file".to_string()
}

fn default_dlq_path() -> String {
    "./dead_letters.jsonl".to_string()
}

impl Default for DeadLetterSinkConfig {
    fn default() -> Self {
        Self {
            sink_type: default_file_type(),
            path: default_dlq_path(),
        }
    }
}

/// Source configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SourceConfig {
    /// Unique source ID
    pub id: String,
    /// Source type
    #[serde(rename = "type")]
    pub source_type: String,
    /// Source-specific configuration
    #[serde(default)]
    pub config: HashMap<String, serde_yaml::Value>,
}

/// Transform configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransformConfig {
    /// Unique transform ID
    pub id: String,
    /// Transform type
    #[serde(rename = "type")]
    pub transform_type: String,
    /// Input node ID
    pub input: String,
    /// Transform-specific configuration
    #[serde(default)]
    pub config: HashMap<String, serde_yaml::Value>,
}

/// Sink configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SinkConfig {
    /// Unique sink ID
    pub id: String,
    /// Sink type
    #[serde(rename = "type")]
    pub sink_type: String,
    /// Input node ID
    pub input: String,
    /// Buffer configuration
    #[serde(default)]
    pub buffer: Option<BufferConfig>,
    /// Sink-specific configuration
    #[serde(default)]
    pub config: HashMap<String, serde_yaml::Value>,
}

/// Buffer configuration for sinks
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BufferConfig {
    /// Buffer type
    #[serde(rename = "type", default = "default_memory_type")]
    pub buffer_type: String,
    /// File path for disk buffer
    pub path: Option<String>,
    /// Maximum size in MB
    pub max_size_mb: Option<usize>,
}

fn default_memory_type() -> String {
    "memory".to_string()
}

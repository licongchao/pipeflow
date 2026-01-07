//! Console sink for printing messages to stdout
//!
//! Formats and prints pipeline messages to the console for debugging and monitoring.

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::error::Result;
use crate::message::SharedMessage;
use crate::sink::Sink;

/// Output format for the console sink
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OutputFormat {
    /// Pretty-printed JSON with indentation
    #[default]
    Pretty,
    /// Compact single-line JSON
    Json,
}

/// Console sink configuration
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ConsoleSinkConfig {
    /// Output format
    #[serde(default)]
    pub format: OutputFormat,
}

/// Console sink that prints messages to stdout
pub struct ConsoleSink {
    id: String,
    config: ConsoleSinkConfig,
}

impl ConsoleSink {
    /// Create a new console sink
    pub fn new(id: impl Into<String>, config: ConsoleSinkConfig) -> Self {
        Self {
            id: id.into(),
            config,
        }
    }
}

#[async_trait]
impl Sink for ConsoleSink {
    fn id(&self) -> &str {
        &self.id
    }

    async fn process(&self, msg: SharedMessage) -> Result<()> {
        let output = match self.config.format {
            OutputFormat::Pretty => {
                serde_json::to_string_pretty(msg.as_ref()).unwrap_or_else(|_| format!("{:?}", msg))
            }
            OutputFormat::Json => {
                serde_json::to_string(msg.as_ref()).unwrap_or_else(|_| format!("{:?}", msg))
            }
        };

        println!("{}", output);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_config_default() {
        let cfg = ConsoleSinkConfig::default();
        assert_eq!(cfg.format, OutputFormat::Pretty);
    }

    #[test]
    fn test_new() {
        let sink = ConsoleSink::new("test_sink", ConsoleSinkConfig::default());
        assert_eq!(sink.id(), "test_sink");
    }

    #[test]
    fn test_config_deserialize_default() {
        let yaml = "{}";
        let cfg: ConsoleSinkConfig = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(cfg.format, OutputFormat::Pretty);
    }

    #[test]
    fn test_config_deserialize_json_format() {
        let yaml = "format: json";
        let cfg: ConsoleSinkConfig = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(cfg.format, OutputFormat::Json);
    }

    #[test]
    fn test_config_deserialize_pretty_format() {
        let yaml = "format: pretty";
        let cfg: ConsoleSinkConfig = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(cfg.format, OutputFormat::Pretty);
    }

    #[tokio::test]
    async fn test_process_message() {
        use crate::message::Message;
        use std::sync::Arc;

        let sink = ConsoleSink::new("test", ConsoleSinkConfig::default());
        let msg = Arc::new(Message::new("source", serde_json::json!({"key": "value"})));

        // Should not error
        let result = sink.process(msg).await;
        assert!(result.is_ok());
    }
}

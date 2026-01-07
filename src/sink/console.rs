//! Console sink for printing messages to stdout
//!
//! Formats and prints pipeline messages to the console for debugging and monitoring.

use std::collections::HashMap;

use async_trait::async_trait;

use crate::error::Result;
use crate::message::Message;
use crate::sink::Sink;

/// Output format for the console sink
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum OutputFormat {
    /// Pretty-printed JSON with indentation
    #[default]
    Pretty,
    /// Compact single-line JSON
    Json,
}

/// Console sink configuration
#[derive(Debug, Clone)]
pub struct ConsoleSinkConfig {
    /// Output format
    pub format: OutputFormat,
}

impl Default for ConsoleSinkConfig {
    fn default() -> Self {
        Self {
            format: OutputFormat::Pretty,
        }
    }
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

    /// Parse configuration from a HashMap
    pub fn from_config(id: impl Into<String>, config: &HashMap<String, serde_yaml::Value>) -> Self {
        let format = config
            .get("format")
            .and_then(|v| v.as_str())
            .map(|s| match s.to_lowercase().as_str() {
                "json" => OutputFormat::Json,
                _ => OutputFormat::Pretty,
            })
            .unwrap_or_default();

        Self::new(id, ConsoleSinkConfig { format })
    }
}

#[async_trait]
impl Sink for ConsoleSink {
    fn id(&self) -> &str {
        &self.id
    }

    async fn process(&self, msg: Message) -> Result<()> {
        let output = match self.config.format {
            OutputFormat::Pretty => {
                serde_json::to_string_pretty(&msg).unwrap_or_else(|_| format!("{:?}", msg))
            }
            OutputFormat::Json => {
                serde_json::to_string(&msg).unwrap_or_else(|_| format!("{:?}", msg))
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
    fn test_from_config_default_format() {
        let config = HashMap::new();
        let sink = ConsoleSink::from_config("test", &config);
        assert_eq!(sink.config.format, OutputFormat::Pretty);
    }

    #[test]
    fn test_from_config_json_format() {
        let mut config = HashMap::new();
        config.insert(
            "format".to_string(),
            serde_yaml::Value::String("json".to_string()),
        );
        let sink = ConsoleSink::from_config("test", &config);
        assert_eq!(sink.config.format, OutputFormat::Json);
    }

    #[test]
    fn test_from_config_pretty_format() {
        let mut config = HashMap::new();
        config.insert(
            "format".to_string(),
            serde_yaml::Value::String("pretty".to_string()),
        );
        let sink = ConsoleSink::from_config("test", &config);
        assert_eq!(sink.config.format, OutputFormat::Pretty);
    }

    #[tokio::test]
    async fn test_process_message() {
        let sink = ConsoleSink::new("test", ConsoleSinkConfig::default());
        let msg = Message::new("source", serde_json::json!({"key": "value"}));

        // Should not error
        let result = sink.process(msg).await;
        assert!(result.is_ok());
    }
}

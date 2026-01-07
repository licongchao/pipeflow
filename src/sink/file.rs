//! File sink for writing messages to files in JSONL format
//!
//! Writes each message as a single JSON line (JSON Lines format) to a file.

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use tokio::fs::{File, OpenOptions};
use tokio::io::{AsyncWriteExt, BufWriter};
use tokio::sync::Mutex;
use tracing::info;

use crate::error::{Error, Result};
use crate::message::SharedMessage;
use crate::sink::Sink;

/// File sink configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileSinkConfig {
    /// Output file path
    pub path: String,
    /// Whether to append to existing file (default: true)
    #[serde(default = "default_append")]
    pub append: bool,
}

fn default_append() -> bool {
    true
}

/// File sink that writes messages in JSONL format
pub struct FileSink {
    id: String,
    writer: Mutex<BufWriter<File>>,
}

impl FileSink {
    /// Create a new file sink
    pub async fn new(id: impl Into<String>, config: FileSinkConfig) -> Result<Self> {
        let path = PathBuf::from(&config.path);

        // Ensure parent directory exists
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            tokio::fs::create_dir_all(parent).await.map_err(|e| {
                Error::config(format!(
                    "Failed to create parent directory for '{}': {}",
                    config.path, e
                ))
            })?;
        }

        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .append(config.append)
            .truncate(!config.append)
            .open(&path)
            .await
            .map_err(|e| Error::config(format!("Failed to open file '{}': {}", config.path, e)))?;

        let writer = BufWriter::new(file);
        let id = id.into();
        let mode = if config.append { "append" } else { "overwrite" };

        info!(sink_id = %id, mode = %mode, path = %config.path, "FileSink created");

        Ok(Self {
            id,
            writer: Mutex::new(writer),
        })
    }
}

#[async_trait]
impl Sink for FileSink {
    fn id(&self) -> &str {
        &self.id
    }

    async fn process(&self, msg: SharedMessage) -> Result<()> {
        let json = serde_json::to_string(msg.as_ref())
            .map_err(|e| Error::sink(format!("Failed to serialize message: {}", e)))?;

        let mut writer = self.writer.lock().await;
        writer
            .write_all(json.as_bytes())
            .await
            .map_err(|e| Error::sink(format!("Failed to write to file: {}", e)))?;
        writer
            .write_all(b"\n")
            .await
            .map_err(|e| Error::sink(format!("Failed to write newline: {}", e)))?;
        writer
            .flush()
            .await
            .map_err(|e| Error::sink(format!("Failed to flush file: {}", e)))?;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::message::Message;
    use std::sync::Arc;

    #[test]
    fn test_config_deserialize_minimal() {
        let yaml = r#"path: "/tmp/output.jsonl""#;
        let cfg: FileSinkConfig = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(cfg.path, "/tmp/output.jsonl");
        assert!(cfg.append); // default
    }

    #[test]
    fn test_config_deserialize_full() {
        let yaml = r#"
path: "/var/log/pipeline.jsonl"
append: false
"#;
        let cfg: FileSinkConfig = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(cfg.path, "/var/log/pipeline.jsonl");
        assert!(!cfg.append);
    }

    #[tokio::test]
    async fn test_new_creates_file() {
        let temp_dir = tempfile::tempdir().unwrap();
        let file_path = temp_dir.path().join("test.jsonl");

        let config = FileSinkConfig {
            path: file_path.to_string_lossy().to_string(),
            append: true,
        };

        let sink = FileSink::new("test_sink", config).await.unwrap();
        assert_eq!(sink.id(), "test_sink");
        assert!(file_path.exists());
    }

    #[tokio::test]
    async fn test_new_creates_parent_dirs() {
        let temp_dir = tempfile::tempdir().unwrap();
        let file_path = temp_dir.path().join("nested/dir/test.jsonl");

        let config = FileSinkConfig {
            path: file_path.to_string_lossy().to_string(),
            append: true,
        };

        let sink = FileSink::new("test_sink", config).await.unwrap();
        assert_eq!(sink.id(), "test_sink");
        assert!(file_path.exists());
    }

    #[tokio::test]
    async fn test_process_writes_jsonl() {
        let temp_dir = tempfile::tempdir().unwrap();
        let file_path = temp_dir.path().join("output.jsonl");

        let config = FileSinkConfig {
            path: file_path.to_string_lossy().to_string(),
            append: true,
        };

        let sink = FileSink::new("test_sink", config).await.unwrap();
        let msg = Arc::new(Message::new("source", serde_json::json!({"key": "value"})));

        sink.process(msg).await.unwrap();

        // Read and verify content
        let content = tokio::fs::read_to_string(&file_path).await.unwrap();
        let lines: Vec<&str> = content.lines().collect();
        assert_eq!(lines.len(), 1);

        let parsed: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
        assert_eq!(parsed["payload"]["key"], "value");
    }

    #[tokio::test]
    async fn test_process_appends_multiple_messages() {
        let temp_dir = tempfile::tempdir().unwrap();
        let file_path = temp_dir.path().join("output.jsonl");

        let config = FileSinkConfig {
            path: file_path.to_string_lossy().to_string(),
            append: true,
        };

        let sink = FileSink::new("test_sink", config).await.unwrap();

        for i in 0..3 {
            let msg = Arc::new(Message::new("source", serde_json::json!({"index": i})));
            sink.process(msg).await.unwrap();
        }

        let content = tokio::fs::read_to_string(&file_path).await.unwrap();
        let lines: Vec<&str> = content.lines().collect();
        assert_eq!(lines.len(), 3);
    }
}

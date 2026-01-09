//! File sink for writing messages to files
//!
//! Supports multiple output formats: JSONL, TSV, and CSV.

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

/// Output format for the file sink
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FileFormat {
    /// JSON Lines format (one JSON object per line)
    #[default]
    Jsonl,
    /// Tab-separated values
    Tsv,
    /// Comma-separated values
    Csv,
}

/// File sink configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileSinkConfig {
    /// Output file path
    pub path: String,
    /// Whether to append to existing file (default: true)
    #[serde(default = "default_append")]
    pub append: bool,
    /// Output format (default: jsonl)
    #[serde(default)]
    pub format: FileFormat,
    /// Whether to include header row for TSV/CSV formats (default: false)
    /// Only applies to TSV and CSV formats. If true, writes column names as the first line.
    #[serde(default)]
    pub include_header: bool,
}

fn default_append() -> bool {
    true
}

/// File sink that writes messages in the configured format
pub struct FileSink {
    id: String,
    writer: Mutex<BufWriter<File>>,
    format: FileFormat,
    /// Track if header has been written (for TSV/CSV)
    header_written: Mutex<bool>,
    include_header: bool,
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
        let format = config.format;

        info!(
            sink_id = %id,
            mode = %mode,
            format = ?format,
            include_header = %config.include_header,
            path = %config.path,
            "FileSink created"
        );

        Ok(Self {
            id,
            writer: Mutex::new(writer),
            format,
            header_written: Mutex::new(false),
            include_header: config.include_header,
        })
    }
}

#[async_trait]
impl Sink for FileSink {
    fn id(&self) -> &str {
        &self.id
    }

    async fn process(&self, msg: SharedMessage) -> Result<()> {
        let line = match self.format {
            FileFormat::Jsonl => serde_json::to_string(msg.as_ref())
                .map_err(|e| Error::sink(format!("Failed to serialize message: {}", e)))?,
            FileFormat::Tsv => format_separated(&msg.payload, '\t'),
            FileFormat::Csv => format_separated(&msg.payload, ','),
        };

        let mut writer = self.writer.lock().await;

        // Write header if needed (TSV/CSV only, first message only)
        if self.include_header && matches!(self.format, FileFormat::Tsv | FileFormat::Csv) {
            let mut header_written = self.header_written.lock().await;
            if !*header_written {
                if let Some(header) = generate_header(&msg.payload, self.format) {
                    writer
                        .write_all(header.as_bytes())
                        .await
                        .map_err(|e| Error::sink(format!("Failed to write header: {}", e)))?;
                    writer
                        .write_all(b"\n")
                        .await
                        .map_err(|e| Error::sink(format!("Failed to write newline: {}", e)))?;
                }
                *header_written = true;
            }
        }

        writer
            .write_all(line.as_bytes())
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

        // Use debug! to avoid spamming logs on every message
        tracing::debug!(sink_id = %self.id, "Written message to file");

        Ok(())
    }
}

/// Generate header line for TSV/CSV based on the JSON structure
fn generate_header(value: &serde_json::Value, format: FileFormat) -> Option<String> {
    let separator = match format {
        FileFormat::Tsv => '\t',
        FileFormat::Csv => ',',
        FileFormat::Jsonl => return None,
    };

    match value {
        serde_json::Value::Object(map) => {
            let headers: Vec<String> = map
                .keys()
                .map(|k| format_header_value(k, separator))
                .collect();
            Some(headers.join(&separator.to_string()))
        }
        // For arrays, use column indices as headers
        serde_json::Value::Array(arr) => {
            let headers: Vec<String> = (0..arr.len()).map(|i| format!("col_{}", i)).collect();
            Some(headers.join(&separator.to_string()))
        }
        _ => None,
    }
}

/// Format a header value, escaping if necessary
fn format_header_value(value: &str, separator: char) -> String {
    if value.contains(separator) || value.contains('"') || value.contains('\n') {
        format!("\"{}\"", value.replace('"', "\"\""))
    } else {
        value.to_string()
    }
}

/// Format a JSON value as separated values (TSV or CSV)
fn format_separated(value: &serde_json::Value, separator: char) -> String {
    match value {
        serde_json::Value::Object(map) => map
            .values()
            .map(|v| format_value(v, separator))
            .collect::<Vec<_>>()
            .join(&separator.to_string()),
        serde_json::Value::Array(arr) => arr
            .iter()
            .map(|v| format_value(v, separator))
            .collect::<Vec<_>>()
            .join(&separator.to_string()),
        _ => format_value(value, separator),
    }
}

/// Format a single value for TSV/CSV output
fn format_value(value: &serde_json::Value, separator: char) -> String {
    match value {
        serde_json::Value::Null => String::new(),
        serde_json::Value::Bool(b) => b.to_string(),
        serde_json::Value::Number(n) => n.to_string(),
        serde_json::Value::String(s) => {
            // Escape quotes and wrap in quotes if contains separator, quotes, or newlines
            if s.contains(separator) || s.contains('"') || s.contains('\n') {
                format!("\"{}\"", s.replace('"', "\"\""))
            } else {
                s.clone()
            }
        }
        serde_json::Value::Array(_) | serde_json::Value::Object(_) => {
            // Nested structures are serialized as JSON strings
            let json = serde_json::to_string(value).unwrap_or_default();
            format!("\"{}\"", json.replace('"', "\"\""))
        }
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
        assert_eq!(cfg.format, FileFormat::Jsonl); // default
    }

    #[test]
    fn test_config_deserialize_full() {
        let yaml = r#"
path: "/var/log/pipeline.jsonl"
append: false
format: jsonl
"#;
        let cfg: FileSinkConfig = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(cfg.path, "/var/log/pipeline.jsonl");
        assert!(!cfg.append);
        assert_eq!(cfg.format, FileFormat::Jsonl);
    }

    #[test]
    fn test_config_deserialize_tsv_format() {
        let yaml = r#"
path: "/tmp/output.tsv"
format: tsv
"#;
        let cfg: FileSinkConfig = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(cfg.format, FileFormat::Tsv);
    }

    #[test]
    fn test_config_deserialize_csv_format() {
        let yaml = r#"
path: "/tmp/output.csv"
format: csv
"#;
        let cfg: FileSinkConfig = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(cfg.format, FileFormat::Csv);
    }

    #[tokio::test]
    async fn test_new_creates_file() {
        let temp_dir = tempfile::tempdir().unwrap();
        let file_path = temp_dir.path().join("test.jsonl");

        let config = FileSinkConfig {
            path: file_path.to_string_lossy().to_string(),
            append: true,
            format: FileFormat::Jsonl,
            include_header: false,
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
            format: FileFormat::Jsonl,
            include_header: false,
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
            format: FileFormat::Jsonl,
            include_header: false,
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
            format: FileFormat::Jsonl,
            include_header: false,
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

    #[tokio::test]
    async fn test_process_writes_tsv() {
        let temp_dir = tempfile::tempdir().unwrap();
        let file_path = temp_dir.path().join("output.tsv");

        let config = FileSinkConfig {
            path: file_path.to_string_lossy().to_string(),
            append: true,
            format: FileFormat::Tsv,
            include_header: false,
        };

        let sink = FileSink::new("test_sink", config).await.unwrap();
        let msg = Arc::new(Message::new(
            "source",
            serde_json::json!({"name": "Alice", "age": 30, "active": true}),
        ));

        sink.process(msg).await.unwrap();

        let content = tokio::fs::read_to_string(&file_path).await.unwrap();
        let line = content.trim();
        // TSV output: values separated by tabs (order may vary due to HashMap)
        assert!(line.contains("Alice"));
        assert!(line.contains("30"));
        assert!(line.contains("true"));
        assert!(line.contains('\t'));
    }

    #[tokio::test]
    async fn test_process_writes_csv() {
        let temp_dir = tempfile::tempdir().unwrap();
        let file_path = temp_dir.path().join("output.csv");

        let config = FileSinkConfig {
            path: file_path.to_string_lossy().to_string(),
            append: true,
            format: FileFormat::Csv,
            include_header: false,
        };

        let sink = FileSink::new("test_sink", config).await.unwrap();
        let msg = Arc::new(Message::new(
            "source",
            serde_json::json!({"name": "Bob", "score": 95.5}),
        ));

        sink.process(msg).await.unwrap();

        let content = tokio::fs::read_to_string(&file_path).await.unwrap();
        let line = content.trim();
        // CSV output: values separated by commas
        assert!(line.contains("Bob"));
        assert!(line.contains("95.5"));
        assert!(line.contains(','));
    }

    #[test]
    fn test_format_separated_object() {
        let value = serde_json::json!({"a": 1, "b": "hello"});
        let result = format_separated(&value, ',');
        // Values should be comma-separated
        assert!(result.contains(','));
        assert!(result.contains('1'));
        assert!(result.contains("hello"));
    }

    #[test]
    fn test_format_separated_array() {
        let value = serde_json::json!([1, "two", true]);
        let result = format_separated(&value, '\t');
        assert_eq!(result, "1\ttwo\ttrue");
    }

    #[test]
    fn test_format_value_escaping() {
        // String with comma should be quoted in CSV
        let result = format_value(&serde_json::json!("hello,world"), ',');
        assert_eq!(result, "\"hello,world\"");

        // String with quotes should be escaped
        let result = format_value(&serde_json::json!("say \"hi\""), ',');
        assert_eq!(result, "\"say \"\"hi\"\"\"");

        // String with newline should be quoted
        let result = format_value(&serde_json::json!("line1\nline2"), ',');
        assert_eq!(result, "\"line1\nline2\"");

        // Normal string without special chars
        let result = format_value(&serde_json::json!("normal"), ',');
        assert_eq!(result, "normal");
    }

    #[test]
    fn test_format_value_types() {
        assert_eq!(format_value(&serde_json::Value::Null, ','), "");
        assert_eq!(format_value(&serde_json::json!(true), ','), "true");
        assert_eq!(format_value(&serde_json::json!(false), ','), "false");
        assert_eq!(format_value(&serde_json::json!(42), ','), "42");
        assert_eq!(format_value(&serde_json::json!(3.15), ','), "3.15");
    }

    #[tokio::test]
    async fn test_csv_with_header() {
        let temp_dir = tempfile::tempdir().unwrap();
        let file_path = temp_dir.path().join("output_with_header.csv");

        let config = FileSinkConfig {
            path: file_path.to_string_lossy().to_string(),
            append: false,
            format: FileFormat::Csv,
            include_header: true,
        };

        let sink = FileSink::new("test_sink", config).await.unwrap();

        // Send multiple messages
        for i in 0..3 {
            let msg = Arc::new(Message::new(
                "source",
                serde_json::json!({"name": format!("user{}", i), "score": i * 10}),
            ));
            sink.process(msg).await.unwrap();
        }

        let content = tokio::fs::read_to_string(&file_path).await.unwrap();
        let lines: Vec<&str> = content.lines().collect();

        // Should have header + 3 data rows
        assert_eq!(lines.len(), 4);

        // First line should be header
        let header = lines[0];
        assert!(header.contains("name"));
        assert!(header.contains("score"));
    }

    #[tokio::test]
    async fn test_tsv_with_header() {
        let temp_dir = tempfile::tempdir().unwrap();
        let file_path = temp_dir.path().join("output_with_header.tsv");

        let config = FileSinkConfig {
            path: file_path.to_string_lossy().to_string(),
            append: false,
            format: FileFormat::Tsv,
            include_header: true,
        };

        let sink = FileSink::new("test_sink", config).await.unwrap();
        let msg = Arc::new(Message::new(
            "source",
            serde_json::json!({"city": "Shanghai", "population": 24000000}),
        ));

        sink.process(msg).await.unwrap();

        let content = tokio::fs::read_to_string(&file_path).await.unwrap();
        let lines: Vec<&str> = content.lines().collect();

        // Header + 1 data row
        assert_eq!(lines.len(), 2);

        // Header line
        let header = lines[0];
        assert!(header.contains("city"));
        assert!(header.contains("population"));
        assert!(header.contains('\t'));

        // Data line
        let data = lines[1];
        assert!(data.contains("Shanghai"));
        assert!(data.contains("24000000"));
    }

    #[test]
    fn test_generate_header_object() {
        let value = serde_json::json!({"name": "test", "age": 30});
        let header = generate_header(&value, FileFormat::Csv);
        assert!(header.is_some());
        let h = header.unwrap();
        assert!(h.contains("name"));
        assert!(h.contains("age"));
    }

    #[test]
    fn test_generate_header_array() {
        let value = serde_json::json!([1, 2, 3]);
        let header = generate_header(&value, FileFormat::Tsv);
        assert!(header.is_some());
        let h = header.unwrap();
        assert!(h.contains("col_0"));
        assert!(h.contains("col_1"));
        assert!(h.contains("col_2"));
    }

    #[test]
    fn test_generate_header_jsonl_returns_none() {
        let value = serde_json::json!({"key": "value"});
        let header = generate_header(&value, FileFormat::Jsonl);
        assert!(header.is_none());
    }

    #[test]
    fn test_config_deserialize_with_header() {
        let yaml = r#"
path: "/tmp/output.csv"
format: csv
include_header: true
"#;
        let cfg: FileSinkConfig = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(cfg.format, FileFormat::Csv);
        assert!(cfg.include_header);
    }
}

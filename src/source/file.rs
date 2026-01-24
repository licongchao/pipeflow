//! File source for reading lines from files
//!
//! Reads lines from a file and emits each line as a JSON message.
//! Supports two modes:
//! - `tail`: Watch file for new lines (like `tail -f`)
//! - `oneshot`: Read entire file once, then stop

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use tokio::fs::File;
use tokio::io::{AsyncBufReadExt, AsyncSeekExt, BufReader};
use tokio::sync::broadcast;

use crate::common::message::{Message, SharedMessage};
use crate::error::{Error, Result};
use crate::source::{MessageSender, Source};

/// Configuration for the file source
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct FileSourceConfig {
    /// Path to file to read
    pub path: String,

    /// Reading mode: "tail" (default) or "oneshot"
    #[serde(default = "default_mode")]
    pub mode: String,

    /// Polling interval for tail mode (default: "1s")
    #[serde(default = "default_interval", with = "humantime_serde")]
    pub interval: Duration,

    /// File format: "text" (default) or "json"
    #[serde(default = "default_format")]
    pub format: String,
}

fn default_format() -> String {
    "text".to_string()
}

fn default_mode() -> String {
    "tail".to_string()
}

fn default_interval() -> Duration {
    Duration::from_secs(1)
}

impl Default for FileSourceConfig {
    fn default() -> Self {
        Self {
            path: String::new(),
            mode: default_mode(),
            interval: default_interval(),
            format: default_format(),
        }
    }
}

/// Supported file formats
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileFormat {
    /// Treat each line as a raw string
    Text,
    /// Parse each line as a JSON object
    Json,
}

/// Supported file reading modes
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileMode {
    /// Watch file for new lines continuously
    Tail,
    /// Read file once and stop
    Oneshot,
}

#[cfg(unix)]
type FileIdentity = (u64, u64);

#[cfg(not(unix))]
type FileIdentity = ();

fn file_identity(metadata: &std::fs::Metadata) -> Option<FileIdentity> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Some((metadata.dev(), metadata.ino()))
    }
    #[cfg(not(unix))]
    {
        let _ = metadata;
        None
    }
}

impl FileSourceConfig {
    fn validate_and_normalize(&mut self) -> Result<(PathBuf, FileMode, FileFormat)> {
        if self.path.is_empty() {
            return Err(Error::config("file source requires 'path' in config"));
        }

        let path = PathBuf::from(&self.path);

        self.mode = self.mode.trim().to_lowercase();
        let mode = match self.mode.as_str() {
            "tail" => FileMode::Tail,
            "oneshot" => FileMode::Oneshot,
            other => {
                return Err(Error::config(format!(
                    "file source has unsupported 'mode': {} (expected 'tail' or 'oneshot')",
                    other
                )));
            }
        };

        if mode == FileMode::Tail && self.interval.is_zero() {
            return Err(Error::config(
                "file source requires 'interval' to be > 0 in tail mode",
            ));
        }

        self.format = self.format.trim().to_lowercase();
        let format = match self.format.as_str() {
            "text" => FileFormat::Text,
            "json" => FileFormat::Json,
            other => {
                return Err(Error::config(format!(
                    "file source has unsupported 'format': {} (expected 'text' or 'json')",
                    other
                )));
            }
        };

        Ok((path, mode, format))
    }
}

/// File source that reads lines from a file
#[derive(Debug)]
pub struct FileSource {
    id: String,
    path: PathBuf,
    mode: FileMode,
    format: FileFormat,
    interval: Duration,
}

impl FileSource {
    /// Create a new file source
    pub fn new(id: impl Into<String>, config: FileSourceConfig) -> Result<Self> {
        let mut config = config;
        let (path, mode, format) = config.validate_and_normalize()?;

        Ok(Self {
            id: id.into(),
            path,
            mode,
            format,
            interval: config.interval,
        })
    }

    /// Read lines from file and send as messages
    async fn read_lines(
        &self,
        sender: &MessageSender,
        reader: &mut BufReader<File>,
        line_number: &mut u64,
    ) -> Result<bool> {
        let mut line = String::new();

        loop {
            line.clear();
            let bytes_read = reader.read_line(&mut line).await.map_err(|e| {
                Error::source(format!(
                    "Failed to read line from {}: {}",
                    self.path.display(),
                    e
                ))
            })?;

            if bytes_read == 0 {
                // EOF reached
                return Ok(true);
            }

            *line_number += 1;

            // Trim trailing newline
            let content = line.trim_end_matches(['\n', '\r']);

            let payload = match self.format {
                FileFormat::Text => serde_json::json!({
                    "content": content,
                    "line_number": *line_number,
                    "path": self.path.to_string_lossy(),
                }),
                FileFormat::Json => {
                    match serde_json::from_str::<serde_json::Value>(content) {
                        Ok(mut json) => {
                            // If it's an object, merge metadata if possible, or just return it?
                            // Standard practice: if root is object, invoke transform can add metadata if needed.
                            // But we might want metadata.
                            // For now, let's keep it simple: return the JSON.
                            // User can use `compute` or `remap` to add literal metadata if they really need it,
                            // or we can attach it to `meta` field if we had one in payload.
                            // Actually, let's inject `_meta` field if it's an object.
                            if let Some(obj) = json.as_object_mut() {
                                obj.insert(
                                    "_meta".to_string(),
                                    serde_json::json!({
                                        "line_number": *line_number,
                                        "path": self.path.to_string_lossy(),
                                    }),
                                );
                            }
                            json
                        }
                        Err(e) => {
                            tracing::warn!(
                                source_id = %self.id,
                                error = %e,
                                line = %content,
                                "Failed to parse JSON line, falling back to text wrapper"
                            );
                            serde_json::json!({
                                "content": content,
                                "line_number": *line_number,
                                "path": self.path.to_string_lossy(),
                                "error": "json_parse_failed"
                            })
                        }
                    }
                }
            };

            let message: SharedMessage = Arc::new(Message::new(&self.id, payload));
            if sender.send(message).is_err() {
                tracing::debug!(source_id = %self.id, "No active subscribers, stopping source");
                return Ok(false);
            }
        }
    }

    /// Run in oneshot mode: read entire file once
    async fn run_oneshot(&self, sender: MessageSender) -> Result<()> {
        let file = File::open(&self.path).await.map_err(|e| {
            Error::source(format!(
                "Failed to open file {}: {}",
                self.path.display(),
                e
            ))
        })?;

        let mut reader = BufReader::new(file);
        let mut line_number = 0u64;

        self.read_lines(&sender, &mut reader, &mut line_number)
            .await?;

        tracing::info!(
            source_id = %self.id,
            path = %self.path.display(),
            lines_read = line_number,
            "File source completed (oneshot mode)"
        );

        Ok(())
    }

    /// Run in tail mode: watch file for new lines
    async fn run_tail(
        &self,
        sender: MessageSender,
        mut shutdown: broadcast::Receiver<()>,
    ) -> Result<()> {
        // Wait for file to exist
        while !self.path.exists() {
            tokio::select! {
                biased;
                _ = shutdown.recv() => {
                    tracing::info!(source_id = %self.id, "File source shutting down (file never existed)");
                    return Ok(());
                }
                _ = tokio::time::sleep(self.interval) => {
                    tracing::debug!(
                        source_id = %self.id,
                        path = %self.path.display(),
                        "Waiting for file to exist"
                    );
                }
            }
        }

        let file = File::open(&self.path).await.map_err(|e| {
            Error::source(format!(
                "Failed to open file {}: {}",
                self.path.display(),
                e
            ))
        })?;

        let mut reader = BufReader::new(file);
        let mut line_number = 0u64;
        let mut current_identity = reader
            .get_ref()
            .metadata()
            .await
            .ok()
            .and_then(|m| file_identity(&m));

        // Seek to end to only read new lines
        let mut last_position = reader
            .seek(std::io::SeekFrom::End(0))
            .await
            .map_err(|e| Error::source(format!("Failed to seek to end of file: {}", e)))?;

        tracing::info!(
            source_id = %self.id,
            path = %self.path.display(),
            interval = ?self.interval,
            "File source started (tail mode)"
        );

        let mut interval = tokio::time::interval(self.interval);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        loop {
            tokio::select! {
                biased;

                _ = shutdown.recv() => {
                    tracing::info!(source_id = %self.id, "File source shutting down");
                    break;
                }

                _ = interval.tick() => {
                    // Check file metadata for size changes
                    let metadata = match tokio::fs::metadata(&self.path).await {
                        Ok(m) => m,
                        Err(e) => {
                            tracing::warn!(
                                source_id = %self.id,
                                path = %self.path.display(),
                                error = %e,
                                "Failed to get file metadata, will retry"
                            );
                            sender.report_error(&format!("Failed to get file metadata: {}", e));
                            continue;
                        }
                    };

                    let current_size = metadata.len();
                    let path_identity = file_identity(&metadata);

                    let mut should_reopen = current_size < last_position;
                    if let (Some(current_id), Some(path_id)) = (current_identity, path_identity)
                        && current_id != path_id
                    {
                        should_reopen = true;
                    }

                    if should_reopen {
                        tracing::info!(
                            source_id = %self.id,
                            path = %self.path.display(),
                            "File was rotated or truncated, reopening"
                        );
                        match File::open(&self.path).await {
                            Ok(new_file) => {
                                let new_metadata = new_file.metadata().await.ok();
                                current_identity = new_metadata.as_ref().and_then(file_identity);
                                reader = BufReader::new(new_file);
                                last_position = 0;
                                line_number = 0;
                            }
                            Err(e) => {
                                tracing::warn!(
                                    source_id = %self.id,
                                    path = %self.path.display(),
                                    error = %e,
                                    "Failed to reopen file, will retry"
                                );
                                sender.report_error(&format!("Failed to reopen file: {}", e));
                                continue;
                            }
                        }
                    }

                    // Read new lines if file grew
                    if current_size > last_position {
                        // Seek to last known position
                        reader.seek(std::io::SeekFrom::Start(last_position)).await.map_err(|e| {
                            Error::source(format!("Failed to seek to position: {}", e))
                        })?;

                        let continue_running = self.read_lines(&sender, &mut reader, &mut line_number).await?;
                        if !continue_running {
                            break;
                        }

                        // Update position
                        last_position = reader.seek(std::io::SeekFrom::Current(0)).await.map_err(|e| {
                            Error::source(format!("Failed to get current position: {}", e))
                        })?;
                    }
                }
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::time::Duration;

    use tempfile::NamedTempFile;
    use tokio::sync::{broadcast, mpsc};

    use crate::common::message::SharedMessage;
    use crate::source::{MessageSender, Source, TargetKind, TargetSender};

    use super::{FileSource, FileSourceConfig};

    fn test_sender(capacity: usize) -> (MessageSender, mpsc::Receiver<SharedMessage>) {
        let (tx, rx) = mpsc::channel(capacity);
        let sender = MessageSender::new(
            vec![TargetSender {
                id: "out".to_string(),
                kind: TargetKind::Sink,
                sender: tx,
            }],
            None,
        );
        (sender, rx)
    }

    #[tokio::test]
    async fn test_file_source_oneshot_reads_all_lines() {
        let mut temp_file = NamedTempFile::new().expect("Failed to create temp file");
        writeln!(temp_file, "line 1").unwrap();
        writeln!(temp_file, "line 2").unwrap();
        writeln!(temp_file, "line 3").unwrap();
        temp_file.flush().unwrap();

        let config = FileSourceConfig {
            path: temp_file.path().to_string_lossy().to_string(),
            mode: "oneshot".to_string(),
            interval: Duration::from_millis(100),
            format: "text".to_string(),
        };

        let source = FileSource::new("file_source", config).expect("Source should build");

        let (sender, mut receiver) = test_sender(16);
        let (_shutdown_tx, shutdown_rx) = broadcast::channel(1);

        let handle = tokio::spawn(async move { source.run(sender, shutdown_rx).await });

        // Receive all 3 lines
        let msg1 = tokio::time::timeout(Duration::from_secs(2), receiver.recv())
            .await
            .expect("Timed out waiting for line 1")
            .expect("Message channel closed");
        let msg2 = tokio::time::timeout(Duration::from_secs(2), receiver.recv())
            .await
            .expect("Timed out waiting for line 2")
            .expect("Message channel closed");
        let msg3 = tokio::time::timeout(Duration::from_secs(2), receiver.recv())
            .await
            .expect("Timed out waiting for line 3")
            .expect("Message channel closed");

        // Wait for source to complete
        let result: crate::Result<()> = tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("Timed out waiting for file source to complete")
            .expect("File source task panicked");
        assert!(result.is_ok(), "File source should complete cleanly");

        assert_eq!(msg1.meta.source_node, "file_source");
        assert_eq!(msg1.payload["content"], "line 1");
        assert_eq!(msg1.payload["line_number"], 1);

        assert_eq!(msg2.payload["content"], "line 2");
        assert_eq!(msg2.payload["line_number"], 2);

        assert_eq!(msg3.payload["content"], "line 3");
        assert_eq!(msg3.payload["line_number"], 3);
    }

    #[tokio::test]
    async fn test_file_source_oneshot_empty_file() {
        let temp_file = NamedTempFile::new().expect("Failed to create temp file");

        let config = FileSourceConfig {
            path: temp_file.path().to_string_lossy().to_string(),
            mode: "oneshot".to_string(),
            interval: Duration::from_millis(100),
            format: "text".to_string(),
        };

        let source = FileSource::new("file_source", config).expect("Source should build");

        let (sender, mut receiver) = test_sender(16);
        let (_shutdown_tx, shutdown_rx) = broadcast::channel(1);

        let handle = tokio::spawn(async move { source.run(sender, shutdown_rx).await });

        // Source should complete immediately for empty file
        let result: crate::Result<()> = tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("Timed out waiting for file source to complete")
            .expect("File source task panicked");
        assert!(result.is_ok(), "File source should complete cleanly");

        // For empty file, source completes immediately.
        // Either we timeout (source very fast), or we get RecvError (sender dropped).
        // Both indicate no actual lines were received.
        let recv_result = receiver.try_recv();
        assert!(
            recv_result.is_err(),
            "Should not receive any messages from empty file"
        );
    }

    #[tokio::test]
    async fn test_file_source_tail_detects_new_lines() {
        use std::fs::OpenOptions;

        let temp_file = NamedTempFile::new().expect("Failed to create temp file");
        let file_path = temp_file.path().to_path_buf();

        let config = FileSourceConfig {
            path: file_path.to_string_lossy().to_string(),
            mode: "tail".to_string(),
            interval: Duration::from_millis(50),
            format: "text".to_string(),
        };

        let source = FileSource::new("file_source", config).expect("Source should build");

        let (sender, mut receiver) = test_sender(16);
        let (shutdown_tx, shutdown_rx) = broadcast::channel(1);

        let handle = tokio::spawn(async move { source.run(sender, shutdown_rx).await });

        // Wait a bit for source to start and seek to end
        tokio::time::sleep(Duration::from_millis(100)).await;

        // Append a new line to the file
        {
            let mut file = OpenOptions::new()
                .append(true)
                .open(&file_path)
                .expect("Failed to open file for appending");
            writeln!(file, "new line appended").unwrap();
        }

        // Should receive the new line
        let msg = tokio::time::timeout(Duration::from_secs(2), receiver.recv())
            .await
            .expect("Timed out waiting for appended line")
            .expect("Message channel closed");

        assert_eq!(msg.payload["content"], "new line appended");
        assert_eq!(msg.payload["line_number"], 1);

        // Shutdown
        let _ = shutdown_tx.send(());
        let result: crate::Result<()> = tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("Timed out waiting for file source to shut down")
            .expect("File source task panicked");
        assert!(result.is_ok(), "File source should shut down cleanly");
    }

    #[tokio::test]
    async fn test_file_source_tail_graceful_shutdown() {
        let temp_file = NamedTempFile::new().expect("Failed to create temp file");

        let config = FileSourceConfig {
            path: temp_file.path().to_string_lossy().to_string(),
            mode: "tail".to_string(),
            interval: Duration::from_millis(100),
            format: "text".to_string(),
        };

        let source = FileSource::new("file_source", config).expect("Source should build");

        let (sender, _receiver) = test_sender(16);
        let (shutdown_tx, shutdown_rx) = broadcast::channel(1);

        let handle = tokio::spawn(async move { source.run(sender, shutdown_rx).await });

        // Wait a bit for source to start
        tokio::time::sleep(Duration::from_millis(100)).await;

        // Shutdown
        let _ = shutdown_tx.send(());

        let result: crate::Result<()> = tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("Timed out waiting for file source to shut down")
            .expect("File source task panicked");
        assert!(result.is_ok(), "File source should shut down cleanly");
    }
}

#[async_trait]
impl Source for FileSource {
    fn id(&self) -> &str {
        &self.id
    }

    async fn run(&self, sender: MessageSender, shutdown: broadcast::Receiver<()>) -> Result<()> {
        match self.mode {
            FileMode::Oneshot => self.run_oneshot(sender).await,
            FileMode::Tail => self.run_tail(sender, shutdown).await,
        }
    }
}

#[cfg(test)]
mod config_tests {
    use super::*;
    use crate::source::{TargetKind, TargetSender};
    use tokio::io::AsyncWriteExt;
    use tokio::sync::mpsc;
    use tokio::time::{sleep, timeout};

    fn test_sender(capacity: usize) -> (MessageSender, mpsc::Receiver<SharedMessage>) {
        let (tx, rx) = mpsc::channel(capacity);
        let sender = MessageSender::new(
            vec![TargetSender {
                id: "out".to_string(),
                kind: TargetKind::Sink,
                sender: tx,
            }],
            None,
        );
        (sender, rx)
    }

    async fn append_line(path: &std::path::Path, line: &str) {
        let mut file = tokio::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .await
            .unwrap();
        file.write_all(line.as_bytes()).await.unwrap();
        file.flush().await.unwrap();
    }

    #[test]
    fn test_config_default() {
        let cfg = FileSourceConfig::default();
        assert_eq!(cfg.mode, "tail");
        assert_eq!(cfg.interval, Duration::from_secs(1));
        assert!(cfg.path.is_empty());
    }

    #[test]
    fn test_new_requires_path() {
        let cfg = FileSourceConfig::default();
        let result = FileSource::new("test", cfg);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("path"));
    }

    #[test]
    fn test_new_with_valid_path() {
        let cfg = FileSourceConfig {
            path: "/tmp/test.log".to_string(),
            ..Default::default()
        };
        let result = FileSource::new("test", cfg);
        assert!(result.is_ok());
    }

    #[test]
    fn test_new_normalizes_mode() {
        let cfg = FileSourceConfig {
            path: "/tmp/test.log".to_string(),
            mode: "ONESHOT".to_string(),
            ..Default::default()
        };
        let source = FileSource::new("test", cfg).unwrap();
        assert_eq!(source.mode, FileMode::Oneshot);
    }

    #[test]
    fn test_new_rejects_invalid_mode() {
        let cfg = FileSourceConfig {
            path: "/tmp/test.log".to_string(),
            mode: "invalid".to_string(),
            ..Default::default()
        };
        let result = FileSource::new("test", cfg);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("unsupported"));
    }

    #[test]
    fn test_new_rejects_zero_interval_in_tail_mode() {
        let cfg = FileSourceConfig {
            path: "/tmp/test.log".to_string(),
            mode: "tail".to_string(),
            interval: Duration::ZERO,
            format: "text".to_string(),
        };
        let result = FileSource::new("test", cfg);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("interval"));
    }

    #[test]
    fn test_config_deserialize_with_defaults() {
        let yaml = r#"
            path: "/var/log/app.log"
        "#;
        let cfg: FileSourceConfig = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(cfg.path, "/var/log/app.log");
        assert_eq!(cfg.mode, "tail");
        assert_eq!(cfg.interval, Duration::from_secs(1));
    }

    #[test]
    fn test_config_deserialize_all_fields() {
        let yaml = r#"
            path: "/var/log/app.log"
            mode: "oneshot"
            interval: "500ms"
        "#;
        let cfg: FileSourceConfig = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(cfg.path, "/var/log/app.log");
        assert_eq!(cfg.mode, "oneshot");
        assert_eq!(cfg.interval, Duration::from_millis(500));
    }

    #[tokio::test]
    async fn test_tail_follows_rotated_file() {
        let temp_dir = tempfile::tempdir().unwrap();
        let file_path = temp_dir.path().join("app.log");
        tokio::fs::write(&file_path, "start\n").await.unwrap();

        let config = FileSourceConfig {
            path: file_path.to_string_lossy().to_string(),
            mode: "tail".to_string(),
            interval: Duration::from_millis(50),
            format: "text".to_string(),
        };
        let source = FileSource::new("test", config).unwrap();

        let (sender, mut rx) = test_sender(16);
        let (shutdown_tx, shutdown_rx) = tokio::sync::broadcast::channel(1);

        let handle = tokio::spawn(async move {
            source.run(sender, shutdown_rx).await.unwrap();
        });

        sleep(Duration::from_millis(100)).await;

        append_line(&file_path, "line1\n").await;
        let msg1 = timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(msg1.payload["content"], "line1");

        let rotated = temp_dir.path().join("app.log.1");
        tokio::fs::rename(&file_path, &rotated).await.unwrap();
        tokio::fs::write(&file_path, "line2\n").await.unwrap();

        let msg2 = timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(msg2.payload["content"], "line2");

        let _ = shutdown_tx.send(());
        let _ = timeout(Duration::from_secs(2), handle).await;
    }
}

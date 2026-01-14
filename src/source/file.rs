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
        }
    }
}

/// Supported file reading modes
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileMode {
    /// Watch file for new lines continuously
    Tail,
    /// Read file once and stop
    Oneshot,
}

impl FileSourceConfig {
    fn validate_and_normalize(&mut self) -> Result<(PathBuf, FileMode)> {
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

        Ok((path, mode))
    }
}

/// File source that reads lines from a file
#[derive(Debug)]
pub struct FileSource {
    id: String,
    path: PathBuf,
    mode: FileMode,
    interval: Duration,
}

impl FileSource {
    /// Create a new file source
    pub fn new(id: impl Into<String>, config: FileSourceConfig) -> Result<Self> {
        let mut config = config;
        let (path, mode) = config.validate_and_normalize()?;

        Ok(Self {
            id: id.into(),
            path,
            mode,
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

            let payload = serde_json::json!({
                "content": content,
                "line_number": *line_number,
                "path": self.path.to_string_lossy(),
            });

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
                            continue;
                        }
                    };

                    let current_size = metadata.len();

                    // Handle file truncation
                    if current_size < last_position {
                        tracing::info!(
                            source_id = %self.id,
                            path = %self.path.display(),
                            "File was truncated, resetting position"
                        );
                        reader.seek(std::io::SeekFrom::Start(0)).await.map_err(|e| {
                            Error::source(format!("Failed to seek to start: {}", e))
                        })?;
                        last_position = 0;
                        line_number = 0;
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
mod tests {
    use super::*;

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
}

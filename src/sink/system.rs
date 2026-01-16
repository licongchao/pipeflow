//! System sinks for default system channel persistence.
//!
//! These sinks are built-in and write to default JSONL files, optionally configured
//! via the system config section.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokio::fs::OpenOptions;
use tokio::io::{AsyncWriteExt, BufWriter};
use tokio::sync::Mutex;
use tracing::info;
use uuid::Uuid;

use crate::common::message::SharedMessage;
use crate::error::{Error, Result};
use crate::sink::{Sink, SinkDecision};

/// Built-in system sink ID for Dead Letter Queue output
pub const DLQ_SINK_ID: &str = "sink::system::dlq";

/// Built-in system sink ID for event output
pub const EVENT_SINK_ID: &str = "sink::system::event";

/// Built-in system sink ID for audit output
pub const AUDIT_SINK_ID: &str = "sink::system::audit";

/// All valid system sink IDs
pub const VALID_SYSTEM_SINK_IDS: &[&str] = &[DLQ_SINK_ID, EVENT_SINK_ID, AUDIT_SINK_ID];

/// Check if an ID is a valid system sink ID
pub fn is_valid_system_sink_id(id: &str) -> bool {
    VALID_SYSTEM_SINK_IDS.contains(&id)
}

/// File rotation configuration for system sinks.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SystemSinkRotationConfig {
    /// Maximum file size in bytes before rotation
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_size_bytes: Option<u64>,
    /// Maximum file age in seconds before rotation
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_age_seconds: Option<u64>,
}

/// Configuration for a single system sink (DLQ/Event/Audit).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SystemSinkEntryConfig {
    /// Whether this sink is enabled (default: true when not specified)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    /// File rotation configuration
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rotation: Option<SystemSinkRotationConfig>,
}

impl SystemSinkEntryConfig {
    /// Check if this sink is enabled (defaults to true).
    pub fn is_enabled(&self) -> bool {
        self.enabled.unwrap_or(true)
    }

    /// Merge another entry config into this one (field-level override).
    fn merge(&mut self, other: &Self) {
        // Only override enabled if the other config explicitly specifies it
        if other.enabled.is_some() {
            self.enabled = other.enabled;
        }
        if other.rotation.is_some() {
            self.rotation = other.rotation.clone();
        }
    }
}

/// System sink configuration (optional overrides for default file outputs).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SystemSinksConfig {
    /// DLQ sink configuration
    #[serde(default)]
    pub dlq: SystemSinkEntryConfig,
    /// Event sink configuration
    #[serde(default)]
    pub event: SystemSinkEntryConfig,
    /// Audit sink configuration
    #[serde(default)]
    pub audit: SystemSinkEntryConfig,
}

impl SystemSinksConfig {
    /// Merge another system sink config into this one (field-level override).
    pub fn merge(&mut self, other: &Self) {
        self.dlq.merge(&other.dlq);
        self.event.merge(&other.event);
        self.audit.merge(&other.audit);
    }

    /// Get the entry config for a given system sink ID.
    fn entry_for(&self, id: &str) -> Option<&SystemSinkEntryConfig> {
        match id {
            DLQ_SINK_ID => Some(&self.dlq),
            EVENT_SINK_ID => Some(&self.event),
            AUDIT_SINK_ID => Some(&self.audit),
            _ => None,
        }
    }

    /// Check if a system sink is enabled.
    pub fn is_enabled(&self, id: &str) -> bool {
        self.entry_for(id).is_some_and(|e| e.is_enabled())
    }
}

fn default_filename_for(id: &str) -> Result<&'static str> {
    match id {
        DLQ_SINK_ID => Ok("system_dlq.jsonl"),
        EVENT_SINK_ID => Ok("system_event.jsonl"),
        AUDIT_SINK_ID => Ok("system_audit.jsonl"),
        _ => Err(Error::config(format!("Unknown system sink id '{}'", id))),
    }
}

fn subdirectory_for(id: &str) -> Result<&'static str> {
    match id {
        DLQ_SINK_ID => Ok("dlq"),
        EVENT_SINK_ID => Ok("event"),
        AUDIT_SINK_ID => Ok("audit"),
        _ => Err(Error::config(format!("Unknown system sink id '{}'", id))),
    }
}

fn resolve_path_for(id: &str, data_dir: &Path) -> Result<PathBuf> {
    // Default: data_dir / {subdir} / {filename}
    let subdir = subdirectory_for(id)?;
    let filename = default_filename_for(id)?;
    Ok(data_dir.join(subdir).join(filename))
}

fn get_rotation_config(
    id: &str,
    config: Option<&SystemSinksConfig>,
) -> Option<SystemSinkRotationConfig> {
    config
        .and_then(|cfg| cfg.entry_for(id))
        .and_then(|entry| entry.rotation.clone())
}

fn ensure_parent_dir(path: &Path) -> Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    Ok(())
}

/// Internal writer state for rotation support.
#[derive(Debug)]
struct WriterState {
    inner: BufWriter<tokio::fs::File>,
    current_size: u64,
    last_rotation: Instant,
}

/// System sink that writes messages to a default JSONL file.
pub struct SystemSink {
    id: String,
    path: PathBuf,
    writer: Arc<Mutex<WriterState>>,
    rotation: Option<SystemSinkRotationConfig>,
}

impl SystemSink {
    /// Create a new system sink for the given ID.
    pub async fn new(
        id: &str,
        data_dir: impl AsRef<Path>,
        config: Option<&SystemSinksConfig>,
    ) -> Result<Self> {
        let path = resolve_path_for(id, data_dir.as_ref())?;
        ensure_parent_dir(&path)?;

        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .await?;

        // Get initial file size for rotation tracking
        let current_size = tokio::fs::metadata(&path)
            .await
            .map(|m| m.len())
            .unwrap_or(0);

        let rotation = get_rotation_config(id, config);

        info!(
            sink_id = %id,
            path = %path.display(),
            rotation = ?rotation,
            "SystemSink created"
        );

        let writer_state = WriterState {
            inner: BufWriter::new(file),
            current_size,
            last_rotation: Instant::now(),
        };

        Ok(Self {
            id: id.to_string(),
            path,
            writer: Arc::new(Mutex::new(writer_state)),
            rotation,
        })
    }

    /// Return the resolved output path for this system sink.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Check and perform rotation if needed.
    async fn rotate(&self, state: &mut WriterState) -> Result<()> {
        let Some(rotation) = &self.rotation else {
            return Ok(());
        };

        let now = Instant::now();
        let mut should_rotate = false;

        // Check size-based rotation
        if let Some(max_size) = rotation.max_size_bytes
            && state.current_size >= max_size
        {
            info!(
                sink_id = %self.id,
                current_size = state.current_size,
                max_size,
                "Rotating system sink file due to size"
            );
            should_rotate = true;
        }

        // Check age-based rotation
        if !should_rotate
            && let Some(max_age) = rotation.max_age_seconds
            && now.duration_since(state.last_rotation).as_secs() >= max_age
        {
            info!(
                sink_id = %self.id,
                age = ?now.duration_since(state.last_rotation),
                max_age,
                "Rotating system sink file due to age"
            );
            should_rotate = true;
        }

        if !should_rotate {
            return Ok(());
        }

        // Perform rotation
        state
            .inner
            .flush()
            .await
            .map_err(|e| Error::sink(format!("Failed to flush before rotation: {}", e)))?;

        // Generate rotated filename with timestamp
        let timestamp = chrono::Local::now().format("%Y%m%d-%H%M%S");
        let new_name = format!(
            "{}.{}-{}",
            self.path.to_string_lossy(),
            timestamp,
            Uuid::now_v7()
        );
        let new_path = PathBuf::from(&new_name);

        // Rename current file to rotated name
        tokio::fs::rename(&self.path, &new_path)
            .await
            .map_err(|e| Error::sink(format!("Failed to rename rotated file: {}", e)))?;

        info!(
            sink_id = %self.id,
            old = ?self.path,
            new = ?new_path,
            "Rotated system sink file"
        );

        // Re-open original path
        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&self.path)
            .await
            .map_err(|e| Error::sink(format!("Failed to open new file after rotation: {}", e)))?;

        state.inner = BufWriter::new(file);
        state.current_size = 0;
        state.last_rotation = now;

        Ok(())
    }
}

#[async_trait]
impl Sink for SystemSink {
    fn id(&self) -> &str {
        &self.id
    }

    async fn process(&self, msg: SharedMessage) -> Result<SinkDecision> {
        let json = serde_json::to_string(&*msg).map_err(|e| {
            Error::sink(format!(
                "System sink '{}' failed to serialize message: {}",
                self.id, e
            ))
        })?;

        let mut state = self.writer.lock().await;

        // Check rotation before writing
        self.rotate(&mut state).await?;

        // Write message
        state
            .inner
            .write_all(json.as_bytes())
            .await
            .map_err(|e| Error::sink(format!("Failed to write to system sink: {}", e)))?;
        state
            .inner
            .write_all(b"\n")
            .await
            .map_err(|e| Error::sink(format!("Failed to write newline: {}", e)))?;
        state
            .inner
            .flush()
            .await
            .map_err(|e| Error::sink(format!("Failed to flush system sink: {}", e)))?;

        // Update size tracking
        state.current_size += json.len() as u64 + 1;

        Ok(SinkDecision::default())
    }
}

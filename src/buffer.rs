//! Disk buffer for reliable message delivery

use async_trait::async_trait;
use uuid::Uuid;

use crate::error::Result;
use crate::message::Message;

/// Disk buffer abstraction for reliable delivery
#[async_trait]
pub trait DiskBuffer: Send + Sync {
    /// Push a message to the buffer
    async fn push(&self, msg: &Message) -> Result<()>;

    /// Pop a message from the buffer (does not remove it)
    async fn pop(&self) -> Result<Option<Message>>;

    /// Acknowledge a message (remove from buffer after successful delivery)
    async fn ack(&self, id: Uuid) -> Result<()>;

    /// Get the number of pending messages
    async fn pending_count(&self) -> usize;
}

/// JSONL-based disk buffer implementation
pub struct JsonlBuffer {
    path: std::path::PathBuf,
}

impl JsonlBuffer {
    /// Create a new JSONL buffer at the given path
    pub fn new(path: impl Into<std::path::PathBuf>) -> Self {
        Self { path: path.into() }
    }
}

#[async_trait]
impl DiskBuffer for JsonlBuffer {
    async fn push(&self, msg: &Message) -> Result<()> {
        use std::io::Write;
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)?;
        let line = serde_json::to_string(msg)?;
        writeln!(file, "{}", line)?;
        Ok(())
    }

    async fn pop(&self) -> Result<Option<Message>> {
        // TODO: Implement proper pop with tracking
        Ok(None)
    }

    async fn ack(&self, _id: Uuid) -> Result<()> {
        // TODO: Implement ack tracking
        Ok(())
    }

    async fn pending_count(&self) -> usize {
        // TODO: Implement count
        0
    }
}

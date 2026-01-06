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
        // TODO(core): Implement proper pop with tracking
        //
        // Implementation requirements:
        // 1. Read the first unacknowledged message from the buffer file
        // 2. Track which messages are "in-flight" (popped but not acked)
        // 3. Return None if buffer is empty or all messages are in-flight
        //
        // Design considerations:
        // - Need separate tracking file or in-memory state for in-flight messages
        // - Must handle process restart: re-deliver in-flight messages
        // - Consider using a write-ahead log pattern
        //
        // Current behavior: Always returns None (buffer is effectively disabled)
        Ok(None)
    }

    async fn ack(&self, _id: Uuid) -> Result<()> {
        // TODO(core): Implement ack tracking
        //
        // Implementation requirements:
        // 1. Mark the message with given ID as successfully delivered
        // 2. Eventually compact the buffer file to remove acked messages
        //
        // Design considerations:
        // - Could use a separate .ack file or embed status in main file
        // - Compaction should be triggered periodically, not on every ack
        // - Must be crash-safe: don't lose ack state on restart
        //
        // Current behavior: No-op (messages are never removed from buffer)
        Ok(())
    }

    async fn pending_count(&self) -> usize {
        // TODO(core): Implement count
        //
        // Should return: total messages in file - acked messages
        //
        // Current behavior: Always returns 0
        0
    }
}

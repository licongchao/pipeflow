//! Blackhole sink that discards all messages
//!
//! Used as the default sink for internal sources (dlq, metrics, alert)
//! when no explicit sink is configured.

use async_trait::async_trait;

use crate::error::Result;
use crate::message::Message;
use crate::sink::Sink;

/// Blackhole sink that silently discards all messages
pub struct BlackholeSink {
    id: String,
}

impl BlackholeSink {
    /// Create a new blackhole sink with the given ID
    pub fn new(id: impl Into<String>) -> Self {
        Self { id: id.into() }
    }
}

#[async_trait]
impl Sink for BlackholeSink {
    fn id(&self) -> &str {
        &self.id
    }

    async fn process(&self, _msg: Message) -> Result<()> {
        // Silently discard the message
        Ok(())
    }
}

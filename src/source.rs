//! Source trait and implementations

use async_trait::async_trait;
use tokio::sync::broadcast;

use crate::error::Result;
use crate::message::Message;
use tokio::sync::mpsc::Sender;

pub mod http_client;
pub mod internal;

/// Source produces messages into the pipeline
#[async_trait]
pub trait Source: Send + Sync {
    /// Unique node identifier
    fn id(&self) -> &str;

    /// Start the source and send messages to the provided sender
    ///
    /// This method runs until shutdown is signaled or an unrecoverable error occurs.
    async fn run(&self, sender: Sender<Message>, shutdown: broadcast::Receiver<()>) -> Result<()>;
}

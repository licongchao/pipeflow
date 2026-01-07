use async_trait::async_trait;
use pipeflow::error::Result;
use pipeflow::message::Message;
use pipeflow::sink::Sink;
use std::sync::{Arc, Mutex};

/// Test sink that captures messages for verification
#[derive(Debug, Clone, Default)]
pub struct CaptureSink {
    id: String,
    messages: Arc<Mutex<Vec<Message>>>,
}

impl CaptureSink {
    pub fn new(id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            messages: Arc::new(Mutex::new(Vec::new())),
        }
    }

    pub fn messages(&self) -> Vec<Message> {
        self.messages.lock().unwrap().clone()
    }
}

#[async_trait]
impl Sink for CaptureSink {
    fn id(&self) -> &str {
        &self.id
    }

    async fn process(&self, msg: Message) -> Result<()> {
        self.messages.lock().unwrap().push(msg);
        Ok(())
    }
}

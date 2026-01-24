//! Source trait and implementations

use async_trait::async_trait;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{broadcast, mpsc};

use crate::common::message::SharedMessage;
use crate::error::Result;

#[cfg(feature = "file")]
pub mod file;
#[cfg(feature = "http-client")]
pub mod http_client;
#[cfg(feature = "http-server")]
pub mod http_server;
#[cfg(feature = "redis")]
pub mod redis;
#[cfg(feature = "database")]
pub mod sql;

/// Callback invoked when a source sends a message successfully.
pub type SendHook = Arc<dyn Fn() + Send + Sync>;

/// Audit hook for sending audit records when a source emits a message.
pub type AuditHook = Arc<dyn Fn(&str) + Send + Sync>;

/// Error hook for reporting source errors to the system channel.
/// Called with error message when a source encounters an error.
pub type ErrorHook = Arc<dyn Fn(String) + Send + Sync>;

/// Drop hook for reporting dropped messages when sending to targets.
pub type DropHook = Arc<dyn Fn(&str, TargetKind, DropReason) + Send + Sync>;

/// Kind of downstream target.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TargetKind {
    /// A transform node.
    Transform,
    /// A sink node.
    Sink,
    /// An internal system channel.
    Internal,
}

/// Reason a message could not be delivered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DropReason {
    /// Target channel buffer was full.
    Full,
    /// Target channel was closed.
    Closed,
}

/// Target sender metadata and channel handle.
#[derive(Clone)]
pub struct TargetSender {
    /// Target node ID.
    pub id: String,
    /// Target node kind.
    pub kind: TargetKind,
    /// Channel sender for the target.
    pub sender: mpsc::Sender<SharedMessage>,
}

/// Sender wrapper that allows metric hooks without changing source behavior.
#[derive(Clone)]
pub struct MessageSender {
    targets: Vec<TargetSender>,
    target_index: HashMap<String, usize>,
    on_send: Option<SendHook>,
    on_audit: Option<AuditHook>,
    on_error: Option<ErrorHook>,
    on_drop: Option<DropHook>,
    ttl: Option<Value>,
}

impl MessageSender {
    /// Create a new message sender with an optional send hook.
    pub fn new(targets: Vec<TargetSender>, on_send: Option<SendHook>) -> Self {
        let target_index = targets
            .iter()
            .enumerate()
            .map(|(idx, target)| (target.id.clone(), idx))
            .collect();
        Self {
            targets,
            target_index,
            on_send,
            on_audit: None,
            on_error: None,
            on_drop: None,
            ttl: None,
        }
    }

    /// Set the audit hook for this sender.
    pub fn with_audit_hook(mut self, hook: AuditHook) -> Self {
        self.on_audit = Some(hook);
        self
    }

    /// Set the TTL to attach to outgoing messages.
    pub fn with_ttl(mut self, ttl: Option<Value>) -> Self {
        self.ttl = ttl;
        self
    }

    /// Set the error hook for this sender.
    pub fn with_error_hook(mut self, hook: ErrorHook) -> Self {
        self.on_error = Some(hook);
        self
    }

    /// Set the drop hook for this sender.
    pub fn with_drop_hook(mut self, hook: DropHook) -> Self {
        self.on_drop = Some(hook);
        self
    }

    /// Report an error through the error hook.
    ///
    /// This is used by sources to report fetch/read errors to the system
    /// event and audit channels, ensuring consistent error handling across
    /// source/transform/sink.
    pub fn report_error(&self, error: &str) {
        if let Some(ref hook) = self.on_error {
            hook(error.to_string());
        }
    }

    /// Send a message to all targets.
    pub fn send(&self, msg: SharedMessage) -> Result<usize> {
        self.send_to(msg, None)
    }

    /// Send a message to a subset of targets.
    pub fn send_to(&self, msg: SharedMessage, target_ids: Option<&[String]>) -> Result<usize> {
        if matches!(target_ids, Some(ids) if ids.is_empty()) {
            return Err(crate::error::Error::source(
                "failed to send message: empty target list".to_string(),
            ));
        }

        let mut msg = msg;
        if let Some(ttl) = &self.ttl {
            let meta = &mut Arc::make_mut(&mut msg).meta;
            if meta.ttl.is_none() {
                meta.ttl = Some(ttl.clone());
            }
        }

        let message_id = msg.meta.id.to_string();
        let mut sent = 0usize;
        let mut send_to_target = |target: &TargetSender| match target.sender.try_send(msg.clone()) {
            Ok(()) => {
                sent += 1;
            }
            Err(mpsc::error::TrySendError::Full(_)) => {
                if let Some(ref hook) = self.on_drop {
                    hook(&target.id, target.kind, DropReason::Full);
                }
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                if let Some(ref hook) = self.on_drop {
                    hook(&target.id, target.kind, DropReason::Closed);
                }
            }
        };

        if let Some(target_ids) = target_ids {
            for target_id in target_ids {
                if let Some(index) = self.target_index.get(target_id)
                    && let Some(target) = self.targets.get(*index)
                {
                    send_to_target(target);
                }
            }
        } else {
            for target in &self.targets {
                send_to_target(target);
            }
        }

        if sent > 0 {
            if let Some(ref hook) = self.on_send {
                hook();
            }
            if let Some(ref audit_hook) = self.on_audit {
                audit_hook(&message_id);
            }
            Ok(sent)
        } else {
            Err(crate::error::Error::source(
                "failed to send message: no downstream targets available".to_string(),
            ))
        }
    }
}

/// Source produces messages into the pipeline
#[async_trait]
pub trait Source: Send + Sync {
    /// Unique node identifier
    fn id(&self) -> &str;

    /// Start the source and send messages to the provided sender
    ///
    /// This method runs until shutdown is signaled or an unrecoverable error occurs.
    /// Sources should wrap messages in Arc before sending to avoid expensive clones
    /// when fan-out to multiple downstream targets.
    async fn run(&self, sender: MessageSender, shutdown: broadcast::Receiver<()>) -> Result<()>;
}

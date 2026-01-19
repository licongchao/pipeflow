//! Engine for DAG construction and execution

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use serde::Serialize;
use tokio::sync::{broadcast, mpsc};

use crate::common::message::Message;
use crate::common::types::{Audit, Event};
use crate::config::Config;
use crate::error::Result;
use crate::sink::Sink;
use crate::source::Source;
use crate::source::system::{AUDIT_SOURCE_ID, DLQ_SOURCE_ID, EVENT_SOURCE_ID};
use crate::transform::Transform;

mod build;
mod run;
mod system;
mod tasks;

pub use system::SystemChannels;

use self::build::{build_sink, build_source, build_transform};
use self::system::{build_system_sink, build_system_source};

/// Pipeline metrics for observability
///
/// Thread-safe counters tracking message flow through the pipeline.
/// All counters use relaxed ordering for minimal overhead.
#[derive(Debug, Default)]
pub struct PipelineMetrics {
    /// Total messages sent by sources
    pub messages_sent: AtomicU64,
    /// Total messages received by sinks
    pub messages_received: AtomicU64,
    /// Total messages dropped due to buffer overflow
    pub messages_dropped: AtomicU64,
    /// Total processing errors (transform + sink)
    pub errors: AtomicU64,
    /// Total messages sent to DLQ
    pub dlq_sent: AtomicU64,
    /// Total audit records dropped due to channel full
    pub audit_dropped: AtomicU64,
}

impl PipelineMetrics {
    /// Record a message sent by a source
    pub fn record_sent(&self) {
        self.messages_sent.fetch_add(1, Ordering::Relaxed);
    }

    /// Record a message received by a sink
    pub fn record_received(&self) {
        self.messages_received.fetch_add(1, Ordering::Relaxed);
    }

    /// Record messages dropped due to buffer overflow
    pub fn record_dropped(&self, count: u64) {
        self.messages_dropped.fetch_add(count, Ordering::Relaxed);
    }

    /// Record a processing error
    pub fn record_error(&self) {
        self.errors.fetch_add(1, Ordering::Relaxed);
    }

    /// Record a message sent to DLQ
    pub fn record_dlq(&self) {
        self.dlq_sent.fetch_add(1, Ordering::Relaxed);
    }

    /// Record an audit record dropped due to channel full
    pub fn record_audit_dropped(&self) {
        self.audit_dropped.fetch_add(1, Ordering::Relaxed);
    }

    /// Get a snapshot of current metrics
    pub fn snapshot(&self) -> MetricsSnapshot {
        MetricsSnapshot {
            messages_sent: self.messages_sent.load(Ordering::Relaxed),
            messages_received: self.messages_received.load(Ordering::Relaxed),
            messages_dropped: self.messages_dropped.load(Ordering::Relaxed),
            errors: self.errors.load(Ordering::Relaxed),
            dlq_sent: self.dlq_sent.load(Ordering::Relaxed),
            audit_dropped: self.audit_dropped.load(Ordering::Relaxed),
        }
    }
}

/// Immutable snapshot of pipeline metrics
#[derive(Debug, Clone, Serialize)]
pub struct MetricsSnapshot {
    /// Total messages sent by sources
    pub messages_sent: u64,
    /// Total messages received by sinks
    pub messages_received: u64,
    /// Total messages dropped due to buffer overflow
    pub messages_dropped: u64,
    /// Total processing errors
    pub errors: u64,
    /// Total messages sent to DLQ
    pub dlq_sent: u64,
    /// Total audit records dropped due to channel full
    pub audit_dropped: u64,
}

/// Engine represents an executable data pipeline
pub struct Engine {
    config: Config,
    sources: HashMap<String, Arc<dyn Source>>,
    transforms: HashMap<String, Arc<dyn Transform>>,
    sinks: HashMap<String, Arc<dyn Sink>>,
    shutdown_tx: broadcast::Sender<()>,
    /// System channels for DLQ/Event/Notify sources
    system_channels: Option<SystemChannels>,
    /// Pending system receivers to be consumed during build
    /// Key: source ID (e.g., "source::system::dlq"), Value: boxed receiver
    pending_system_receivers: HashMap<String, Box<dyn std::any::Any + Send>>,
    /// Pipeline metrics for observability
    metrics: Arc<PipelineMetrics>,
}

impl Engine {
    /// Create a new pipeline from configuration
    pub fn from_config(mut config: Config) -> Result<Self> {
        // Ensure config is normalized and validated even when constructed programmatically
        // (e.g. via `Config::from_yaml()`).-
        config.normalize()?;
        config.validate()?;

        let (shutdown_tx, _) = broadcast::channel(1);

        Ok(Self {
            config,
            sources: HashMap::new(),
            transforms: HashMap::new(),
            sinks: HashMap::new(),
            shutdown_tx,
            system_channels: None,
            pending_system_receivers: HashMap::new(),
            metrics: Arc::new(PipelineMetrics::default()),
        })
    }

    /// Load pipeline from a YAML file
    pub fn from_file(path: impl AsRef<std::path::Path>) -> Result<Self> {
        let config = Config::from_file(path)?;
        Self::from_config(config)
    }

    /// Build the pipeline nodes from configuration.
    ///
    /// Note: `Engine::from_config()` normalizes and validates the config.
    pub async fn build(&mut self) -> Result<()> {
        // Create system channels for built-in system sources
        self.setup_system_channels();

        // Use index-based iteration to avoid cloning entire config vectors.
        // This works around borrow checker limitations while keeping zero-copy access.

        // Build sources
        // Clone config data upfront to avoid borrow conflicts with &mut self in build_source
        let source_configs: Vec<_> = self
            .config
            .pipeline
            .sources
            .iter()
            .map(|cfg| (cfg.id.clone(), cfg.source_type.clone(), cfg.config.clone()))
            .collect();
        for (id, source_type, config) in source_configs {
            let source = build_source(&id, &source_type, &config, &self.config.system)?;
            self.sources.insert(id, source);
        }

        // Build system sources
        for system_id in crate::source::system::VALID_SYSTEM_SOURCE_IDS {
            let source = build_system_source(system_id, &mut self.pending_system_receivers)?;
            self.sources.insert(system_id.to_string(), source);
        }

        // Build transforms
        for i in 0..self.config.pipeline.transforms.len() {
            let transform_config = &self.config.pipeline.transforms[i];
            let transform = build_transform(transform_config)?;
            let id = transform_config.id.clone();
            self.transforms.insert(id, transform);
        }

        // Build sinks
        #[cfg(feature = "database")]
        let mut pg_registry =
            crate::common::PgPoolRegistry::new(self.config.system.database.postgres.clone());

        for i in 0..self.config.pipeline.sinks.len() {
            let sink_config = &self.config.pipeline.sinks[i];
            let sink = build_sink(
                sink_config,
                &self.config.system,
                #[cfg(feature = "database")]
                &mut pg_registry,
            )
            .await?;
            let id = sink_config.id.clone();
            self.sinks.insert(id, sink);
        }

        // Build system sinks (only if enabled)
        for system_sink_id in crate::sink::system::VALID_SYSTEM_SINK_IDS {
            if let Some(sink) = build_system_sink(system_sink_id, &self.config.system).await? {
                self.sinks.insert(system_sink_id.to_string(), sink);
            }
        }

        Ok(())
    }

    /// Setup system channels for built-in sources
    fn setup_system_channels(&mut self) {
        let channel_size = self.config.system.channel_size();
        let (dlq_tx, dlq_rx) = mpsc::channel::<Message>(channel_size);
        let (event_tx, event_rx) = mpsc::channel::<Event>(channel_size);
        let (audit_tx, audit_rx) = mpsc::channel::<Audit>(channel_size);

        self.system_channels = Some(SystemChannels {
            dlq: dlq_tx,
            event: event_tx,
            audit: audit_tx,
        });

        self.pending_system_receivers
            .insert(DLQ_SOURCE_ID.to_string(), Box::new(dlq_rx));
        self.pending_system_receivers
            .insert(EVENT_SOURCE_ID.to_string(), Box::new(event_rx));
        self.pending_system_receivers
            .insert(AUDIT_SOURCE_ID.to_string(), Box::new(audit_rx));
    }
}

#[cfg(test)]
mod tests;

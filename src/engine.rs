//! Engine for DAG construction and execution

use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::broadcast;

use crate::config::Config;
use crate::error::{Error, Result};
use crate::message::DeadLetter;
use crate::sink::Sink;
use crate::source::Source;
use crate::source::internal::{Alert, Event};
use crate::transform::Transform;
use tokio::sync::mpsc::{self, Receiver, Sender};

/// Engine represents an executable data pipeline
pub struct Engine {
    config: Config,
    sources: HashMap<String, Arc<dyn Source>>,
    transforms: HashMap<String, Arc<dyn Transform>>,
    sinks: HashMap<String, Arc<dyn Sink>>,
    shutdown_tx: broadcast::Sender<()>,
    /// DLQ channel sender - used by sinks to send failed messages
    dlq_sender: Sender<DeadLetter>,
    /// DLQ channel receiver - consumed when building the DLQ source
    dlq_receiver: Option<Receiver<DeadLetter>>,
    /// Alert channel sender - used internally to emit alerts
    alert_sender: Sender<Alert>,
    /// Alert channel receiver - consumed when building the alert source
    alert_receiver: Option<Receiver<Alert>>,
    /// Event channel sender - used internally to emit events
    event_sender: Sender<Event>,
    /// Event channel receiver - consumed when building the event source
    event_receiver: Option<Receiver<Event>>,
}

impl Engine {
    /// Create a new pipeline from configuration
    pub fn from_config(config: Config) -> Result<Self> {
        let (shutdown_tx, _) = broadcast::channel(1);

        // Internal channels use helper to derive config
        let internal_buffer_config = config.global.buffer.clone();

        let (dlq_sender, dlq_receiver) = mpsc::channel(internal_buffer_config.size.unwrap_or(1024));
        let (alert_sender, alert_receiver) =
            mpsc::channel(internal_buffer_config.size.unwrap_or(1024));
        let (event_sender, event_receiver) =
            mpsc::channel(internal_buffer_config.size.unwrap_or(1024));

        Ok(Self {
            config,
            sources: HashMap::new(),
            transforms: HashMap::new(),
            sinks: HashMap::new(),
            shutdown_tx,
            dlq_sender,
            dlq_receiver: Some(dlq_receiver),
            alert_sender,
            alert_receiver: Some(alert_receiver),
            event_sender,
            event_receiver: Some(event_receiver),
        })
    }

    /// Load pipeline from a YAML file
    pub fn from_file(path: impl AsRef<std::path::Path>) -> Result<Self> {
        let config = Config::from_file(path)?;
        Self::from_config(config)
    }

    /// Build the pipeline nodes from configuration
    pub fn build(&mut self) -> Result<()> {
        // Clone config to avoid borrow conflicts with &mut self methods
        let source_configs = self.config.pipeline.sources.clone();
        let transform_configs = self.config.pipeline.transforms.clone();
        let sink_configs = self.config.pipeline.sinks.clone();

        // Build sources
        for source_config in &source_configs {
            let source = self.build_source(source_config)?;
            self.sources.insert(source_config.id.clone(), source);
        }

        // Build transforms
        for transform_config in &transform_configs {
            let transform = self.build_transform(transform_config)?;
            self.transforms
                .insert(transform_config.id.clone(), transform);
        }

        // Build sinks
        for sink_config in &sink_configs {
            let sink = self.build_sink(sink_config)?;
            self.sinks.insert(sink_config.id.clone(), sink);
        }

        Ok(())
    }

    fn build_source(&mut self, config: &crate::config::SourceConfig) -> Result<Arc<dyn Source>> {
        use crate::source::internal::{
            ALERT_SOURCE_ID, AlertSource, DLQ_SOURCE_ID, DlqSource, EVENT_SOURCE_ID, EventSource,
        };

        match config.source_type.as_str() {
            "http_client" => {
                // TODO: Build HTTP client source (polling)
                Err(Error::config("http_client source not yet implemented"))
            }
            "http_server" => {
                // TODO: Build HTTP server source (webhook receiver)
                Err(Error::config("http_server source not yet implemented"))
            }
            "internal" => {
                // Internal sources must use built-in IDs (validated in config)
                match config.id.as_str() {
                    DLQ_SOURCE_ID => {
                        let receiver = self
                            .dlq_receiver
                            .take()
                            .ok_or_else(|| Error::config("DLQ source can only be created once"))?;
                        Ok(Arc::new(DlqSource::new(receiver)))
                    }
                    EVENT_SOURCE_ID => {
                        let receiver = self.event_receiver.take().ok_or_else(|| {
                            Error::config("Event source can only be created once")
                        })?;
                        Ok(Arc::new(EventSource::new(receiver)))
                    }
                    ALERT_SOURCE_ID => {
                        let receiver = self.alert_receiver.take().ok_or_else(|| {
                            Error::config("Alert source can only be created once")
                        })?;
                        Ok(Arc::new(AlertSource::new(receiver)))
                    }
                    _ => Err(Error::config(format!(
                        "Unknown internal source ID: {}",
                        config.id
                    ))),
                }
            }
            other => Err(Error::config(format!("Unknown source type: {}", other))),
        }
    }

    fn build_transform(
        &self,
        config: &crate::config::TransformConfig,
    ) -> Result<Arc<dyn Transform>> {
        match config.transform_type.as_str() {
            "remap" => {
                // TODO: Build remap transform
                Err(Error::config("remap transform not yet implemented"))
            }
            "filter" => {
                // TODO: Build filter transform
                Err(Error::config("filter transform not yet implemented"))
            }
            "aggregate" => {
                // TODO: Build aggregate transform
                Err(Error::config("aggregate transform not yet implemented"))
            }
            other => Err(Error::config(format!("Unknown transform type: {}", other))),
        }
    }

    fn build_sink(&self, config: &crate::config::SinkConfig) -> Result<Arc<dyn Sink>> {
        use crate::sink::blackhole::BlackholeSink;

        match config.sink_type.as_str() {
            "console" => {
                // TODO: Build console sink
                Err(Error::config("console sink not yet implemented"))
            }
            "file" => {
                // TODO: Build file sink
                Err(Error::config("file sink not yet implemented"))
            }
            "blackhole" => Ok(Arc::new(BlackholeSink::new(&config.id))),
            "database" => {
                // TODO: Build database sink
                Err(Error::config("database sink not yet implemented"))
            }
            "internal" => {
                // TODO: Build internal sink
                Err(Error::config("internal sink not yet implemented"))
            }
            other => Err(Error::config(format!("Unknown sink type: {}", other))),
        }
    }

    /// Run the pipeline
    ///
    /// # Current Status: NOT IMPLEMENTED
    ///
    /// This method currently does nothing. The pipeline execution logic
    /// needs to be implemented before this framework is usable.
    pub async fn run(self) -> Result<()> {
        // TODO(core): Implement pipeline execution
        //
        // Implementation steps required:
        // 1. Create bounded channels between nodes based on config.channel settings
        // 2. Wire up the DAG topology:
        //    - Each source output connects to its downstream transforms/sinks
        //    - Each transform output connects to its downstream transforms/sinks
        // 3. Spawn async tasks for each node:
        //    - Sources: produce messages on their output channels
        //    - Transforms: consume from input, process, send to output
        //    - Sinks: consume from input, write to destination
        // 4. Handle graceful shutdown via broadcast channel
        // 5. Implement error propagation to Dead Letter Queue
        // 6. Handle backpressure based on channel strategy
        //
        // Key considerations:
        // - Fan-out: One source can feed multiple downstream nodes
        // - Message tracking: Preserve correlation_id through chain
        // - Chain depth: Check and reject messages exceeding max depth
        // - DLQ: Route failed messages to dead letter sink
        tracing::warn!("Engine::run() is not implemented - pipeline will not execute");
        tracing::info!("Engine started (no-op)");
        Ok(())
    }

    /// Shutdown the pipeline gracefully
    pub fn shutdown(&self) {
        let _ = self.shutdown_tx.send(());
    }

    /// Get the DLQ sender for sending failed messages
    ///
    /// Sinks use this to route failed messages to the Dead Letter Queue.
    pub fn dlq_sender(&self) -> &Sender<DeadLetter> {
        &self.dlq_sender
    }

    /// Get the alert sender for emitting internal alerts
    pub fn alert_sender(&self) -> &Sender<Alert> {
        &self.alert_sender
    }

    /// Get the event sender for emitting internal events
    pub fn event_sender(&self) -> &Sender<Event> {
        &self.event_sender
    }
}

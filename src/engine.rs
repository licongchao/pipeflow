//! Engine for DAG construction and execution

use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::broadcast;

use crate::config::Config;
use crate::error::{Error, Result};
use crate::message::{DeadLetter, Message};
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
                use crate::source::http_client::HttpClientSource;
                let source = HttpClientSource::from_config(&config.id, &config.config)?;
                Ok(Arc::new(source))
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
                use crate::sink::console::ConsoleSink;
                let sink = ConsoleSink::from_config(&config.id, &config.config);
                Ok(Arc::new(sink))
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

    /// Run the pipeline with a custom shutdown signal
    ///
    /// This method is primarily used for testing or when programmatically controlling
    /// the pipeline lifecycle. For standard execution, use `run()`.
    ///
    /// # Arguments
    ///
    /// * `shutdown_signal` - A future that completes when the pipeline should shut down
    pub async fn run_with_signal<F>(self, shutdown_signal: F) -> Result<()>
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        tracing::info!("Starting pipeline execution");

        // Get buffer size from global config
        let buffer_size = self.config.global.buffer.size.unwrap_or(1024);

        // Build source_id -> (sender, receiver) mapping
        // Each source gets one channel; sinks that reference it will clone the receiver
        let mut source_channels: HashMap<String, mpsc::Sender<Message>> = HashMap::new();
        let mut source_receivers: HashMap<String, mpsc::Receiver<Message>> = HashMap::new();

        for source_id in self.sources.keys() {
            let (tx, rx) = mpsc::channel(buffer_size);
            source_channels.insert(source_id.clone(), tx);
            source_receivers.insert(source_id.clone(), rx);
        }

        // Spawn source tasks
        let mut source_handles = Vec::new();
        for (source_id, source) in &self.sources {
            let sender = source_channels
                .get(source_id)
                .expect("source channel must exist")
                .clone();
            let shutdown_rx = self.shutdown_tx.subscribe();
            let source = Arc::clone(source);
            let source_id_clone = source_id.clone();

            let handle = tokio::spawn(async move {
                if let Err(e) = source.run(sender, shutdown_rx).await {
                    tracing::error!(source_id = %source_id_clone, error = %e, "Source task failed");
                }
            });
            source_handles.push(handle);
        }

        // Spawn sink tasks
        // For each sink, find its input sources and consume from their channels
        let mut sink_handles = Vec::new();
        for (sink_id, sink) in &self.sinks {
            // Find the sink config to get its inputs
            let sink_config = self
                .config
                .pipeline
                .sinks
                .iter()
                .find(|s| &s.id == sink_id)
                .expect("sink config must exist");

            // For simplicity, we handle the first input only
            // (full fan-in support would require merging multiple receivers)
            if let Some(input_id) = sink_config.inputs.first() {
                if let Some(rx) = source_receivers.remove(input_id) {
                    let sink = Arc::clone(sink);
                    let sink_id_clone = sink_id.clone();
                    let mut rx = rx;

                    let handle = tokio::spawn(async move {
                        tracing::info!(sink_id = %sink_id_clone, "Sink task started");
                        while let Some(msg) = rx.recv().await {
                            if let Err(e) = sink.process(msg).await {
                                tracing::error!(
                                    sink_id = %sink_id_clone,
                                    error = %e,
                                    "Sink failed to process message"
                                );
                            }
                        }
                        tracing::info!(sink_id = %sink_id_clone, "Sink task completed");
                    });
                    sink_handles.push(handle);
                } else {
                    tracing::warn!(
                        sink_id = %sink_id,
                        input_id = %input_id,
                        "Sink input source not found or already consumed"
                    );
                }
            } else {
                tracing::warn!(sink_id = %sink_id, "Sink has no inputs configured");
            }
        }

        tracing::info!(
            sources = self.sources.len(),
            sinks = self.sinks.len(),
            "Pipeline running"
        );

        // Wait for shutdown signal
        shutdown_signal.await;

        tracing::info!("Shutdown signal received, stopping pipeline...");

        // Send shutdown signal to all sources
        let _ = self.shutdown_tx.send(());

        // Drop all senders to close channels and unblock receivers
        drop(source_channels);

        // Wait for all tasks to complete with timeout
        let shutdown_timeout = tokio::time::Duration::from_secs(5);

        for handle in source_handles {
            let _ = tokio::time::timeout(shutdown_timeout, handle).await;
        }
        for handle in sink_handles {
            let _ = tokio::time::timeout(shutdown_timeout, handle).await;
        }

        tracing::info!("Pipeline shutdown complete");
        Ok(())
    }

    /// Run the pipeline
    ///
    /// Executes the pipeline by:
    /// 1. Building channel connections between sources and sinks
    /// 2. Spawning async tasks for each source and sink
    /// 3. Waiting for shutdown signal (Ctrl+C)
    /// 4. Gracefully shutting down all tasks
    pub async fn run(self) -> Result<()> {
        let signal = async {
            let _ = tokio::signal::ctrl_c().await;
        };
        self.run_with_signal(signal).await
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

    /// Replace a source node for testing/interception
    pub fn replace_source(&mut self, id: &str, source: Arc<dyn Source>) {
        self.sources.insert(id.to_string(), source);
    }

    /// Replace a sink node for testing/verification
    pub fn replace_sink(&mut self, id: &str, sink: Arc<dyn Sink>) {
        self.sinks.insert(id.to_string(), sink);
    }
}

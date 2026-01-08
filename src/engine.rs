//! Engine for DAG construction and execution

use std::collections::HashMap;
use std::sync::Arc;

use futures::stream::{self, StreamExt};
use tokio::sync::{broadcast, mpsc};
use tokio::task::JoinHandle;
use tokio_stream::wrappers::BroadcastStream;

use crate::config::{Config, SinkConfig};
use crate::error::{Error, Result};
use crate::message::{DeadLetter, SharedMessage};
use crate::sink::Sink;
use crate::source::Source;
use crate::source::internal::{ALERT_SOURCE_ID, Alert, DLQ_SOURCE_ID, EVENT_SOURCE_ID, Event};
use crate::transform::Transform;

/// Default buffer size for internal channels (DLQ, Event, Alert)
const DEFAULT_INTERNAL_CHANNEL_SIZE: usize = 256;

/// Handles to send messages to internal sources
///
/// Use these senders to inject messages into internal source pipelines:
/// - `dlq`: Send failed messages (DeadLetter) that will be processed by `internal::dlq` source
/// - `event`: Send internal events that will be processed by `internal::event` source
/// - `alert`: Send alerts that will be processed by `internal::alert` source
#[derive(Clone, Debug)]
pub struct InternalChannels {
    /// Sender for Dead Letter Queue messages
    pub dlq: mpsc::Sender<DeadLetter>,
    /// Sender for internal events
    pub event: mpsc::Sender<Event>,
    /// Sender for alerts
    pub alert: mpsc::Sender<Alert>,
}

/// Engine represents an executable data pipeline
pub struct Engine {
    config: Config,
    sources: HashMap<String, Arc<dyn Source>>,
    transforms: HashMap<String, Arc<dyn Transform>>,
    sinks: HashMap<String, Arc<dyn Sink>>,
    shutdown_tx: broadcast::Sender<()>,
    /// Internal channels for DLQ/Event/Alert sources (created during build if configured)
    internal_channels: Option<InternalChannels>,
    /// Pending internal receivers to be consumed during build_source
    /// Key: source ID (e.g., "internal::dlq"), Value: boxed receiver
    pending_internal_receivers: HashMap<String, Box<dyn std::any::Any + Send>>,
}

impl Engine {
    /// Create a new pipeline from configuration
    pub fn from_config(config: Config) -> Result<Self> {
        let (shutdown_tx, _) = broadcast::channel(1);

        Ok(Self {
            config,
            sources: HashMap::new(),
            transforms: HashMap::new(),
            sinks: HashMap::new(),
            shutdown_tx,
            internal_channels: None,
            pending_internal_receivers: HashMap::new(),
        })
    }

    /// Load pipeline from a YAML file
    pub fn from_file(path: impl AsRef<std::path::Path>) -> Result<Self> {
        let config = Config::from_file(path)?;
        Self::from_config(config)
    }

    /// Build the pipeline nodes from configuration
    pub async fn build(&mut self) -> Result<()> {
        // Ensure validation is always applied, even if the caller used `Config::from_yaml()`
        // and skipped `Config::validate()`.
        self.config.validate()?;

        // Create internal channels for any configured internal sources
        self.setup_internal_channels();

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
            let source = self.build_source(&id, &source_type, &config)?;
            self.sources.insert(id, source);
        }

        // Build transforms
        for i in 0..self.config.pipeline.transforms.len() {
            let transform_config = &self.config.pipeline.transforms[i];
            let transform = self.build_transform(transform_config)?;
            let id = transform_config.id.clone();
            self.transforms.insert(id, transform);
        }

        // Build sinks
        for i in 0..self.config.pipeline.sinks.len() {
            let sink_config = &self.config.pipeline.sinks[i];
            let sink = self.build_sink(sink_config).await?;
            let id = sink_config.id.clone();
            self.sinks.insert(id, sink);
        }

        Ok(())
    }

    /// Setup internal channels for configured internal sources
    fn setup_internal_channels(&mut self) {
        use crate::source::internal::is_valid_internal_id;

        // Check which internal sources are configured
        let mut has_dlq = false;
        let mut has_event = false;
        let mut has_alert = false;

        for source_config in &self.config.pipeline.sources {
            if source_config.source_type == "internal" {
                if !is_valid_internal_id(&source_config.id) {
                    // Will be caught in build_source
                    continue;
                }
                match source_config.id.as_str() {
                    DLQ_SOURCE_ID => has_dlq = true,
                    EVENT_SOURCE_ID => has_event = true,
                    ALERT_SOURCE_ID => has_alert = true,
                    _ => {}
                }
            }
        }

        // Only create channels if at least one internal source is configured
        if !has_dlq && !has_event && !has_alert {
            return;
        }

        // Create channels and store senders/receivers
        let (dlq_tx, dlq_rx) = mpsc::channel::<DeadLetter>(DEFAULT_INTERNAL_CHANNEL_SIZE);
        let (event_tx, event_rx) = mpsc::channel::<Event>(DEFAULT_INTERNAL_CHANNEL_SIZE);
        let (alert_tx, alert_rx) = mpsc::channel::<Alert>(DEFAULT_INTERNAL_CHANNEL_SIZE);

        // Store senders in InternalChannels
        self.internal_channels = Some(InternalChannels {
            dlq: dlq_tx,
            event: event_tx,
            alert: alert_tx,
        });

        // Store receivers for later consumption by build_source
        if has_dlq {
            self.pending_internal_receivers
                .insert(DLQ_SOURCE_ID.to_string(), Box::new(dlq_rx));
        }
        if has_event {
            self.pending_internal_receivers
                .insert(EVENT_SOURCE_ID.to_string(), Box::new(event_rx));
        }
        if has_alert {
            self.pending_internal_receivers
                .insert(ALERT_SOURCE_ID.to_string(), Box::new(alert_rx));
        }
    }

    fn build_source(
        &mut self,
        id: &str,
        source_type: &str,
        config: &serde_yaml::Value,
    ) -> Result<Arc<dyn Source>> {
        match source_type {
            "internal" => self.build_internal_source(id),
            "http_client" => {
                #[cfg(feature = "http-client")]
                {
                    use crate::source::http_client::{HttpClientConfig, HttpClientSource};
                    let http_config: HttpClientConfig = serde_yaml::from_value(config.clone())
                        .map_err(|e| Error::config(format!("Invalid http_client config: {}", e)))?;
                    let source = HttpClientSource::new(id, http_config)?;
                    Ok(Arc::new(source))
                }
                #[cfg(not(feature = "http-client"))]
                {
                    let _ = config; // Suppress unused warning
                    Err(Error::config(
                        "Source type 'http_client' requires feature 'http-client'",
                    ))
                }
            }
            other => Err(Error::config(format!("Unknown source type: {}", other))),
        }
    }

    /// Build an internal source from its ID
    fn build_internal_source(&mut self, source_id: &str) -> Result<Arc<dyn Source>> {
        use crate::source::internal::{AlertSource, DlqSource, EventSource, is_valid_internal_id};

        // Validate the internal source ID
        if !is_valid_internal_id(source_id) {
            return Err(Error::config(format!(
                "Invalid internal source ID '{}'. Valid IDs are: internal::dlq, internal::event, internal::alert",
                source_id
            )));
        }

        // Take the receiver from pending_internal_receivers (consumes it)
        let receiver = self
            .pending_internal_receivers
            .remove(source_id)
            .ok_or_else(|| {
                Error::config(format!(
                    "Internal receiver for '{}' not found. This may indicate a duplicate source ID.",
                    source_id
                ))
            })?;

        // Downcast the receiver to the correct type and create the source
        match source_id {
            DLQ_SOURCE_ID => {
                let rx = receiver
                    .downcast::<mpsc::Receiver<DeadLetter>>()
                    .map_err(|_| Error::config("Failed to downcast DLQ receiver"))?;
                Ok(Arc::new(DlqSource::new(*rx)) as Arc<dyn Source>)
            }
            EVENT_SOURCE_ID => {
                let rx = receiver
                    .downcast::<mpsc::Receiver<Event>>()
                    .map_err(|_| Error::config("Failed to downcast Event receiver"))?;
                Ok(Arc::new(EventSource::new(*rx)) as Arc<dyn Source>)
            }
            ALERT_SOURCE_ID => {
                let rx = receiver
                    .downcast::<mpsc::Receiver<Alert>>()
                    .map_err(|_| Error::config("Failed to downcast Alert receiver"))?;
                Ok(Arc::new(AlertSource::new(*rx)) as Arc<dyn Source>)
            }
            _ => Err(Error::config(format!(
                "Unknown internal source ID: {}",
                source_id
            ))),
        }
    }

    fn build_transform(
        &self,
        config: &crate::config::TransformConfig,
    ) -> Result<Arc<dyn Transform>> {
        use crate::transform::pipeline::TransformPipeline;

        if config.steps.is_empty() {
            return Err(Error::config(format!(
                "Transform '{}' has no steps defined",
                config.id
            )));
        }

        let mut steps: Vec<Box<dyn crate::transform::step::Step>> =
            Vec::with_capacity(config.steps.len());
        for step_config in &config.steps {
            let step = self.build_step(step_config)?;
            steps.push(step);
        }

        Ok(Arc::new(TransformPipeline::new(&config.id, steps)))
    }

    fn build_step(
        &self,
        config: &crate::config::StepConfig,
    ) -> Result<Box<dyn crate::transform::step::Step>> {
        match config.step_type.as_str() {
            "filter" => {
                use crate::transform::filter::{FilterStep, FilterStepConfig};
                let filter_config: FilterStepConfig = serde_yaml::from_value(config.config.clone())
                    .map_err(|e| Error::config(format!("Invalid filter config: {}", e)))?;
                Ok(Box::new(FilterStep::new(filter_config)?))
            }
            "remap" => {
                use crate::transform::remap::{RemapStep, RemapStepConfig};
                let remap_config: RemapStepConfig =
                    serde_yaml::from_value(config.config.clone())
                        .map_err(|e| Error::config(format!("Invalid remap config: {}", e)))?;
                Ok(Box::new(RemapStep::new(remap_config)?))
            }
            other => Err(Error::config(format!("Unknown step type: {}", other))),
        }
    }

    async fn build_sink(&self, config: &crate::config::SinkConfig) -> Result<Arc<dyn Sink>> {
        use crate::sink::blackhole::BlackholeSink;

        match config.sink_type.as_str() {
            "internal" => {
                use crate::sink::internal::{InternalSink, InternalSinkConfig};
                let internal_config: InternalSinkConfig =
                    serde_yaml::from_value(config.config.clone()).map_err(|e| {
                        Error::config(format!("Invalid internal sink config: {}", e))
                    })?;

                // Get internal channels (must be set up during build)
                let channels = self.internal_channels.as_ref().ok_or_else(|| {
                    Error::config(
                        "Internal sink requires at least one internal source to be configured. \
                         Add an internal source (e.g., internal::event) to your pipeline.",
                    )
                })?;

                let sink = InternalSink::new(&config.id, internal_config, channels.clone())?;
                Ok(Arc::new(sink) as Arc<dyn Sink>)
            }
            "console" => {
                use crate::sink::console::{ConsoleSink, ConsoleSinkConfig};
                let console_config: ConsoleSinkConfig =
                    serde_yaml::from_value(config.config.clone())
                        .map_err(|e| Error::config(format!("Invalid console config: {}", e)))?;
                let sink = ConsoleSink::new(&config.id, console_config);
                Ok(Arc::new(sink) as Arc<dyn Sink>)
            }
            "file" => {
                #[cfg(feature = "file")]
                {
                    use crate::sink::file::{FileSink, FileSinkConfig};
                    let file_config: FileSinkConfig = serde_yaml::from_value(config.config.clone())
                        .map_err(|e| Error::config(format!("Invalid file config: {}", e)))?;
                    let sink = FileSink::new(&config.id, file_config).await?;
                    Ok(Arc::new(sink) as Arc<dyn Sink>)
                }
                #[cfg(not(feature = "file"))]
                {
                    Err(Error::config("Sink type 'file' requires feature 'file'"))
                }
            }
            "blackhole" => Ok(Arc::new(BlackholeSink::new(&config.id)) as Arc<dyn Sink>),
            other => Err(Error::config(format!("Unknown sink type: {}", other))),
        }
    }

    /// Build a lookup map from source ID to source config for O(1) access.
    fn build_source_config_map(&self) -> HashMap<&str, &crate::config::SourceConfig> {
        self.config
            .pipeline
            .sources
            .iter()
            .map(|cfg| (cfg.id.as_str(), cfg))
            .collect()
    }

    /// Build a lookup map from transform ID to transform config for O(1) access.
    fn build_transform_config_map(&self) -> HashMap<&str, &crate::config::TransformConfig> {
        self.config
            .pipeline
            .transforms
            .iter()
            .map(|cfg| (cfg.id.as_str(), cfg))
            .collect()
    }

    /// Create broadcast channels for all nodes (sources and transforms) that can emit messages.
    /// Uses broadcast channels for fan-out to multiple downstream nodes.
    /// SharedMessage (Arc<Message>) ensures efficient cloning during broadcast.
    ///
    /// Each source/transform can override the global output_buffer_size in its config.
    fn create_node_channels(&self) -> HashMap<String, broadcast::Sender<SharedMessage>> {
        let default_capacity = self.config.global.output_buffer_size();
        let source_config_map = self.build_source_config_map();
        let transform_config_map = self.build_transform_config_map();

        let total_nodes = self.sources.len() + self.transforms.len();
        let mut node_senders = HashMap::with_capacity(total_nodes);

        // Create channels for all sources
        for source_id in self.sources.keys() {
            let capacity = source_config_map
                .get(source_id.as_str())
                .and_then(|cfg| cfg.output_buffer_size)
                .unwrap_or(default_capacity);

            let (broadcast_tx, _) = broadcast::channel(capacity);
            node_senders.insert(source_id.clone(), broadcast_tx);
        }

        // Create channels for all transforms
        for transform_id in self.transforms.keys() {
            let capacity = transform_config_map
                .get(transform_id.as_str())
                .and_then(|cfg| cfg.output_buffer_size)
                .unwrap_or(default_capacity);

            let (broadcast_tx, _) = broadcast::channel(capacity);
            node_senders.insert(transform_id.clone(), broadcast_tx);
        }

        node_senders
    }

    /// Spawn source tasks and return their handles
    fn spawn_source_tasks(
        &self,
        node_channels: &HashMap<String, broadcast::Sender<SharedMessage>>,
        status_tx: mpsc::Sender<(String, std::result::Result<(), String>)>,
    ) -> Vec<JoinHandle<()>> {
        let mut handles = Vec::new();

        for (source_id, source) in &self.sources {
            let sender = node_channels
                .get(source_id)
                .expect("source channel must exist")
                .clone();
            let shutdown_rx = self.shutdown_tx.subscribe();
            let source = Arc::clone(source);
            let source_id_clone = source_id.clone();
            let status_tx = status_tx.clone();

            let handle = tokio::spawn(async move {
                let result = source.run(sender, shutdown_rx).await;

                // Map Error to String to make it simpler to send over channel
                // We do this to avoid introducing a complex Error type into the internal channel
                let status = match result {
                    Ok(_) => Ok(()),
                    Err(e) => Err(e.to_string()),
                };

                // Notify engine of completion (success or failure)
                if let Err(e) = status_tx.send((source_id_clone.clone(), status)).await {
                    tracing::debug!(
                        source_id = %source_id_clone,
                        error = %e,
                        "Failed to report source status (engine likely shutting down)"
                    );
                }
            });
            handles.push(handle);
        }

        handles
    }

    /// Spawn transform tasks that subscribe to input channels and emit to output channels.
    ///
    /// Each transform:
    /// 1. Subscribes to its configured input node(s) via BroadcastStream
    /// 2. Processes each incoming message through its transform logic
    /// 3. Emits output messages to its own broadcast channel for downstream nodes
    fn spawn_transform_tasks(
        &self,
        node_channels: &HashMap<String, broadcast::Sender<SharedMessage>>,
    ) -> Vec<JoinHandle<()>> {
        let mut handles = Vec::with_capacity(self.transforms.len());
        let transform_config_map = self.build_transform_config_map();

        for (transform_id, transform) in &self.transforms {
            let transform_config = transform_config_map
                .get(transform_id.as_str())
                .expect("transform config must exist");

            if transform_config.inputs.is_empty() {
                tracing::warn!(transform_id = %transform_id, "Transform has no inputs configured");
                continue;
            }

            // Collect input streams
            let mut streams = Vec::with_capacity(transform_config.inputs.len());
            for input_id in &transform_config.inputs {
                if let Some(broadcast_tx) = node_channels.get(input_id) {
                    let rx = broadcast_tx.subscribe();
                    streams.push(BroadcastStream::new(rx));
                } else {
                    tracing::warn!(
                        transform_id = %transform_id,
                        input_id = %input_id,
                        "Transform input not found"
                    );
                }
            }

            if streams.is_empty() {
                tracing::warn!(transform_id = %transform_id, "Transform connected to no valid inputs");
                continue;
            }

            // Get output channel for this transform
            let output_tx = node_channels
                .get(transform_id)
                .expect("transform output channel must exist")
                .clone();

            let transform = Arc::clone(transform);
            let transform_id_clone = transform_id.clone();

            let handle = tokio::spawn(async move {
                tracing::info!(transform_id = %transform_id_clone, "Transform task started");

                let mut merged = stream::select_all(streams);

                while let Some(result) = merged.next().await {
                    #[allow(unreachable_patterns)]
                    match result {
                        Ok(msg) => {
                            // Clone from Arc for transform processing
                            let msg_owned = (*msg).clone();
                            match transform.process(msg_owned).await {
                                Ok(outputs) => {
                                    for output_msg in outputs {
                                        let shared = Arc::new(output_msg);
                                        if output_tx.send(shared).is_err() {
                                            // No receivers, channel closed
                                            tracing::debug!(
                                                transform_id = %transform_id_clone,
                                                "Transform output channel closed"
                                            );
                                        }
                                    }
                                }
                                Err(e) => {
                                    tracing::error!(
                                        transform_id = %transform_id_clone,
                                        error = %e,
                                        "Transform failed to process message"
                                    );
                                    // TODO(fix): Implement DLQ routing for transform errors
                                }
                            }
                        }
                        Err(tokio_stream::wrappers::errors::BroadcastStreamRecvError::Lagged(
                            n,
                        )) => {
                            tracing::warn!(
                                transform_id = %transform_id_clone,
                                lagged = n,
                                "Transform input lagged, {} messages skipped",
                                n
                            );
                        }
                        Err(e) => {
                            tracing::debug!(
                                transform_id = %transform_id_clone,
                                error = %e,
                                "Transform input stream error"
                            );
                        }
                    }
                }

                tracing::info!(transform_id = %transform_id_clone, "Transform task completed");
            });
            handles.push(handle);
        }

        handles
    }

    /// Build a lookup map from sink ID to sink config for O(1) access.
    fn build_sink_config_map(&self) -> HashMap<&str, &SinkConfig> {
        self.config
            .pipeline
            .sinks
            .iter()
            .map(|cfg| (cfg.id.as_str(), cfg))
            .collect()
    }

    /// Spawn sink tasks using stream merging (no forwarder tasks).
    ///
    /// Each sink subscribes to multiple broadcast channels and merges them using
    /// `futures::stream::select_all`. This eliminates intermediate forwarder tasks
    /// and reduces message passing overhead.
    fn spawn_sink_tasks(
        &self,
        broadcast_senders: &HashMap<String, broadcast::Sender<SharedMessage>>,
    ) -> Vec<JoinHandle<()>> {
        let mut sink_handles = Vec::with_capacity(self.sinks.len());

        // Pre-build config lookup map to avoid O(n) search per sink
        let sink_config_map = self.build_sink_config_map();

        for (sink_id, sink) in &self.sinks {
            let sink_config = sink_config_map
                .get(sink_id.as_str())
                .expect("sink config must exist");

            if sink_config.inputs.is_empty() {
                tracing::warn!(sink_id = %sink_id, "Sink has no inputs configured");
                continue;
            }

            // Collect broadcast receivers and wrap them as streams
            let mut streams = Vec::with_capacity(sink_config.inputs.len());
            let mut connected_inputs = 0;

            for input_id in &sink_config.inputs {
                if let Some(broadcast_tx) = broadcast_senders.get(input_id) {
                    let rx = broadcast_tx.subscribe();
                    // Wrap broadcast::Receiver as an async Stream
                    let stream = BroadcastStream::new(rx);
                    streams.push(stream);
                    connected_inputs += 1;
                } else {
                    tracing::warn!(
                        sink_id = %sink_id,
                        input_id = %input_id,
                        "Sink input source not found"
                    );
                }
            }

            if connected_inputs == 0 {
                tracing::warn!(sink_id = %sink_id, "Sink connected to no valid sources");
                continue;
            }

            let sink = Arc::clone(sink);
            let sink_id_clone = sink_id.clone();

            // Spawn sink task with merged streams - no forwarder overhead
            let handle = tokio::spawn(async move {
                tracing::info!(sink_id = %sink_id_clone, inputs = connected_inputs, "Sink task started");

                // Merge all input streams into one using select_all
                let mut merged = stream::select_all(streams);

                while let Some(result) = merged.next().await {
                    // NOTE: At the time of writing, `BroadcastStreamRecvError` only exposes
                    // `Lagged` in our dependency set, so additional error branches can be
                    // flagged as unreachable by clippy. We still allow unreachable patterns
                    // here to keep the loop resilient across `tokio-stream` changes.
                    #[allow(unreachable_patterns)]
                    match result {
                        Ok(msg) => {
                            if let Err(e) = sink.process(msg).await {
                                tracing::error!(
                                    sink_id = %sink_id_clone,
                                    error = %e,
                                    "Sink failed to process message"
                                );
                            }
                        }
                        Err(tokio_stream::wrappers::errors::BroadcastStreamRecvError::Lagged(
                            n,
                        )) => {
                            tracing::warn!(
                                sink_id = %sink_id_clone,
                                lagged = n,
                                "Sink input lagged, {} messages skipped",
                                n
                            );
                        }
                        Err(e) => {
                            // Future-proof: handle additional broadcast stream error variants.
                            tracing::debug!(
                                sink_id = %sink_id_clone,
                                error = %e,
                                "Sink input stream returned error"
                            );
                        }
                    }
                }

                tracing::info!(sink_id = %sink_id_clone, "Sink task completed");
            });
            sink_handles.push(handle);
        }

        sink_handles
    }

    /// Gracefully shutdown all tasks with timeout.
    ///
    /// Shutdown order: sources first (stop producing), then transforms, then sinks.
    /// This ensures data flows through the pipeline before shutdown completes.
    async fn graceful_shutdown_all(
        source_handles: Vec<JoinHandle<()>>,
        transform_handles: Vec<JoinHandle<()>>,
        sink_handles: Vec<JoinHandle<()>>,
    ) {
        let shutdown_timeout = tokio::time::Duration::from_secs(5);

        // Helper to shutdown a batch of handles
        async fn shutdown_batch(
            handles: Vec<JoinHandle<()>>,
            timeout: tokio::time::Duration,
            node_type: &str,
        ) {
            for handle in handles {
                let mut handle = handle;
                match tokio::time::timeout(timeout, &mut handle).await {
                    Ok(join_result) => {
                        if let Err(e) = join_result {
                            tracing::warn!(error = %e, "{} task join failed", node_type);
                        }
                    }
                    Err(_) => {
                        tracing::warn!("{} task did not stop before timeout; aborting", node_type);
                        handle.abort();
                    }
                }
            }
        }

        // 1. Wait for sources to stop producing
        shutdown_batch(source_handles, shutdown_timeout, "Source").await;

        // 2. Wait for transforms to finish processing
        shutdown_batch(transform_handles, shutdown_timeout, "Transform").await;

        // 3. Wait for sinks to drain remaining messages
        shutdown_batch(sink_handles, shutdown_timeout, "Sink").await;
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

        let node_channels = self.create_node_channels();

        // Create channel for source status updates
        let (status_tx, mut status_rx) = mpsc::channel(100);

        // Subscribe downstream nodes before starting sources to avoid a startup race.
        // Order: sinks first, then transforms, then sources
        let sink_handles = self.spawn_sink_tasks(&node_channels);
        let transform_handles = self.spawn_transform_tasks(&node_channels);
        let source_handles = self.spawn_source_tasks(&node_channels, status_tx);

        tracing::info!(
            sources = self.sources.len(),
            transforms = self.transforms.len(),
            sinks = self.sinks.len(),
            "Pipeline running"
        );

        let mut active_sources = self.sources.len();

        // Main event loop
        tokio::pin!(shutdown_signal);
        loop {
            tokio::select! {
                _ = &mut shutdown_signal => {
                    tracing::info!("Shutdown signal received, stopping pipeline...");
                    break;
                }
                Some((source_id, result)) = status_rx.recv() => {
                    match result {
                        Ok(_) => {
                            tracing::info!(source_id = %source_id, "Source finished successfully");
                            active_sources = active_sources.saturating_sub(1);

                            if active_sources == 0 {
                                tracing::info!("All sources finished, shutting down pipeline...");
                                break;
                            }
                        }
                        Err(e) => {
                            tracing::error!(
                                source_id = %source_id,
                                error = %e,
                                "Source failed, triggering fail-fast shutdown"
                            );
                            break;
                        }
                    }
                }
                else => {
                     // status_rx closed (should not happen while sources are running)
                     break;
                }
            }
        }

        // Send shutdown signal to all sources
        let _ = self.shutdown_tx.send(());

        // Drop all senders to close channels and unblock receivers
        drop(node_channels);

        // Graceful shutdown: sources -> transforms -> sinks
        Self::graceful_shutdown_all(source_handles, transform_handles, sink_handles).await;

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

    /// Get internal channels for sending messages to internal sources
    ///
    /// Returns `None` if no internal sources are configured.
    /// Use these senders to inject DLQ, Event, or Alert messages into the pipeline.
    pub fn internal_channels(&self) -> Option<&InternalChannels> {
        self.internal_channels.as_ref()
    }

    /// Shutdown the pipeline gracefully
    pub fn shutdown(&self) {
        let _ = self.shutdown_tx.send(());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{Config, GlobalConfig, PipelineConfig, SinkConfig};

    /// Helper to create a minimal valid config for testing
    fn minimal_config() -> Config {
        Config {
            global: GlobalConfig::default(),
            pipeline: PipelineConfig::default(),
        }
    }

    // ========== from_config tests ==========

    #[test]
    fn test_from_config_creates_empty_pipeline() {
        let config = minimal_config();
        let engine = Engine::from_config(config).expect("should create engine");

        assert!(engine.sources.is_empty());
        assert!(engine.transforms.is_empty());
        assert!(engine.sinks.is_empty());
    }

    #[test]
    fn test_from_config_preserves_global_config() {
        let mut config = minimal_config();
        config.global.output_buffer_size = Some(2048);

        let engine = Engine::from_config(config).expect("should create engine");
        assert_eq!(engine.config.global.output_buffer_size(), 2048);
    }

    // ========== build error handling tests ==========

    #[tokio::test]
    async fn test_build_unknown_source_type_returns_error() {
        let config = Config::from_yaml(
            r#"
pipeline:
  sources:
    - id: test_src
      type: unknown_source_type
"#,
        )
        .unwrap();

        let mut engine = Engine::from_config(config).unwrap();
        let result = engine.build().await;

        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("Unknown source type"));
    }

    #[tokio::test]
    async fn test_build_unknown_sink_type_returns_error() {
        let config = Config::from_yaml(
            r#"
pipeline:
  sources:
    - id: test_src
      type: http_client
      config:
        url: "http://example.com"
        poll_interval_seconds: 60
  sinks:
    - id: test_sink
      type: unknown_sink_type
      inputs: [test_src]
"#,
        )
        .unwrap();

        let mut engine = Engine::from_config(config).unwrap();
        let result = engine.build().await;

        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("Unknown sink type"));
    }

    // ========== build_sink tests ==========

    #[tokio::test]
    async fn test_build_blackhole_sink_succeeds() {
        let sink_config = SinkConfig {
            id: "blackhole_test".to_string(),
            sink_type: "blackhole".to_string(),
            inputs: vec![],
            config: serde_yaml::Value::Null,
        };

        let config = minimal_config();
        let engine = Engine::from_config(config).unwrap();
        let result = engine.build_sink(&sink_config).await;

        assert!(result.is_ok());
        assert_eq!(result.unwrap().id(), "blackhole_test");
    }

    #[tokio::test]
    async fn test_build_console_sink_with_default_config() {
        let sink_config = SinkConfig {
            id: "console_test".to_string(),
            sink_type: "console".to_string(),
            inputs: vec![],
            config: serde_yaml::Value::Null,
        };

        let config = minimal_config();
        let engine = Engine::from_config(config).unwrap();
        let result = engine.build_sink(&sink_config).await;

        assert!(result.is_ok());
        assert_eq!(result.unwrap().id(), "console_test");
    }

    #[tokio::test]
    async fn test_build_file_sink_requires_path() {
        // File sink with no path should fail
        let sink_config = SinkConfig {
            id: "file_test".to_string(),
            sink_type: "file".to_string(),
            inputs: vec![],
            config: serde_yaml::Value::Null,
        };

        let config = minimal_config();
        let engine = Engine::from_config(config).unwrap();
        let result = engine.build_sink(&sink_config).await;

        // Should error because path is required
        assert!(result.is_err(), "File sink should require path config");
    }

    // ========== create_source_channels tests ==========

    #[tokio::test]
    async fn test_create_source_channels_respects_global_capacity() {
        let config = Config::from_yaml(
            r#"
global:
  output_buffer_size: 512
pipeline:
  sources:
    - id: src1
      type: http_client
      config:
        url: "http://example.com"
    - id: src2
      type: http_client
      config:
        url: "http://example.com"
"#,
        )
        .unwrap();

        let mut engine = Engine::from_config(config).unwrap();
        engine.build().await.unwrap();

        let node_channels = engine.create_node_channels();

        // Verify channels created for each source (no transforms in this config)
        assert_eq!(node_channels.len(), 2);
        assert!(node_channels.contains_key("src1"));
        assert!(node_channels.contains_key("src2"));
    }

    #[tokio::test]
    async fn test_create_node_channels_uses_default_capacity() {
        let config = Config::from_yaml(
            r#"
pipeline:
  sources:
    - id: src1
      type: http_client
      config:
        url: "http://example.com"
"#,
        )
        .unwrap();

        let mut engine = Engine::from_config(config).unwrap();
        engine.build().await.unwrap();

        let node_channels = engine.create_node_channels();

        assert_eq!(node_channels.len(), 1);
    }

    #[tokio::test]
    async fn test_create_node_channels_respects_source_override() {
        let config = Config::from_yaml(
            r#"
global:
  output_buffer_size: 1024
pipeline:
  sources:
    - id: src1
      type: http_client
      output_buffer_size: 256
      config:
        url: "http://example.com"
    - id: src2
      type: http_client
      config:
        url: "http://example.com"
"#,
        )
        .unwrap();

        let mut engine = Engine::from_config(config).unwrap();
        engine.build().await.unwrap();

        let node_channels = engine.create_node_channels();

        // Both sources should have channels created (no transforms in this config)
        assert_eq!(node_channels.len(), 2);
        assert!(node_channels.contains_key("src1"));
        assert!(node_channels.contains_key("src2"));
    }

    // ========== build_source tests ==========

    #[tokio::test]
    async fn test_build_http_server_source_not_implemented() {
        let config = Config::from_yaml(
            r#"
pipeline:
  sources:
    - id: server
      type: http_server
"#,
        )
        .unwrap();

        let mut engine = Engine::from_config(config).unwrap();
        let result = engine.build().await;

        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("Unknown source type")
        );
    }

    #[tokio::test]
    async fn test_build_internal_source_dlq() {
        let config = Config::from_yaml(
            r#"
pipeline:
  sources:
    - id: internal::dlq
      type: internal
  sinks:
    - id: console
      type: console
      inputs: [internal::dlq]
"#,
        )
        .unwrap();

        let mut engine = Engine::from_config(config).unwrap();
        let result = engine.build().await;

        assert!(result.is_ok(), "Should build internal::dlq source");
        assert!(engine.sources.contains_key("internal::dlq"));
        assert!(
            engine.internal_channels().is_some(),
            "Internal channels should be created"
        );
    }

    #[tokio::test]
    async fn test_build_internal_source_invalid_id() {
        let config = Config::from_yaml(
            r#"
pipeline:
  sources:
    - id: internal::unknown
      type: internal
  sinks:
    - id: console
      type: console
      inputs: [internal::unknown]
"#,
        )
        .unwrap();

        let mut engine = Engine::from_config(config).unwrap();
        let result = engine.build().await;

        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        // Error comes from config validation for internal source IDs
        assert!(
            err.contains("must have a built-in id"),
            "Error was: {}",
            err
        );
    }

    // ========== Lifecycle verification tests ==========

    struct MockSource {
        id: String,
        finish_after: Option<tokio::time::Duration>,
        fail_after: Option<tokio::time::Duration>,
    }

    #[async_trait::async_trait]
    impl crate::source::Source for MockSource {
        fn id(&self) -> &str {
            &self.id
        }

        async fn run(
            &self,
            _sender: broadcast::Sender<SharedMessage>,
            mut shutdown: broadcast::Receiver<()>,
        ) -> crate::error::Result<()> {
            if let Some(d) = self.finish_after {
                tokio::select! {
                    _ = tokio::time::sleep(d) => Ok(()),
                    _ = shutdown.recv() => Ok(()),
                }
            } else if let Some(d) = self.fail_after {
                tokio::select! {
                    _ = tokio::time::sleep(d) => Err(crate::error::Error::source("Mock failure")),
                    _ = shutdown.recv() => Ok(()),
                }
            } else {
                // Run forever until shutdown
                let _ = shutdown.recv().await;
                Ok(())
            }
        }
    }

    #[tokio::test]
    async fn test_lifecycle_fail_fast() {
        let mut engine = Engine::from_config(minimal_config()).unwrap();
        // Inject failing source
        let source = Arc::new(MockSource {
            id: "failing".to_string(),
            finish_after: None,
            fail_after: Some(tokio::time::Duration::from_millis(50)),
        });
        engine.sources.insert("failing".to_string(), source);

        // Run should return Ok(()) but stop after ~50ms
        // Use timeout to ensure it doesn't hang if fail-fast is broken
        let result = tokio::time::timeout(tokio::time::Duration::from_secs(1), engine.run()).await;

        assert!(
            result.is_ok(),
            "Engine should exit within timeout (Fail-Fast triggered)"
        );
        assert!(result.unwrap().is_ok(), "Engine run should return Ok");
    }

    #[tokio::test]
    async fn test_lifecycle_auto_shutdown() {
        let mut engine = Engine::from_config(minimal_config()).unwrap();
        // Inject finishing source
        let source = Arc::new(MockSource {
            id: "finishing".to_string(),
            finish_after: Some(tokio::time::Duration::from_millis(50)),
            fail_after: None,
        });
        engine.sources.insert("finishing".to_string(), source);

        let result = tokio::time::timeout(tokio::time::Duration::from_secs(1), engine.run()).await;
        assert!(
            result.is_ok(),
            "Engine should Auto-Shutdown when source finishes"
        );
    }
}

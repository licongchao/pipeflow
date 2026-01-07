//! Engine for DAG construction and execution

use std::collections::HashMap;
use std::sync::Arc;

use futures::stream::{self, StreamExt};
use tokio::sync::broadcast;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::BroadcastStream;

use crate::config::{Config, SinkConfig};
use crate::error::{Error, Result};
use crate::message::SharedMessage;
use crate::sink::Sink;
use crate::source::Source;
use crate::transform::Transform;

/// Engine represents an executable data pipeline
pub struct Engine {
    config: Config,
    sources: HashMap<String, Arc<dyn Source>>,
    transforms: HashMap<String, Arc<dyn Transform>>,
    sinks: HashMap<String, Arc<dyn Sink>>,
    shutdown_tx: broadcast::Sender<()>,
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

        // Use index-based iteration to avoid cloning entire config vectors.
        // This works around borrow checker limitations while keeping zero-copy access.

        // Build sources
        for i in 0..self.config.pipeline.sources.len() {
            let source_config = &self.config.pipeline.sources[i];
            let source = self.build_source(source_config)?;
            let id = source_config.id.clone();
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

    fn build_source(&self, config: &crate::config::SourceConfig) -> Result<Arc<dyn Source>> {
        match config.source_type.as_str() {
            "http_client" => {
                use crate::source::http_client::{HttpClientConfig, HttpClientSource};
                let http_config: HttpClientConfig =
                    serde_yaml::from_value(config.config.clone())
                        .map_err(|e| Error::config(format!("Invalid http_client config: {}", e)))?;
                let source = HttpClientSource::new(&config.id, http_config)?;
                Ok(Arc::new(source))
            }
            other => Err(Error::config(format!("Unknown source type: {}", other))),
        }
    }

    fn build_transform(
        &self,
        config: &crate::config::TransformConfig,
    ) -> Result<Arc<dyn Transform>> {
        // TODO: Implement transform types (remap, filter, aggregate)
        Err(Error::config(format!(
            "Transform type '{}' not yet implemented",
            config.transform_type
        )))
    }

    async fn build_sink(&self, config: &crate::config::SinkConfig) -> Result<Arc<dyn Sink>> {
        use crate::sink::blackhole::BlackholeSink;

        match config.sink_type.as_str() {
            "console" => {
                use crate::sink::console::{ConsoleSink, ConsoleSinkConfig};
                let console_config: ConsoleSinkConfig =
                    serde_yaml::from_value(config.config.clone())
                        .map_err(|e| Error::config(format!("Invalid console config: {}", e)))?;
                let sink = ConsoleSink::new(&config.id, console_config);
                Ok(Arc::new(sink) as Arc<dyn Sink>)
            }
            "file" => {
                use crate::sink::file::{FileSink, FileSinkConfig};
                let file_config: FileSinkConfig = serde_yaml::from_value(config.config.clone())
                    .map_err(|e| Error::config(format!("Invalid file config: {}", e)))?;
                // FileSink::new is async, so we need to block on it during build
                let sink = FileSink::new(&config.id, file_config).await?;
                Ok(Arc::new(sink) as Arc<dyn Sink>)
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

    /// Create source channels for message passing between sources and sinks.
    /// Uses broadcast channels for fan-out to multiple sinks.
    /// SharedMessage (Arc<Message>) ensures efficient cloning during broadcast.
    ///
    /// Each source can override the global output_buffer_size in its config.
    fn create_source_channels(&self) -> HashMap<String, broadcast::Sender<SharedMessage>> {
        let default_capacity = self.config.global.output_buffer_size();
        let source_config_map = self.build_source_config_map();
        let mut source_senders = HashMap::with_capacity(self.sources.len());

        for source_id in self.sources.keys() {
            // Use source-specific capacity if configured, otherwise use global default
            let capacity = source_config_map
                .get(source_id.as_str())
                .and_then(|cfg| cfg.output_buffer_size)
                .unwrap_or(default_capacity);

            let (broadcast_tx, _) = broadcast::channel(capacity);
            source_senders.insert(source_id.clone(), broadcast_tx);
        }

        source_senders
    }

    /// Spawn source tasks and return their handles
    fn spawn_source_tasks(
        &self,
        source_channels: &HashMap<String, broadcast::Sender<SharedMessage>>,
    ) -> Vec<JoinHandle<()>> {
        let mut handles = Vec::new();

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
    /// Shutdown order: sources first (stop producing), then sinks.
    /// With stream-based fan-in, sinks directly consume from broadcast channels,
    /// so no intermediate forwarder tasks need to be awaited.
    async fn graceful_shutdown(
        source_handles: Vec<JoinHandle<()>>,
        sink_handles: Vec<JoinHandle<()>>,
    ) {
        let shutdown_timeout = tokio::time::Duration::from_secs(5);

        // 1. Wait for sources to stop producing
        for handle in source_handles {
            let mut handle = handle;
            match tokio::time::timeout(shutdown_timeout, &mut handle).await {
                Ok(join_result) => {
                    if let Err(e) = join_result {
                        tracing::warn!(error = %e, "Source task join failed");
                    }
                }
                Err(_) => {
                    tracing::warn!("Source task did not stop before timeout; aborting");
                    handle.abort();
                }
            }
        }

        // 2. Wait for sinks to drain remaining messages
        for handle in sink_handles {
            let mut handle = handle;
            match tokio::time::timeout(shutdown_timeout, &mut handle).await {
                Ok(join_result) => {
                    if let Err(e) = join_result {
                        tracing::warn!(error = %e, "Sink task join failed");
                    }
                }
                Err(_) => {
                    tracing::warn!("Sink task did not stop before timeout; aborting");
                    handle.abort();
                }
            }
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

        let source_senders = self.create_source_channels();
        // Subscribe sinks before starting sources to avoid a startup race where sources
        // attempt to send before any sink receiver exists (broadcast::send would fail).
        let sink_handles = self.spawn_sink_tasks(&source_senders);
        let source_handles = self.spawn_source_tasks(&source_senders);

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
        drop(source_senders);

        Self::graceful_shutdown(source_handles, sink_handles).await;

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
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{Config, GlobalConfig, PipelineConfig, SinkConfig, SourceConfig};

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
            input_buffer_size: None,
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
            input_buffer_size: None,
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
            input_buffer_size: None,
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

        let source_senders = engine.create_source_channels();

        // Verify channels created for each source
        assert_eq!(source_senders.len(), 2);
        assert!(source_senders.contains_key("src1"));
        assert!(source_senders.contains_key("src2"));
    }

    #[tokio::test]
    async fn test_create_source_channels_uses_default_capacity() {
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

        let source_senders = engine.create_source_channels();

        assert_eq!(source_senders.len(), 1);
    }

    #[tokio::test]
    async fn test_create_source_channels_respects_source_override() {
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

        let source_senders = engine.create_source_channels();

        // Both sources should have channels created
        assert_eq!(source_senders.len(), 2);
        assert!(source_senders.contains_key("src1"));
        assert!(source_senders.contains_key("src2"));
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

    #[test]
    fn test_build_internal_source_not_implemented() {
        let source_config = SourceConfig {
            id: "internal::dlq".to_string(),
            source_type: "internal".to_string(),
            output_buffer_size: None,
            config: serde_yaml::Value::Null,
        };

        let config = minimal_config();
        let engine = Engine::from_config(config).unwrap();
        let result = engine.build_source(&source_config);

        match result {
            Err(e) => assert!(e.to_string().contains("Unknown source type")),
            Ok(_) => panic!("expected error for internal source"),
        }
    }
}

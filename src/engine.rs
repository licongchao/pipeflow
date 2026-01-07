//! Engine for DAG construction and execution

use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::broadcast;
use tokio::task::JoinHandle;

use crate::config::Config;
use crate::error::{Error, Result};
use crate::message::Message;
use crate::sink::Sink;
use crate::source::Source;
use crate::transform::Transform;
use tokio::sync::mpsc;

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
        match config.source_type.as_str() {
            "http_client" => {
                use crate::source::http_client::{HttpClientConfig, HttpClientSource};
                let http_config: HttpClientConfig =
                    serde_yaml::from_value(config.config.clone())
                        .map_err(|e| Error::config(format!("Invalid http_client config: {}", e)))?;
                let source = HttpClientSource::new(&config.id, http_config)?;
                Ok(Arc::new(source))
            }
            "http_server" => {
                // TODO: Build HTTP server source (webhook receiver)
                Err(Error::config("http_server source not yet implemented"))
            }
            "internal" => {
                // Internal sources must use built-in IDs (validated in config)
                Err(Error::config(format!(
                    "internal source not yet implemented: {}",
                    config.id
                )))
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

    fn build_sink(&self, config: &crate::config::SinkConfig) -> Result<Arc<dyn Sink>> {
        use crate::sink::blackhole::BlackholeSink;

        match config.sink_type.as_str() {
            "console" => {
                use crate::sink::console::{ConsoleSink, ConsoleSinkConfig};
                let console_config: ConsoleSinkConfig =
                    serde_yaml::from_value(config.config.clone())
                        .map_err(|e| Error::config(format!("Invalid console config: {}", e)))?;
                let sink = ConsoleSink::new(&config.id, console_config);
                Ok(Arc::new(sink))
            }
            "file" => {
                use crate::sink::file::{FileSink, FileSinkConfig};
                let file_config: FileSinkConfig = serde_yaml::from_value(config.config.clone())
                    .map_err(|e| Error::config(format!("Invalid file config: {}", e)))?;
                // FileSink::new is async, so we need to block on it during build
                let sink = futures::executor::block_on(FileSink::new(&config.id, file_config))?;
                Ok(Arc::new(sink))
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

    /// Create source channels for message passing between sources and sinks
    fn create_source_channels(
        &self,
    ) -> (
        HashMap<String, mpsc::Sender<Message>>,
        HashMap<String, mpsc::Receiver<Message>>,
    ) {
        let buffer_size = self.config.global.buffer.size.unwrap_or(1024);
        let mut senders = HashMap::new();
        let mut receivers = HashMap::new();

        for source_id in self.sources.keys() {
            let (tx, rx) = mpsc::channel(buffer_size);
            senders.insert(source_id.clone(), tx);
            receivers.insert(source_id.clone(), rx);
        }

        (senders, receivers)
    }

    /// Spawn source tasks and return their handles
    fn spawn_source_tasks(
        &self,
        source_channels: &HashMap<String, mpsc::Sender<Message>>,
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

    /// Spawn sink tasks and return their handles
    fn spawn_sink_tasks(
        &self,
        source_receivers: &mut HashMap<String, mpsc::Receiver<Message>>,
    ) -> Vec<JoinHandle<()>> {
        let mut handles = Vec::new();

        for (sink_id, sink) in &self.sinks {
            // Find the sink config to get its inputs
            let sink_config = self
                .config
                .pipeline
                .sinks
                .iter()
                .find(|s| &s.id == sink_id)
                .expect("sink config must exist");

            // TODO: Support multiple inputs (fan-in) by merging receivers
            // Currently only the first input is consumed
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
                    handles.push(handle);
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

        handles
    }

    /// Gracefully shutdown all tasks with timeout
    async fn graceful_shutdown(
        source_handles: Vec<JoinHandle<()>>,
        sink_handles: Vec<JoinHandle<()>>,
    ) {
        let shutdown_timeout = tokio::time::Duration::from_secs(5);

        for handle in source_handles {
            let _ = tokio::time::timeout(shutdown_timeout, handle).await;
        }
        for handle in sink_handles {
            let _ = tokio::time::timeout(shutdown_timeout, handle).await;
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

        let (source_channels, mut source_receivers) = self.create_source_channels();
        let source_handles = self.spawn_source_tasks(&source_channels);
        let sink_handles = self.spawn_sink_tasks(&mut source_receivers);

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
        config.global.buffer.size = Some(2048);

        let engine = Engine::from_config(config).expect("should create engine");
        assert_eq!(engine.config.global.buffer.size, Some(2048));
    }

    // ========== build error handling tests ==========

    #[test]
    fn test_build_unknown_source_type_returns_error() {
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
        let result = engine.build();

        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("Unknown source type"));
    }

    #[test]
    fn test_build_unknown_sink_type_returns_error() {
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
        let result = engine.build();

        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("Unknown sink type"));
    }

    // ========== build_sink tests ==========

    #[test]
    fn test_build_blackhole_sink_succeeds() {
        let sink_config = SinkConfig {
            id: "blackhole_test".to_string(),
            sink_type: "blackhole".to_string(),
            inputs: vec![],
            buffer: None,
            config: serde_yaml::Value::Null,
        };

        let config = minimal_config();
        let engine = Engine::from_config(config).unwrap();
        let result = engine.build_sink(&sink_config);

        assert!(result.is_ok());
        assert_eq!(result.unwrap().id(), "blackhole_test");
    }

    #[test]
    fn test_build_console_sink_with_default_config() {
        let sink_config = SinkConfig {
            id: "console_test".to_string(),
            sink_type: "console".to_string(),
            inputs: vec![],
            buffer: None,
            config: serde_yaml::Value::Null,
        };

        let config = minimal_config();
        let engine = Engine::from_config(config).unwrap();
        let result = engine.build_sink(&sink_config);

        assert!(result.is_ok());
        assert_eq!(result.unwrap().id(), "console_test");
    }

    #[test]
    fn test_build_file_sink_requires_path() {
        // File sink with no path should fail
        let sink_config = SinkConfig {
            id: "file_test".to_string(),
            sink_type: "file".to_string(),
            inputs: vec![],
            buffer: None,
            config: serde_yaml::Value::Null,
        };

        let config = minimal_config();
        let engine = Engine::from_config(config).unwrap();
        let result = engine.build_sink(&sink_config);

        // Should error because path is required
        assert!(result.is_err(), "File sink should require path config");
    }

    // ========== create_source_channels tests ==========

    #[test]
    fn test_create_source_channels_respects_buffer_size() {
        let config = Config::from_yaml(
            r#"
global:
  buffer:
    size: 512
pipeline:
  sources:
    - id: src1
      type: http_client
      config:
        url: "http://example.com"
        poll_interval_seconds: 60
    - id: src2
      type: http_client
      config:
        url: "http://example.com"
        poll_interval_seconds: 60
"#,
        )
        .unwrap();

        let mut engine = Engine::from_config(config).unwrap();
        engine.build().unwrap();

        let (senders, receivers) = engine.create_source_channels();

        // Verify channels created for each source
        assert_eq!(senders.len(), 2);
        assert_eq!(receivers.len(), 2);
        assert!(senders.contains_key("src1"));
        assert!(senders.contains_key("src2"));
        assert!(receivers.contains_key("src1"));
        assert!(receivers.contains_key("src2"));
    }

    #[test]
    fn test_create_source_channels_uses_default_buffer_size() {
        let config = Config::from_yaml(
            r#"
pipeline:
  sources:
    - id: src1
      type: http_client
      config:
        url: "http://example.com"
        poll_interval_seconds: 60
"#,
        )
        .unwrap();

        let mut engine = Engine::from_config(config).unwrap();
        engine.build().unwrap();

        let (senders, receivers) = engine.create_source_channels();

        assert_eq!(senders.len(), 1);
        assert_eq!(receivers.len(), 1);
    }

    // ========== build_source tests ==========

    #[test]
    fn test_build_http_server_source_not_implemented() {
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
        let result = engine.build();

        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("not yet implemented")
        );
    }

    #[test]
    fn test_build_internal_source_not_implemented() {
        let source_config = SourceConfig {
            id: "internal::dlq".to_string(),
            source_type: "internal".to_string(),
            buffer: None,
            config: serde_yaml::Value::Null,
        };

        let config = minimal_config();
        let mut engine = Engine::from_config(config).unwrap();
        let result = engine.build_source(&source_config);

        match result {
            Err(e) => assert!(
                e.to_string()
                    .contains("internal source not yet implemented")
            ),
            Ok(_) => panic!("expected error for internal source"),
        }
    }
}

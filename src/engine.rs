//! Pipeline engine for DAG construction and execution

use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::broadcast;

use crate::config::PipelineConfig;
use crate::error::{Error, Result};
use crate::sink::Sink;
use crate::source::Source;
use crate::transform::Transform;

/// Pipeline represents an executable data pipeline
pub struct Pipeline {
    config: PipelineConfig,
    sources: HashMap<String, Arc<dyn Source>>,
    transforms: HashMap<String, Arc<dyn Transform>>,
    sinks: HashMap<String, Arc<dyn Sink>>,
    shutdown_tx: broadcast::Sender<()>,
}

impl Pipeline {
    /// Create a new pipeline from configuration
    pub fn from_config(config: PipelineConfig) -> Result<Self> {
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
        let config = PipelineConfig::from_file(path)?;
        Self::from_config(config)
    }

    /// Build the pipeline nodes from configuration
    pub fn build(&mut self) -> Result<()> {
        // Build sources
        for source_config in &self.config.sources {
            let source = self.build_source(source_config)?;
            self.sources.insert(source_config.id.clone(), source);
        }

        // Build transforms
        for transform_config in &self.config.transforms {
            let transform = self.build_transform(transform_config)?;
            self.transforms
                .insert(transform_config.id.clone(), transform);
        }

        // Build sinks
        for sink_config in &self.config.sinks {
            let sink = self.build_sink(sink_config)?;
            self.sinks.insert(sink_config.id.clone(), sink);
        }

        Ok(())
    }

    fn build_source(&self, config: &crate::config::SourceConfig) -> Result<Arc<dyn Source>> {
        match config.source_type.as_str() {
            "http_client" => {
                // TODO: Build HTTP client source
                Err(Error::config("http_client source not yet implemented"))
            }
            "internal" => {
                // TODO: Build internal source
                Err(Error::config("internal source not yet implemented"))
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
        match config.sink_type.as_str() {
            "console" => {
                // TODO: Build console sink
                Err(Error::config("console sink not yet implemented"))
            }
            "file" => {
                // TODO: Build file sink
                Err(Error::config("file sink not yet implemented"))
            }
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
    pub async fn run(self) -> Result<()> {
        // TODO: Implement pipeline execution
        // 1. Create channels between nodes
        // 2. Start all sources
        // 3. Start all transforms
        // 4. Start all sinks
        // 5. Wait for shutdown or error
        tracing::info!(name = %self.config.name, "Pipeline started");
        Ok(())
    }

    /// Shutdown the pipeline gracefully
    pub fn shutdown(&self) {
        let _ = self.shutdown_tx.send(());
    }
}

use std::sync::Arc;

use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::common::types::{Event, Severity};
use crate::error::Result;

use super::system::build_error_event_payload;
use super::tasks::ConfigMaps;
use super::{Engine, SystemChannels};

impl Engine {
    /// Gracefully shutdown all tasks with timeout.
    ///
    /// Shutdown order: sources first (stop producing), then transforms, then sinks.
    /// This ensures data flows through the pipeline before shutdown completes.
    async fn graceful_shutdown_all(
        source_handles: Vec<JoinHandle<()>>,
        transform_handles: Vec<JoinHandle<()>>,
        sink_handles: Vec<JoinHandle<()>>,
        shutdown_timeout: tokio::time::Duration,
    ) {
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
    pub async fn run_with_signal<F>(mut self, shutdown_signal: F) -> Result<()>
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        tracing::info!("Starting pipeline execution");

        let mut node_channels = self.create_node_channels();
        let config_maps = ConfigMaps::new(&self.config);

        // Create channel for source status updates
        let (status_tx, mut status_rx) = mpsc::channel(100);

        // Subscribe downstream nodes before starting sources to avoid a startup race.
        // Order: sinks first, then transforms, then sources
        let sink_handles = self.spawn_sink_tasks(
            &mut node_channels,
            self.system_channels.clone(),
            Arc::clone(&self.metrics),
            &config_maps,
        );
        let internal_handles = self.spawn_internal_tasks(
            &mut node_channels,
            self.system_channels.clone(),
            Arc::clone(&self.metrics),
            &config_maps,
        );
        let transform_handles = self.spawn_transform_tasks(
            &mut node_channels,
            self.system_channels.clone(),
            Arc::clone(&self.metrics),
            &config_maps,
        );
        let source_handles = self.spawn_source_tasks(
            &node_channels,
            status_tx,
            self.system_channels.clone(),
            &config_maps,
        );

        // Spawn metrics logger task
        let metrics_logger = {
            let metrics = Arc::clone(&self.metrics);
            let interval = self.config.system.metrics_log_interval();

            if interval.is_zero() {
                tokio::spawn(std::future::pending::<()>())
            } else {
                tokio::spawn(async move {
                    let mut interval = tokio::time::interval(interval);
                    // tick immediately returns, so skip the first one to avoid immediate log on startup
                    interval.tick().await;

                    loop {
                        interval.tick().await;
                        let snapshot = metrics.snapshot();
                        tracing::info!(
                            sent = snapshot.messages_sent,
                            received = snapshot.messages_received,
                            dropped = snapshot.messages_dropped,
                            errors = snapshot.errors,
                            dlq = snapshot.dlq_sent,
                            "Pipeline metrics"
                        );
                    }
                })
            }
        };

        // Spawn API server and verify startup
        #[cfg(feature = "api")]
        let api_server = if self.config.system.api.enabled() {
            let handle = crate::api::start(self.config.clone(), Arc::clone(&self.metrics));
            // Check if API server started successfully
            match handle.startup_rx.await {
                Ok(Ok(addr)) => {
                    tracing::debug!(bind = %addr, "API server bound successfully");
                    Some(handle.task)
                }
                Ok(Err(e)) => {
                    tracing::warn!(
                        error = %e,
                        "API server failed to start; health/metrics endpoints unavailable"
                    );
                    None
                }
                Err(_) => {
                    tracing::warn!(
                        "API server startup channel closed unexpectedly; endpoints may be unavailable"
                    );
                    Some(handle.task)
                }
            }
        } else {
            None
        };

        tracing::info!(
            sources = self.sources.len(),
            transforms = self.transforms.len(),
            sinks = self.sinks.len(),
            "Pipeline running"
        );

        let mut active_sources = self.sources.len();
        let system_channels = self.system_channels.clone();
        let metrics = Arc::clone(&self.metrics);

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
                            let error_msg = e.to_string();
                            metrics.record_error();
                            if let Some(ref channels) = system_channels {
                                let operation = config_maps
                                    .sources
                                    .get(source_id.as_str())
                                    .map(|cfg| cfg.source_type.as_str());
                                let payload = build_error_event_payload(
                                    &source_id,
                                    "source",
                                    operation,
                                    &error_msg,
                                    None,
                                    None,
                                );
                                let event = Event::new("source_error", payload)
                                    .with_severity(Severity::Error)
                                    .with_label("node_id", &source_id)
                                    .with_label("node_type", "source");
                                channels.send_event(event).await;
                            }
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

        // Stop metrics logging
        metrics_logger.abort();

        #[cfg(feature = "api")]
        if let Some(handle) = api_server {
            handle.abort();
        }

        // Drop all senders to close channels and unblock receivers
        drop(node_channels);

        // Graceful shutdown: sources -> transforms -> sinks
        let shutdown_timeout = self.config.system.shutdown_timeout();
        let mut all_transform_handles = transform_handles;
        all_transform_handles.extend(internal_handles);

        Self::graceful_shutdown_all(
            source_handles,
            all_transform_handles,
            sink_handles,
            shutdown_timeout,
        )
        .await;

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

    /// Get internal channels for sending system messages.
    pub fn system_channels(&self) -> Option<&SystemChannels> {
        self.system_channels.as_ref()
    }

    /// Get pipeline metrics for observability.
    pub fn metrics(&self) -> &super::PipelineMetrics {
        &self.metrics
    }

    /// Shutdown the pipeline gracefully
    pub fn shutdown(&self) {
        let _ = self.shutdown_tx.send(());
    }
}

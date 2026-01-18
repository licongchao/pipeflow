use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

use futures::stream::{self, StreamExt};
use tokio::sync::{broadcast, mpsc};
use tokio::task::JoinHandle;
use tokio_stream::wrappers::BroadcastStream;

use crate::common::message::{Message, SharedMessage};
use crate::common::types::{Audit, Event, Severity};
use crate::config::{Config, SinkConfig, SourceConfig, TransformConfig};
use crate::sink::SinkDecision;
use crate::source::system::{AUDIT_SOURCE_ID, DLQ_SOURCE_ID, EVENT_SOURCE_ID};
use crate::source::{AuditHook, ErrorHook, MessageSender, SendHook};

use super::system::{
    build_error_event_payload, bump_chain_depth, format_error_summary, make_audit_failure,
    make_audit_success, route_error_to_system, route_overflow_to_system, should_route_to_dlq,
};
use super::{Engine, PipelineMetrics, SystemChannels};

pub(super) struct ConfigMaps<'a> {
    pub(super) sources: HashMap<&'a str, &'a SourceConfig>,
    pub(super) transforms: HashMap<&'a str, &'a TransformConfig>,
    pub(super) sinks: HashMap<&'a str, &'a SinkConfig>,
}

impl<'a> ConfigMaps<'a> {
    pub(super) fn new(config: &'a Config) -> Self {
        let sources = config
            .pipeline
            .sources
            .iter()
            .map(|cfg| (cfg.id.as_str(), cfg))
            .collect();
        let transforms = config
            .pipeline
            .transforms
            .iter()
            .map(|cfg| (cfg.id.as_str(), cfg))
            .collect();
        let sinks = config
            .pipeline
            .sinks
            .iter()
            .map(|cfg| (cfg.id.as_str(), cfg))
            .collect();

        Self {
            sources,
            transforms,
            sinks,
        }
    }
}

fn add_steps_label(audit: &mut Audit, steps: &str) {
    audit.labels.insert("steps".to_string(), steps.to_string());
}

fn add_optional_labels(
    audit: &mut Audit,
    labels: Option<std::collections::HashMap<String, String>>,
) {
    if let Some(labels) = labels {
        audit.labels.extend(labels);
    }
}

fn add_message_context_labels(audit: &mut Audit, msg: &Message) {
    audit
        .labels
        .insert("source_node".to_string(), msg.meta.source_node.clone());
    audit
        .labels
        .insert("chain_depth".to_string(), msg.meta.chain_depth.to_string());
    if let Some(correlation_id) = msg.meta.correlation_id {
        audit
            .labels
            .insert("correlation_id".to_string(), correlation_id.to_string());
    }
}

fn add_error_summary_label(
    audit: &mut Audit,
    node_id: &str,
    node_type: &str,
    operation: Option<&str>,
    message_id: Option<&str>,
    steps: Option<&str>,
    error: &str,
) {
    let summary = format_error_summary(node_id, node_type, operation, message_id, steps, error);
    audit.labels.insert("error_summary".to_string(), summary);
}

fn build_source_audit_hook(
    channels: SystemChannels,
    metrics: Arc<PipelineMetrics>,
    source_id: String,
    operation: String,
) -> AuditHook {
    Arc::new(move |message_id: &str| {
        let audit = make_audit_success(&source_id, "source", &operation, Some(message_id), 0);
        if !channels.try_send_audit(audit) {
            metrics.record_audit_dropped();
            tracing::warn!(
                source_id = %source_id,
                message_id = %message_id,
                operation = %operation,
                "Audit record dropped: channel full"
            );
        }
    })
}

fn build_source_error_hook(
    channels: SystemChannels,
    metrics: Arc<PipelineMetrics>,
    source_id: String,
    operation: String,
) -> ErrorHook {
    Arc::new(move |error_msg: String| {
        let mut audit = make_audit_failure(&source_id, "source", &operation, None, 0, &error_msg);
        add_error_summary_label(
            &mut audit,
            &source_id,
            "source",
            Some(&operation),
            None,
            None,
            &error_msg,
        );
        if !channels.try_send_audit(audit) {
            tracing::debug!(
                source_id = %source_id,
                "Audit record dropped: channel full"
            );
        }

        let payload = build_error_event_payload(
            &source_id,
            "source",
            Some(&operation),
            &error_msg,
            None,
            None,
        );
        let event = Event::new("source_error", payload)
            .with_severity(Severity::Warning)
            .with_label("node_id", &source_id)
            .with_label("node_type", "source");
        let _ = channels.try_send_event(event);

        metrics.record_error();
    })
}

impl Engine {
    /// Create broadcast channels for all nodes (sources and transforms) that can emit messages.
    /// Uses broadcast channels for fan-out to multiple downstream nodes.
    /// SharedMessage (Arc<Message>) ensures efficient cloning during broadcast.
    ///
    /// Each source/transform can override the system output_buffer_size in its config.
    pub(super) fn create_node_channels(
        &self,
        config_maps: &ConfigMaps<'_>,
    ) -> HashMap<String, broadcast::Sender<SharedMessage>> {
        let default_capacity = self.config.system.output_buffer_size();

        let total_nodes = self.sources.len() + self.transforms.len();
        let mut node_senders = HashMap::with_capacity(total_nodes);

        // Create channels for all sources
        for source_id in self.sources.keys() {
            let capacity = config_maps
                .sources
                .get(source_id.as_str())
                .and_then(|cfg| cfg.output_buffer_size)
                .unwrap_or(default_capacity);

            let (broadcast_tx, _) = broadcast::channel(capacity);
            node_senders.insert(source_id.clone(), broadcast_tx);
        }

        // Create channels for all transforms
        for transform_id in self.transforms.keys() {
            let capacity = config_maps
                .transforms
                .get(transform_id.as_str())
                .and_then(|cfg| cfg.output_buffer_size)
                .unwrap_or(default_capacity);

            let (broadcast_tx, _) = broadcast::channel(capacity);
            node_senders.insert(transform_id.clone(), broadcast_tx);
        }

        node_senders
    }

    /// Spawn source tasks and return their handles
    pub(super) fn spawn_source_tasks(
        &self,
        node_channels: &HashMap<String, broadcast::Sender<SharedMessage>>,
        status_tx: mpsc::Sender<(String, std::result::Result<(), String>)>,
        system_channels: Option<SystemChannels>,
        config_maps: &ConfigMaps<'_>,
    ) -> Vec<JoinHandle<()>> {
        let mut handles = Vec::new();

        for (source_id, source) in &self.sources {
            // INVARIANT: create_node_channels() creates a channel for every source in self.sources
            let sender = node_channels
                .get(source_id)
                .expect("source channel must exist: create_node_channels guarantees this")
                .clone();
            let metrics = Arc::clone(&self.metrics);
            let send_hook: SendHook = Arc::new(move || metrics.record_sent());
            let mut sender = MessageSender::new(sender, Some(send_hook));
            let source_ttl = config_maps
                .sources
                .get(source_id.as_str())
                .and_then(|cfg| cfg.ttl.clone());
            sender = sender.with_ttl(source_ttl);

            // Add audit hook if system channels are available
            // Skip audit hooks for system sources to avoid feedback loops
            // Lookup operation type from config (default to "emit" if not found, e.g. system sources)
            let is_system_source = crate::source::system::is_valid_system_source_id(source_id);
            if !is_system_source && let Some(ref channels) = system_channels {
                let operation = config_maps
                    .sources
                    .get(source_id.as_str())
                    .map(|cfg| cfg.source_type.as_str())
                    .unwrap_or("source")
                    .to_string();

                let audit_hook = build_source_audit_hook(
                    channels.clone(),
                    Arc::clone(&self.metrics),
                    source_id.clone(),
                    operation.clone(),
                );
                sender = sender.with_audit_hook(audit_hook);

                let error_hook = build_source_error_hook(
                    channels.clone(),
                    Arc::clone(&self.metrics),
                    source_id.clone(),
                    operation,
                );
                sender = sender.with_error_hook(error_hook);
            }

            let shutdown_rx = self.shutdown_tx.subscribe();
            let source = Arc::clone(source);
            let source_id_clone = source_id.clone();
            let status_tx = status_tx.clone();

            let handle = tokio::spawn(async move {
                let result = source.run(sender, shutdown_rx).await;

                // Map Error to String to make it simpler to send over channel
                // We do this to avoid introducing a complex Error type into the system channel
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
    pub(super) fn spawn_transform_tasks(
        &self,
        node_channels: &HashMap<String, broadcast::Sender<SharedMessage>>,
        system_channels: Option<SystemChannels>,
        metrics: Arc<PipelineMetrics>,
        config_maps: &ConfigMaps<'_>,
    ) -> Vec<JoinHandle<()>> {
        let mut handles = Vec::with_capacity(self.transforms.len());

        for (transform_id, transform) in &self.transforms {
            // INVARIANT: config map maps all transforms from config,
            // and self.transforms is built from the same config in build()
            let transform_config = config_maps
                .transforms
                .get(transform_id.as_str())
                .expect("transform config must exist: built from same config source");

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

            // INVARIANT: create_node_channels() creates a channel for every transform in self.transforms
            let output_tx = node_channels
                .get(transform_id)
                .expect("transform output channel must exist: create_node_channels guarantees this")
                .clone();

            let transform = Arc::clone(transform);
            let transform_id_clone = transform_id.clone();
            let channels = system_channels.clone();
            let metrics = Arc::clone(&metrics);

            // Pre-calculate step list for audit labels
            let step_list = transform_config
                .steps
                .iter()
                .map(|s| s.step_type.as_str())
                .collect::<Vec<_>>()
                .join(",");
            let step_list = Arc::<str>::from(step_list);

            // Check if this transform consumes system sources to prevent feedback loops
            // Computed outside the async block to avoid lifetime issues
            let consumes_system = transform_config.inputs.iter().any(|id| {
                matches!(
                    id.as_str(),
                    crate::source::system::DLQ_SOURCE_ID
                        | crate::source::system::EVENT_SOURCE_ID
                        | crate::source::system::AUDIT_SOURCE_ID
                )
            });

            let handle = tokio::spawn(async move {
                tracing::info!(transform_id = %transform_id_clone, "Transform task started");

                let mut merged = stream::select_all(streams);

                while let Some(result) = merged.next().await {
                    #[allow(unreachable_patterns)]
                    match result {
                        Ok(msg) => {
                            // Clone from Arc for transform processing
                            let msg_owned = (*msg).clone();
                            let message_id = msg.meta.id.to_string();
                            let start = Instant::now();

                            match transform.process(msg_owned).await {
                                Ok(outputs) => {
                                    let duration_ms = start.elapsed().as_millis() as u64;

                                    // Send audit record for successful processing (only if not a system transform)
                                    if !consumes_system && let Some(ref ch) = channels {
                                        let mut audit = make_audit_success(
                                            &transform_id_clone,
                                            "transform",
                                            "transform",
                                            Some(&message_id),
                                            duration_ms,
                                        );
                                        add_steps_label(&mut audit, step_list.as_ref());
                                        ch.send_audit(audit).await;
                                    }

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
                                    let duration_ms = start.elapsed().as_millis() as u64;
                                    let error_msg = e.to_string();

                                    tracing::error!(
                                        transform_id = %transform_id_clone,
                                        error = %e,
                                        "Transform failed to process message"
                                    );
                                    metrics.record_error();

                                    if let Some(ref ch) = channels {
                                        // Send audit record for failed processing
                                        let mut audit = make_audit_failure(
                                            &transform_id_clone,
                                            "transform",
                                            "transform",
                                            Some(&message_id),
                                            duration_ms,
                                            &error_msg,
                                        );
                                        add_steps_label(&mut audit, step_list.as_ref());
                                        add_message_context_labels(&mut audit, msg.as_ref());
                                        add_error_summary_label(
                                            &mut audit,
                                            &transform_id_clone,
                                            "transform",
                                            Some("transform"),
                                            Some(message_id.as_str()),
                                            Some(step_list.as_ref()),
                                            &error_msg,
                                        );
                                        ch.send_audit(audit).await;

                                        route_error_to_system(
                                            ch,
                                            &metrics,
                                            &transform_id_clone,
                                            "transform",
                                            Some("transform"),
                                            Some(step_list.as_ref()),
                                            &error_msg,
                                            &msg,
                                        )
                                        .await;
                                    }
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
                            metrics.record_dropped(n);

                            if let Some(ref ch) = channels {
                                route_overflow_to_system(ch, &transform_id_clone, "transform", n)
                                    .await;
                            }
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

    /// Build a lookup map from sink ID to transform IDs that output into it.
    fn build_sink_input_map(&self) -> HashMap<&str, Vec<&str>> {
        let mut inputs: HashMap<&str, Vec<&str>> = HashMap::new();

        for transform in &self.config.pipeline.transforms {
            for output in &transform.outputs {
                inputs
                    .entry(output.as_str())
                    .or_default()
                    .push(transform.id.as_str());
            }
        }

        // Default system wiring: system sources -> system sinks (only if sink exists/enabled)
        if self.sinks.contains_key(crate::sink::system::DLQ_SINK_ID) {
            inputs
                .entry(crate::sink::system::DLQ_SINK_ID)
                .or_default()
                .push(crate::source::system::DLQ_SOURCE_ID);
        }
        if self.sinks.contains_key(crate::sink::system::EVENT_SINK_ID) {
            inputs
                .entry(crate::sink::system::EVENT_SINK_ID)
                .or_default()
                .push(crate::source::system::EVENT_SOURCE_ID);
        }
        if self.sinks.contains_key(crate::sink::system::AUDIT_SINK_ID) {
            inputs
                .entry(crate::sink::system::AUDIT_SINK_ID)
                .or_default()
                .push(crate::source::system::AUDIT_SOURCE_ID);
        }

        for values in inputs.values_mut() {
            values.sort_unstable();
            values.dedup();
        }

        inputs
    }

    /// Spawn sink tasks using stream merging (no forwarder tasks).
    ///
    /// Each sink subscribes to multiple broadcast channels and merges them using
    /// `futures::stream::select_all`. This eliminates intermediate forwarder tasks
    /// and reduces message passing overhead.
    pub(super) fn spawn_sink_tasks(
        &self,
        broadcast_senders: &HashMap<String, broadcast::Sender<SharedMessage>>,
        system_channels: Option<SystemChannels>,
        metrics: Arc<PipelineMetrics>,
        config_maps: &ConfigMaps<'_>,
    ) -> Vec<JoinHandle<()>> {
        let mut sink_handles = Vec::with_capacity(self.sinks.len());

        let sink_input_map = self.build_sink_input_map();

        // Helper to check upstream dependencies
        let check_system_dependencies = |sink_id: &str| -> (bool, bool, bool) {
            let mut visited = HashSet::new();
            let mut stack = Vec::new();

            // Initial inputs
            if let Some(inputs) = sink_input_map.get(sink_id) {
                stack.extend(inputs.iter().cloned());
            }

            let mut consumes_dlq = false;
            let mut consumes_event = false;
            let mut consumes_audit = false;

            while let Some(node_id) = stack.pop() {
                if !visited.insert(node_id) {
                    continue;
                }

                match node_id {
                    DLQ_SOURCE_ID => consumes_dlq = true,
                    EVENT_SOURCE_ID => consumes_event = true,
                    AUDIT_SOURCE_ID => consumes_audit = true,
                    _ => {
                        // If it's a transform, push its inputs
                        if let Some(cfg) = config_maps.transforms.get(node_id) {
                            for input in &cfg.inputs {
                                stack.push(input.as_str());
                            }
                        }
                    }
                }
            }
            (consumes_dlq, consumes_event, consumes_audit)
        };

        for (sink_id, sink) in &self.sinks {
            let Some(input_ids) = sink_input_map.get(sink_id.as_str()) else {
                tracing::warn!(sink_id = %sink_id, "Sink has no upstream transforms configured");
                continue;
            };

            // Detect system dependencies for this sink
            let (consumes_dlq, consumes_event, consumes_audit) =
                check_system_dependencies(sink_id.as_str());

            if consumes_dlq || consumes_event || consumes_audit {
                tracing::info!(
                    sink_id = %sink_id,
                    dlq = consumes_dlq,
                    event = consumes_event,
                    audit = consumes_audit,
                    "Sink consumes system messages; suppressing specific error loops"
                );
            }

            let mut streams = Vec::with_capacity(input_ids.len());
            let mut connected_inputs = 0;

            for input_id in input_ids {
                let input_id = *input_id;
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
            let dlq_sender = system_channels.clone();
            let metrics = Arc::clone(&metrics);

            // Determine operation name from sink type
            let operation = config_maps
                .sinks
                .get(sink_id.as_str())
                .map(|cfg| cfg.sink_type.as_str())
                .unwrap_or("sink")
                .to_string();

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
                            let message_id = msg.meta.id.to_string();
                            let start = Instant::now();

                            match sink.process(msg.clone()).await {
                                Err(e) => {
                                    let duration_ms = start.elapsed().as_millis() as u64;
                                    let error_msg = e.to_string();

                                    tracing::error!(
                                        sink_id = %sink_id_clone,
                                        error = %e,
                                        "Sink failed to process message"
                                    );
                                    metrics.record_error();

                                    if let Some(ref channels) = dlq_sender {
                                        // Send audit record for failed write (only if not an audit sink)
                                        if !consumes_audit {
                                            let mut audit = make_audit_failure(
                                                &sink_id_clone,
                                                "sink",
                                                &operation,
                                                Some(&message_id),
                                                duration_ms,
                                                &error_msg,
                                            );
                                            add_message_context_labels(&mut audit, msg.as_ref());
                                            add_error_summary_label(
                                                &mut audit,
                                                &sink_id_clone,
                                                "sink",
                                                Some(&operation),
                                                Some(message_id.as_str()),
                                                None,
                                                &error_msg,
                                            );
                                            channels.send_audit(audit).await;
                                        }

                                        // Manually inline route_error_to_system logic to support granular suppression
                                        // If consumes_event, suppress Event generation
                                        if !consumes_event {
                                            let payload = build_error_event_payload(
                                                &sink_id_clone,
                                                "sink",
                                                Some(&operation),
                                                &error_msg,
                                                Some(msg.as_ref()),
                                                None,
                                            );
                                            let event = Event::new("sink_error", payload)
                                                .with_severity(Severity::Error)
                                                .with_label("node_id", &sink_id_clone)
                                                .with_label("node_type", "sink");
                                            channels.send_event(event).await;
                                        }

                                        // If consumes_dlq, suppress DLQ routing
                                        if !consumes_dlq && should_route_to_dlq(&msg) {
                                            channels.send_dlq(bump_chain_depth(&msg)).await;
                                            metrics.record_dlq();
                                        }
                                    }
                                }
                                Ok(decision) => {
                                    let duration_ms = start.elapsed().as_millis() as u64;
                                    metrics.record_received();

                                    let SinkDecision { labels, events } = decision;

                                    // Dispatch system events returned by the sink
                                    if !events.is_empty()
                                        && !consumes_event
                                        && let Some(ref channels) = dlq_sender
                                    {
                                        for event in events {
                                            channels.send_event(event).await;
                                        }
                                    }

                                    // Send audit record for successful write
                                    // Only skip if this is an audit sink (to avoid feedback loops)
                                    if !consumes_audit && let Some(ref channels) = dlq_sender {
                                        let mut audit = make_audit_success(
                                            &sink_id_clone,
                                            "sink",
                                            &operation,
                                            Some(&message_id),
                                            duration_ms,
                                        );

                                        add_optional_labels(&mut audit, labels);

                                        channels.send_audit(audit).await;
                                    }
                                }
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
                            metrics.record_dropped(n);

                            if let Some(ref channels) = dlq_sender
                                && !consumes_event
                            {
                                route_overflow_to_system(channels, &sink_id_clone, "sink", n).await;
                            }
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
}

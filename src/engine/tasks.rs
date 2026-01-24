use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::common::message::{Message, SharedMessage};
use crate::common::types::{Audit, Event, Metric, Notify, Severity};
use crate::config::{
    Config, InternalChannelConfig, LogLevel, SinkConfig, SourceConfig, TransformConfig,
};
use crate::internal::{
    INTERNAL_AUDIT_ID, INTERNAL_DLQ_ID, INTERNAL_EVENT_ID, INTERNAL_METRIC_ID, INTERNAL_NOTIFY_ID,
    is_valid_internal_id,
};
use crate::sink::SinkDecision;
use crate::source::{
    AuditHook, DropHook, DropReason, ErrorHook, MessageSender, SendHook, TargetKind, TargetSender,
};

use super::system::{
    SystemRouteSuppress, build_error_event_payload, format_error_summary, make_audit_failure,
    make_audit_success, route_error_to_system, try_route_overflow_to_system,
};
use super::{Engine, PipelineMetrics, SystemChannels};

pub(super) struct ConfigMaps<'a> {
    pub(super) sources: HashMap<&'a str, &'a SourceConfig>,
    pub(super) transforms: HashMap<&'a str, &'a TransformConfig>,
    pub(super) sinks: HashMap<&'a str, &'a SinkConfig>,
    pub(super) internal: &'a crate::config::InternalConfig,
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
            internal: &config.pipeline.internal,
        }
    }
}

pub(super) struct NodeChannels {
    senders: HashMap<String, mpsc::Sender<SharedMessage>>,
    receivers: HashMap<String, mpsc::Receiver<SharedMessage>>,
}

impl NodeChannels {
    pub(super) fn new() -> Self {
        Self {
            senders: HashMap::new(),
            receivers: HashMap::new(),
        }
    }

    pub(super) fn insert(
        &mut self,
        id: String,
        sender: mpsc::Sender<SharedMessage>,
        receiver: mpsc::Receiver<SharedMessage>,
    ) {
        self.senders.insert(id.clone(), sender);
        self.receivers.insert(id, receiver);
    }

    pub(super) fn sender(&self, id: &str) -> Option<&mpsc::Sender<SharedMessage>> {
        self.senders.get(id)
    }

    pub(super) fn take_receiver(&mut self, id: &str) -> Option<mpsc::Receiver<SharedMessage>> {
        self.receivers.remove(id)
    }
}

#[derive(Debug, Default, Clone, Copy)]
struct InternalDependencies {
    audit: bool,
    event: bool,
    notify: bool,
    metric: bool,
    dlq: bool,
}

impl InternalDependencies {
    fn suppress(&self) -> SystemRouteSuppress {
        SystemRouteSuppress {
            event: self.event,
            audit: self.audit,
            dlq: self.dlq,
        }
    }

    fn any(&self) -> bool {
        self.audit || self.event || self.notify || self.metric || self.dlq
    }
}

fn build_reverse_edges<'a>(config: &'a Config) -> HashMap<&'a str, Vec<&'a str>> {
    let mut inputs: HashMap<&'a str, Vec<&'a str>> = HashMap::new();

    for source in &config.pipeline.sources {
        for target in &source.to {
            inputs
                .entry(target.as_str())
                .or_default()
                .push(source.id.as_str());
        }
    }
    for transform in &config.pipeline.transforms {
        for target in &transform.to {
            inputs
                .entry(target.as_str())
                .or_default()
                .push(transform.id.as_str());
        }
    }
    for (internal_id, internal_cfg) in config.pipeline.internal.iter() {
        for target in &internal_cfg.to {
            inputs.entry(target.as_str()).or_default().push(internal_id);
        }
    }

    for values in inputs.values_mut() {
        values.sort_unstable();
        values.dedup();
    }

    inputs
}

fn resolve_internal_dependencies(
    node_id: &str,
    reverse_edges: &HashMap<&str, Vec<&str>>,
) -> InternalDependencies {
    let mut deps = InternalDependencies::default();
    let mut stack = Vec::new();
    let mut visited = HashSet::new();

    if let Some(inputs) = reverse_edges.get(node_id) {
        stack.extend(inputs.iter().copied());
    }

    while let Some(node) = stack.pop() {
        if !visited.insert(node) {
            continue;
        }

        match node {
            INTERNAL_AUDIT_ID => deps.audit = true,
            INTERNAL_EVENT_ID => deps.event = true,
            INTERNAL_NOTIFY_ID => deps.notify = true,
            INTERNAL_METRIC_ID => deps.metric = true,
            INTERNAL_DLQ_ID => deps.dlq = true,
            _ => {}
        }

        if let Some(inputs) = reverse_edges.get(node) {
            stack.extend(inputs.iter().copied());
        }
    }

    deps
}

fn target_kind_label(kind: TargetKind) -> &'static str {
    match kind {
        TargetKind::Transform => "transform",
        TargetKind::Sink => "sink",
        TargetKind::Internal => "internal",
    }
}

fn build_target_senders(
    targets: &[String],
    node_channels: &NodeChannels,
    config_maps: &ConfigMaps<'_>,
) -> Vec<TargetSender> {
    let mut resolved = Vec::with_capacity(targets.len());

    for target in targets {
        let target_id = target.as_str();
        let Some(sender) = node_channels.sender(target_id) else {
            tracing::warn!(target_id = %target_id, "Target channel not found");
            continue;
        };

        let kind = if config_maps.transforms.contains_key(target_id) {
            TargetKind::Transform
        } else if config_maps.sinks.contains_key(target_id) {
            TargetKind::Sink
        } else if is_valid_internal_id(target_id) {
            TargetKind::Internal
        } else {
            tracing::warn!(target_id = %target_id, "Target kind not resolved");
            continue;
        };

        resolved.push(TargetSender {
            id: target.to_string(),
            kind,
            sender: sender.clone(),
        });
    }

    resolved
}

fn build_drop_hook(
    origin_id: String,
    origin_type: &'static str,
    channels: Option<SystemChannels>,
    metrics: Arc<PipelineMetrics>,
) -> DropHook {
    Arc::new(
        move |target_id: &str, target_kind: TargetKind, reason: DropReason| match reason {
            DropReason::Full => {
                metrics.record_dropped(1);
                tracing::warn!(
                    origin_id = %origin_id,
                    origin_type = %origin_type,
                    target_id = %target_id,
                    target_kind = %target_kind_label(target_kind),
                    "Target channel full, message dropped"
                );
                if let Some(ref channels) = channels {
                    let mut suppress = SystemRouteSuppress::default();
                    if target_id == INTERNAL_EVENT_ID {
                        suppress.event = true;
                    }
                    if target_id == INTERNAL_AUDIT_ID {
                        suppress.audit = true;
                    }
                    try_route_overflow_to_system(
                        channels,
                        target_id,
                        target_kind_label(target_kind),
                        1,
                        suppress,
                    );
                }
            }
            DropReason::Closed => {
                tracing::debug!(
                    origin_id = %origin_id,
                    origin_type = %origin_type,
                    target_id = %target_id,
                    target_kind = %target_kind_label(target_kind),
                    "Target channel closed, message dropped"
                );
            }
        },
    )
}

fn resolve_internal_log_level(id: &str, config: &InternalChannelConfig) -> Option<LogLevel> {
    let enabled = config
        .log
        .as_ref()
        .and_then(|log| log.enabled)
        .unwrap_or(true);
    if !enabled {
        return None;
    }

    if let Some(level) = config.log.as_ref().and_then(|log| log.level) {
        return Some(level);
    }

    match id {
        INTERNAL_AUDIT_ID | INTERNAL_METRIC_ID => Some(LogLevel::Debug),
        INTERNAL_NOTIFY_ID => Some(LogLevel::Info),
        INTERNAL_EVENT_ID | INTERNAL_DLQ_ID => Some(LogLevel::Warn),
        _ => Some(LogLevel::Info),
    }
}

fn log_internal_message(level: LogLevel, internal_id: &str, payload: &serde_json::Value) {
    match level {
        LogLevel::Debug => {
            tracing::debug!(internal_id = %internal_id, payload = %payload, "Internal message");
        }
        LogLevel::Info => {
            tracing::info!(internal_id = %internal_id, payload = %payload, "Internal message");
        }
        LogLevel::Warn => {
            tracing::warn!(internal_id = %internal_id, payload = %payload, "Internal message");
        }
        LogLevel::Error => {
            tracing::error!(internal_id = %internal_id, payload = %payload, "Internal message");
        }
    }
}

fn validate_internal_payload(internal_id: &str, payload: &serde_json::Value) -> Result<(), String> {
    match internal_id {
        INTERNAL_AUDIT_ID => serde_json::from_value::<Audit>(payload.clone())
            .map(|_| ())
            .map_err(|e| e.to_string()),
        INTERNAL_EVENT_ID => serde_json::from_value::<Event>(payload.clone())
            .map(|_| ())
            .map_err(|e| e.to_string()),
        INTERNAL_NOTIFY_ID => serde_json::from_value::<Notify>(payload.clone())
            .map(|_| ())
            .map_err(|e| e.to_string()),
        INTERNAL_METRIC_ID => serde_json::from_value::<Metric>(payload.clone())
            .map(|_| ())
            .map_err(|e| e.to_string()),
        INTERNAL_DLQ_ID => serde_json::from_value::<Message>(payload.clone())
            .map(|_| ())
            .map_err(|e| e.to_string()),
        _ => Err("unknown internal channel".to_string()),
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
    /// Create channels for all nodes that receive messages.
    pub(super) fn create_node_channels(&mut self) -> NodeChannels {
        let default_capacity = self.config.system.channel_size();
        let transform_configs: HashMap<&str, &TransformConfig> = self
            .config
            .pipeline
            .transforms
            .iter()
            .map(|cfg| (cfg.id.as_str(), cfg))
            .collect();
        let sink_configs: HashMap<&str, &SinkConfig> = self
            .config
            .pipeline
            .sinks
            .iter()
            .map(|cfg| (cfg.id.as_str(), cfg))
            .collect();
        let mut channels = NodeChannels::new();

        for transform_id in self.transforms.keys() {
            let capacity = transform_configs
                .get(transform_id.as_str())
                .and_then(|cfg| cfg.channel_size)
                .unwrap_or(default_capacity);
            let (tx, rx) = mpsc::channel(capacity);
            channels.insert(transform_id.clone(), tx, rx);
        }

        for sink_id in self.sinks.keys() {
            let capacity = sink_configs
                .get(sink_id.as_str())
                .and_then(|cfg| cfg.channel_size)
                .unwrap_or(default_capacity);
            let (tx, rx) = mpsc::channel(capacity);
            channels.insert(sink_id.clone(), tx, rx);
        }

        if let Some(ref system_channels) = self.system_channels {
            for (internal_id, internal_cfg) in self.config.pipeline.internal.iter() {
                let receiver = self
                    .pending_internal_receivers
                    .remove(internal_id)
                    .unwrap_or_else(|| {
                        let capacity = internal_cfg.channel_size.unwrap_or(default_capacity);
                        let (_, rx) = mpsc::channel(capacity);
                        rx
                    });

                let sender = match internal_id {
                    INTERNAL_AUDIT_ID => system_channels.audit.clone(),
                    INTERNAL_EVENT_ID => system_channels.event.clone(),
                    INTERNAL_NOTIFY_ID => system_channels.notify.clone(),
                    INTERNAL_METRIC_ID => system_channels.metric.clone(),
                    INTERNAL_DLQ_ID => system_channels.dlq.clone(),
                    _ => {
                        let capacity = internal_cfg.channel_size.unwrap_or(default_capacity);
                        let (tx, _) = mpsc::channel(capacity);
                        tx
                    }
                };

                channels.insert(internal_id.to_string(), sender, receiver);
            }
        } else {
            for (internal_id, internal_cfg) in self.config.pipeline.internal.iter() {
                let capacity = internal_cfg.channel_size.unwrap_or(default_capacity);
                let (tx, rx) = mpsc::channel(capacity);
                channels.insert(internal_id.to_string(), tx, rx);
            }
        }

        channels
    }

    /// Spawn source tasks and return their handles
    pub(super) fn spawn_source_tasks(
        &self,
        node_channels: &NodeChannels,
        status_tx: mpsc::Sender<(String, std::result::Result<(), String>)>,
        system_channels: Option<SystemChannels>,
        config_maps: &ConfigMaps<'_>,
    ) -> Vec<JoinHandle<()>> {
        let mut handles = Vec::new();

        for (source_id, source) in &self.sources {
            let source_cfg = config_maps
                .sources
                .get(source_id.as_str())
                .expect("source config must exist");
            let targets = build_target_senders(&source_cfg.to, node_channels, config_maps);
            let metrics = Arc::clone(&self.metrics);
            let send_hook: SendHook = Arc::new(move || metrics.record_sent());
            let drop_hook = build_drop_hook(
                source_id.clone(),
                "source",
                system_channels.clone(),
                Arc::clone(&self.metrics),
            );
            let mut sender = MessageSender::new(targets, Some(send_hook)).with_drop_hook(drop_hook);
            let source_ttl = source_cfg.ttl.clone();
            sender = sender.with_ttl(source_ttl);

            // Add audit hook if system channels are available
            // Lookup operation type from config (default to "emit" if not found)
            if let Some(ref channels) = system_channels {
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

    pub(super) fn spawn_internal_tasks(
        &self,
        node_channels: &mut NodeChannels,
        system_channels: Option<SystemChannels>,
        metrics: Arc<PipelineMetrics>,
        config_maps: &ConfigMaps<'_>,
    ) -> Vec<JoinHandle<()>> {
        let mut handles = Vec::new();

        for (internal_id, internal_cfg) in config_maps.internal.iter() {
            let Some(mut rx) = node_channels.take_receiver(internal_id) else {
                tracing::warn!(internal_id = %internal_id, "Internal channel not found");
                continue;
            };

            let targets = build_target_senders(&internal_cfg.to, node_channels, config_maps);
            let sender = if targets.is_empty() {
                None
            } else {
                let drop_hook = build_drop_hook(
                    internal_id.to_string(),
                    "internal",
                    system_channels.clone(),
                    Arc::clone(&metrics),
                );
                Some(MessageSender::new(targets, None).with_drop_hook(drop_hook))
            };

            let log_level = resolve_internal_log_level(internal_id, internal_cfg);

            let handle = tokio::spawn(async move {
                tracing::info!(internal_id = %internal_id, "Internal channel task started");

                while let Some(msg) = rx.recv().await {
                    if let Err(error) = validate_internal_payload(internal_id, &msg.payload) {
                        tracing::warn!(
                            internal_id = %internal_id,
                            error = %error,
                            "Invalid internal payload, message dropped"
                        );
                        continue;
                    }

                    if let Some(level) = log_level {
                        log_internal_message(level, internal_id, &msg.payload);
                    }

                    if let Some(ref sender) = sender
                        && sender.send(msg.clone()).is_err()
                    {
                        tracing::debug!(
                            internal_id = %internal_id,
                            "Internal message dropped (no downstream targets)"
                        );
                    }
                }

                tracing::info!(internal_id = %internal_id, "Internal channel task completed");
            });

            handles.push(handle);
        }

        handles
    }

    /// Spawn transform tasks that process input channels and emit to downstream targets.
    pub(super) fn spawn_transform_tasks(
        &self,
        node_channels: &mut NodeChannels,
        system_channels: Option<SystemChannels>,
        metrics: Arc<PipelineMetrics>,
        config_maps: &ConfigMaps<'_>,
    ) -> Vec<JoinHandle<()>> {
        let mut handles = Vec::with_capacity(self.transforms.len());
        let reverse_edges = build_reverse_edges(&self.config);

        for (transform_id, transform) in &self.transforms {
            let Some(mut rx) = node_channels.take_receiver(transform_id) else {
                tracing::warn!(transform_id = %transform_id, "Transform channel not found");
                continue;
            };

            let transform_config = config_maps
                .transforms
                .get(transform_id.as_str())
                .expect("transform config must exist: built from same config source");

            let targets = build_target_senders(&transform_config.to, node_channels, config_maps);
            if targets.is_empty() {
                tracing::warn!(transform_id = %transform_id, "Transform has no valid targets");
            }

            let drop_hook = build_drop_hook(
                transform_id.clone(),
                "transform",
                system_channels.clone(),
                Arc::clone(&metrics),
            );
            let sender = MessageSender::new(targets, None).with_drop_hook(drop_hook);

            let deps = resolve_internal_dependencies(transform_id.as_str(), &reverse_edges);
            let suppress = deps.suppress();

            let step_list = transform_config
                .steps
                .iter()
                .map(|s| s.step_type.as_str())
                .collect::<Vec<_>>()
                .join(",");
            let step_list = Arc::<str>::from(step_list);

            let transform = Arc::clone(transform);
            let transform_id_clone = transform_id.clone();
            let channels = system_channels.clone();
            let metrics = Arc::clone(&metrics);

            let handle = tokio::spawn(async move {
                tracing::info!(transform_id = %transform_id_clone, "Transform task started");

                while let Some(msg) = rx.recv().await {
                    let msg_owned = (*msg).clone();
                    let message_id = msg.meta.id.to_string();
                    let start = Instant::now();

                    match transform.process(msg_owned).await {
                        Ok(outputs) => {
                            let duration_ms = start.elapsed().as_millis() as u64;

                            if !deps.any()
                                && let Some(ref ch) = channels
                            {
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

                            for mut output_msg in outputs {
                                let route_targets = output_msg.meta.route_targets.take();
                                let shared = Arc::new(output_msg);
                                let result = match route_targets {
                                    Some(ref targets) => sender.send_to(shared, Some(targets)),
                                    None => sender.send(shared),
                                };
                                if result.is_err() {
                                    tracing::debug!(
                                        transform_id = %transform_id_clone,
                                        "Transform output dropped (no downstream targets)"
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
                                if !deps.any() {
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
                                }

                                route_error_to_system(
                                    ch,
                                    &metrics,
                                    &transform_id_clone,
                                    "transform",
                                    Some("transform"),
                                    Some(step_list.as_ref()),
                                    &error_msg,
                                    &msg,
                                    suppress,
                                )
                                .await;
                            }
                        }
                    }
                }

                tracing::info!(transform_id = %transform_id_clone, "Transform task completed");
            });
            handles.push(handle);
        }

        handles
    }

    pub(super) fn spawn_sink_tasks(
        &self,
        node_channels: &mut NodeChannels,
        system_channels: Option<SystemChannels>,
        metrics: Arc<PipelineMetrics>,
        config_maps: &ConfigMaps<'_>,
    ) -> Vec<JoinHandle<()>> {
        let mut sink_handles = Vec::with_capacity(self.sinks.len());
        let reverse_edges = build_reverse_edges(&self.config);

        for (sink_id, sink) in &self.sinks {
            let Some(mut rx) = node_channels.take_receiver(sink_id) else {
                tracing::warn!(sink_id = %sink_id, "Sink channel not found");
                continue;
            };

            let deps = resolve_internal_dependencies(sink_id.as_str(), &reverse_edges);
            if deps.any() {
                tracing::info!(
                    sink_id = %sink_id,
                    audit = deps.audit,
                    event = deps.event,
                    notify = deps.notify,
                    metric = deps.metric,
                    dlq = deps.dlq,
                    "Sink consumes internal messages; suppressing specific error loops"
                );
            }

            let suppress = deps.suppress();

            let sink = Arc::clone(sink);
            let sink_id_clone = sink_id.clone();
            let channels = system_channels.clone();
            let metrics = Arc::clone(&metrics);

            let operation = config_maps
                .sinks
                .get(sink_id.as_str())
                .map(|cfg| cfg.sink_type.as_str())
                .unwrap_or("sink")
                .to_string();

            let handle = tokio::spawn(async move {
                tracing::info!(sink_id = %sink_id_clone, "Sink task started");

                while let Some(msg) = rx.recv().await {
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

                            if let Some(ref channels) = channels {
                                if !deps.audit {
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

                                route_error_to_system(
                                    channels,
                                    &metrics,
                                    &sink_id_clone,
                                    "sink",
                                    Some(&operation),
                                    None,
                                    &error_msg,
                                    &msg,
                                    suppress,
                                )
                                .await;
                            }
                        }
                        Ok(decision) => {
                            let duration_ms = start.elapsed().as_millis() as u64;
                            metrics.record_received();

                            let SinkDecision { labels, events } = decision;

                            if !events.is_empty()
                                && !deps.event
                                && let Some(ref channels) = channels
                            {
                                for event in events {
                                    channels.send_event(event).await;
                                }
                            }

                            if !deps.audit
                                && let Some(ref channels) = channels
                            {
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

                tracing::info!(sink_id = %sink_id_clone, "Sink task completed");
            });
            sink_handles.push(handle);
        }

        sink_handles
    }
}

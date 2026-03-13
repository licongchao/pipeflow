//! Configuration parsing

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::time::Duration;

use chrono::NaiveTime;
use chrono_tz::Tz;
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;

use crate::common::retry::RetryConfig;
use crate::error::{Error, Result};

macro_rules! merge_option_fields {
    ($self:ident, $other:ident, $($field:ident),+ $(,)?) => {
        $(
            if $other.$field.is_some() {
                $self.$field = $other.$field.clone();
            }
        )+
    };
}

macro_rules! config_validation_error {
    ($reason:expr) => {
        Error::config_validation($reason, None)
    };
    ($field:expr, $reason:expr) => {
        Error::config_validation($reason, Some($field.to_string()))
    };
}

/// Root configuration
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Config {
    /// System configuration (e.g. default buffer settings)
    #[serde(default, alias = "global")]
    pub system: SystemConfig,

    /// Pipeline definition
    #[serde(default)]
    pub pipeline: PipelineConfig,
}

/// Pipeline configuration section
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PipelineConfig {
    /// Source definitions
    #[serde(default)]
    pub sources: Vec<SourceConfig>,
    /// Transform definitions
    #[serde(default)]
    pub transforms: Vec<TransformConfig>,
    /// Sink definitions
    #[serde(default)]
    pub sinks: Vec<SinkConfig>,
    /// Internal channel configuration
    #[serde(default)]
    pub internal: InternalConfig,
}

impl Config {
    /// Load configuration from a YAML string.
    ///
    /// Environment variables in the format `${VAR}` (with curly braces) are expanded
    /// before parsing. The `$VAR` syntax (without braces) is reserved for pipeflow's
    /// built-in template variables like `$UUID`, `$NOW`, etc.
    ///
    /// Missing environment variables will cause an error.
    pub fn from_yaml(yaml: &str) -> Result<Self> {
        let expanded = Self::expand_env_vars(yaml)?;
        Ok(serde_yaml::from_str(&expanded)?)
    }

    /// Expand only `${VAR}` syntax environment variables.
    /// Leaves `$VAR` syntax untouched for pipeflow's built-in variables.
    fn expand_env_vars(input: &str) -> Result<String> {
        // Fast path: if no `${` sequence is found, return as is.
        if !input.contains("${") {
            return Ok(input.to_string());
        }

        use regex::{Captures, Regex};
        use std::sync::LazyLock;

        // Match ${VAR} or ${VAR:-default} syntax only
        // Variable names must consist of alphanumeric characters and underscores.
        // This prevents matching JSONPath expressions like `${ $.price }` or other template syntax.
        static ENV_VAR_RE: LazyLock<Regex> =
            LazyLock::new(|| Regex::new(r"\$\{([a-zA-Z_][a-zA-Z0-9_]*)(?::-([^}]*))?\}").unwrap());

        let mut error: Option<String> = None;
        let result = ENV_VAR_RE.replace_all(input, |caps: &Captures| {
            // If previous error occurred, return empty string to continue replacement
            // (we will error out at the end anyway)
            if error.is_some() {
                return String::new();
            }

            let var_name = &caps[1];
            match std::env::var(var_name) {
                Ok(val) => val,
                Err(_) => {
                    // Check for default value
                    if let Some(default) = caps.get(2) {
                        default.as_str().to_string()
                    } else {
                        error = Some(format!("environment variable '{}' not found", var_name));
                        String::new()
                    }
                }
            }
        });

        if let Some(err) = error {
            return Err(config_validation_error!(format!(
                "Failed to expand environment variables: {}",
                err
            )));
        }

        Ok(result.into_owned())
    }

    /// Load configuration from a YAML file or directory of YAML files and validate it.
    ///
    /// If `path` is a directory, all `*.yaml` and `*.yml` files in it will
    /// be loaded in alphabetical order and merged.
    pub fn from_file(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let mut config = Config::default();

        if path.is_dir() {
            let mut entries: Vec<_> = std::fs::read_dir(path)?
                .filter_map(|e| e.ok())
                .map(|e| e.path())
                .filter(|p| {
                    p.extension()
                        .map(|ext| ext == "yaml" || ext == "yml")
                        .unwrap_or(false)
                })
                .collect();

            // Sort to ensure deterministic loading order
            entries.sort();

            if entries.is_empty() {
                return Err(config_validation_error!(format!(
                    "No .yaml or .yml files found in directory: {:?}",
                    path
                )));
            }

            for entry in entries {
                let content = std::fs::read_to_string(&entry)?;
                let partial = Self::from_yaml(&content)?;
                config.merge(partial);
            }
        } else {
            let content = std::fs::read_to_string(path)?;
            config = Self::from_yaml(&content)?;
        }

        config.normalize()?;
        config.validate()?;
        Ok(config)
    }

    /// Merge another configuration into this one
    pub fn merge(&mut self, other: Config) {
        // Merge system config (override)
        if other.system.channel_size.is_some() {
            self.system.channel_size = other.system.channel_size;
        }
        if other.system.shutdown_timeout.is_some() {
            self.system.shutdown_timeout = other.system.shutdown_timeout;
        }
        if other.system.metrics_log_interval.is_some() {
            self.system.metrics_log_interval = other.system.metrics_log_interval;
        }
        if other.system.retry.is_some() {
            self.system.retry = other.system.retry;
        }
        self.system.notify.merge(&other.system.notify);
        self.system.api.merge(&other.system.api);
        self.system.database.merge(&other.system.database);

        // Merge pipeline config
        self.pipeline.sources.extend(other.pipeline.sources);
        self.pipeline.transforms.extend(other.pipeline.transforms);
        self.pipeline.sinks.extend(other.pipeline.sinks);
        self.pipeline.internal.merge(&other.pipeline.internal);
    }

    /// Normalize configuration.
    pub fn normalize(&mut self) -> Result<()> {
        // Ensure system.api.enabled is a confirmed value when omitted.
        // This keeps `config show` deterministic and makes intent explicit.
        if self.system.api.enabled.is_none() {
            self.system.api.enabled = Some(false);
        }

        Ok(())
    }

    /// Return all edges in the pipeline (from -> to).
    pub fn input_edges(&self) -> Vec<(&str, &str)> {
        let mut edges = Vec::new();

        for source in &self.pipeline.sources {
            for target in &source.to {
                edges.push((source.id.as_str(), target.as_str()));
            }
        }
        for transform in &self.pipeline.transforms {
            for target in &transform.to {
                edges.push((transform.id.as_str(), target.as_str()));
            }
        }
        for (internal_id, internal_cfg) in self.pipeline.internal.iter() {
            for target in &internal_cfg.to {
                edges.push((internal_id, target.as_str()));
            }
        }

        edges
    }

    /// Validate configuration (duplicate IDs, input references, cycle detection, unused nodes)
    pub fn validate(&self) -> Result<()> {
        let mut normalized = self.clone();
        normalized.normalize()?;
        normalized.validate_inner()
    }

    fn validate_inner(&self) -> Result<()> {
        if matches!(self.system.channel_size, Some(0)) {
            return Err(config_validation_error!(
                "system.channel_size must be greater than 0"
            ));
        }
        if let Some(silence) = &self.system.notify.silence
            && let Some(window) = silence.window
            && window.is_zero()
        {
            return Err(config_validation_error!(
                "system.notify.silence.window must be greater than 0"
            ));
        }
        if let Some(active_window) = &self.system.notify.active_window {
            validate_notify_active_window("system.notify.active_window", active_window)?;
        }
        if let Some(retry) = &self.system.retry
            && let Err(err) = retry.validate()
        {
            let reason = match err {
                Error::Config(msg) => {
                    let trimmed = msg.strip_prefix("retry ").unwrap_or(&msg);
                    format!("system.retry {}", trimmed)
                }
                Error::ConfigValidation { reason, .. } => {
                    let trimmed = reason.strip_prefix("retry ").unwrap_or(reason.as_str());
                    format!("system.retry {}", trimmed)
                }
                _ => err.to_string(),
            };
            return Err(config_validation_error!(reason));
        }

        let mut ids: HashSet<&str> = HashSet::new();
        let mut source_ids: HashSet<&str> = HashSet::new();
        let mut sink_ids: HashSet<&str> = HashSet::new();
        let mut transform_ids: HashSet<&str> = HashSet::new();

        let internal_ids: HashSet<&str> = crate::internal::VALID_INTERNAL_IDS
            .iter()
            .copied()
            .collect();

        // Collect all node IDs and check for duplicates
        for source in &self.pipeline.sources {
            if let Some(ttl) = &source.ttl {
                validate_source_ttl(&source.id, ttl)?;
            }
            if !ids.insert(source.id.as_str()) {
                return Err(config_validation_error!(format!(
                    "Duplicate source ID: {}",
                    source.id
                )));
            }
            source_ids.insert(source.id.as_str());
            if internal_ids.contains(source.id.as_str()) {
                return Err(config_validation_error!(format!(
                    "Source '{}' is reserved for internal use",
                    source.id
                )));
            }
            if source.to.is_empty() {
                return Err(config_validation_error!(format!(
                    "Source '{}' has no 'to' targets defined",
                    source.id
                )));
            }
        }

        for transform in &self.pipeline.transforms {
            if matches!(transform.channel_size, Some(0)) {
                return Err(config_validation_error!(format!(
                    "Transform '{}' has channel_size of 0 (must be greater than 0)",
                    transform.id
                )));
            }
            if !ids.insert(transform.id.as_str()) {
                return Err(config_validation_error!(format!(
                    "Duplicate transform ID: {}",
                    transform.id
                )));
            }
            transform_ids.insert(transform.id.as_str());
            if internal_ids.contains(transform.id.as_str()) {
                return Err(config_validation_error!(format!(
                    "Transform '{}' is reserved for internal use",
                    transform.id
                )));
            }
            if transform.to.is_empty() {
                return Err(config_validation_error!(format!(
                    "Transform '{}' has no 'to' targets defined",
                    transform.id
                )));
            }
            validate_transform_steps(transform)?;
        }

        for sink in &self.pipeline.sinks {
            if matches!(sink.channel_size, Some(0)) {
                return Err(config_validation_error!(format!(
                    "Sink '{}' has channel_size of 0 (must be greater than 0)",
                    sink.id
                )));
            }
            if !ids.insert(sink.id.as_str()) {
                return Err(config_validation_error!(format!(
                    "Duplicate sink ID: {}",
                    sink.id
                )));
            }
            sink_ids.insert(sink.id.as_str());
            if internal_ids.contains(sink.id.as_str()) {
                return Err(config_validation_error!(format!(
                    "Sink '{}' is reserved for internal use",
                    sink.id
                )));
            }
        }

        for (internal_id, internal_cfg) in self.pipeline.internal.iter() {
            if matches!(internal_cfg.channel_size, Some(0)) {
                return Err(config_validation_error!(format!(
                    "Internal channel '{}' has channel_size of 0 (must be greater than 0)",
                    internal_id
                )));
            }
        }

        let mut target_ids: HashSet<&str> = HashSet::new();
        target_ids.extend(transform_ids.iter().copied());
        target_ids.extend(sink_ids.iter().copied());
        target_ids.extend(internal_ids.iter().copied());

        let validate_targets =
            |label: &str, node_id: &str, targets: &[String], allow_empty: bool| -> Result<()> {
                if targets.is_empty() && !allow_empty {
                    return Err(config_validation_error!(format!(
                        "{} '{}' has no 'to' targets defined",
                        label, node_id
                    )));
                }

                let mut seen = HashSet::new();
                for target in targets {
                    let target_id = target.as_str();
                    if !seen.insert(target_id) {
                        return Err(config_validation_error!(format!(
                            "{} '{}' has duplicate target '{}'",
                            label, node_id, target_id
                        )));
                    }
                    if node_id == target_id {
                        return Err(config_validation_error!(format!(
                            "{} '{}' cannot target itself",
                            label, node_id
                        )));
                    }
                    if !target_ids.contains(target_id) {
                        return Err(config_validation_error!(format!(
                            "{} '{}' references unknown target '{}'",
                            label, node_id, target_id
                        )));
                    }
                }
                Ok(())
            };

        for source in &self.pipeline.sources {
            validate_targets("Source", &source.id, &source.to, false)?;
        }
        for transform in &self.pipeline.transforms {
            validate_targets("Transform", &transform.id, &transform.to, false)?;
        }
        for (internal_id, internal_cfg) in self.pipeline.internal.iter() {
            validate_targets("Internal", internal_id, &internal_cfg.to, true)?;
        }

        // Track used nodes to detect orphans
        let mut used_sink_ids: HashSet<String> = HashSet::new();
        let mut used_transform_ids: HashSet<String> = HashSet::new();

        let mut mark_targets = |targets: &[String]| {
            for target in targets {
                let target_id = target.as_str();
                if transform_ids.contains(target_id) {
                    used_transform_ids.insert(target.clone());
                } else if sink_ids.contains(target_id) {
                    used_sink_ids.insert(target.clone());
                }
            }
        };

        for source in &self.pipeline.sources {
            mark_targets(&source.to);
        }
        for transform in &self.pipeline.transforms {
            mark_targets(&transform.to);
        }
        for (_, internal_cfg) in self.pipeline.internal.iter() {
            mark_targets(&internal_cfg.to);
        }

        // Check for unused sinks
        for sink in &self.pipeline.sinks {
            if !used_sink_ids.contains(sink.id.as_str()) {
                return Err(config_validation_error!(format!(
                    "Sink '{}' is not used by any upstream node",
                    sink.id
                )));
            }
        }

        // Check for unused transforms (no upstream)
        for transform in &self.pipeline.transforms {
            if !used_transform_ids.contains(transform.id.as_str()) {
                return Err(config_validation_error!(format!(
                    "Transform '{}' is not used by any upstream node",
                    transform.id
                )));
            }
        }

        // Check for cycles using DFS
        self.validate_no_cycles()?;

        Ok(())
    }

    /// Detect cycles in the pipeline DAG using depth-first search
    fn validate_no_cycles(&self) -> Result<()> {
        // Build adjacency list: node_id -> list of downstream node_ids
        let mut graph: HashMap<&str, Vec<&str>> = HashMap::new();

        // Ensure all nodes exist in the graph even if they have no outgoing edges.
        for source in &self.pipeline.sources {
            graph.entry(source.id.as_str()).or_default();
        }
        for transform in &self.pipeline.transforms {
            graph.entry(transform.id.as_str()).or_default();
        }
        for sink in &self.pipeline.sinks {
            graph.entry(sink.id.as_str()).or_default();
        }
        for (internal_id, _) in self.pipeline.internal.iter() {
            graph.entry(internal_id).or_default();
        }

        // Add edges from upstream nodes to their downstream consumers.
        for (from, to) in self.input_edges() {
            graph.entry(from).or_default().push(to);
        }

        // Track visited nodes: 0 = unvisited, 1 = in current path, 2 = done
        let mut state: HashMap<&str, u8> = HashMap::new();

        // Iterate deterministically for stable error messages.
        let mut nodes: Vec<&str> = graph.keys().copied().collect();
        nodes.sort_unstable();

        for node in nodes {
            if let Some(cycle_node) = Self::dfs_detect_cycle(node, &graph, &mut state) {
                return Err(config_validation_error!(format!(
                    "Cycle detected in pipeline at node '{}'",
                    cycle_node
                )));
            }
        }

        Ok(())
    }

    /// DFS helper for cycle detection. Returns Some(node_id) if cycle found.
    fn dfs_detect_cycle<'a>(
        node: &'a str,
        graph: &HashMap<&str, Vec<&'a str>>,
        state: &mut HashMap<&'a str, u8>,
    ) -> Option<&'a str> {
        match state.get(node) {
            Some(2) => return None,       // Already fully processed
            Some(1) => return Some(node), // Back edge = cycle
            _ => {}
        }

        state.insert(node, 1); // Mark as in current path

        if let Some(neighbors) = graph.get(node) {
            for &neighbor in neighbors {
                if let Some(cycle_node) = Self::dfs_detect_cycle(neighbor, graph, state) {
                    return Some(cycle_node);
                }
            }
        }

        state.insert(node, 2); // Mark as done
        None
    }
}

fn validate_transform_steps(transform: &TransformConfig) -> Result<()> {
    const ALLOWED_STEPS: &[&str] = &["filter", "compute", "remap", "split", "switch"];

    let target_set: HashSet<&str> = transform.to.iter().map(|t| t.as_str()).collect();

    for (step_index, step) in transform.steps.iter().enumerate() {
        if !ALLOWED_STEPS.contains(&step.step_type.as_str()) {
            return Err(config_validation_error!(format!(
                "Transform '{}' has unsupported step type '{}' at index {}",
                transform.id, step.step_type, step_index
            )));
        }

        if step.step_type == "switch" {
            let cfg: crate::transform::switch::SwitchStepConfig =
                serde_yaml::from_value(step.config.clone()).map_err(|e| {
                    config_validation_error!(format!(
                        "Transform '{}' switch step config invalid: {}",
                        transform.id, e
                    ))
                })?;

            if cfg.routes.is_empty() {
                return Err(config_validation_error!(format!(
                    "Transform '{}' switch step requires at least one route",
                    transform.id
                )));
            }

            for (route_index, route) in cfg.routes.iter().enumerate() {
                if route.to.is_empty() {
                    return Err(config_validation_error!(format!(
                        "Transform '{}' switch step route {} has empty 'to'",
                        transform.id,
                        route_index + 1
                    )));
                }

                let mut seen = HashSet::new();
                for target in &route.to {
                    let target_id = target.as_str();
                    if !seen.insert(target_id) {
                        return Err(config_validation_error!(format!(
                            "Transform '{}' switch step route {} has duplicate target '{}'",
                            transform.id,
                            route_index + 1,
                            target_id
                        )));
                    }
                    if !target_set.contains(target_id) {
                        return Err(config_validation_error!(format!(
                            "Transform '{}' switch step route {} references unknown target '{}'",
                            transform.id,
                            route_index + 1,
                            target_id
                        )));
                    }
                }
            }

            if let Some(default_to) = cfg.default_to.as_ref() {
                if default_to.is_empty() {
                    return Err(config_validation_error!(format!(
                        "Transform '{}' switch step default_to must be non-empty",
                        transform.id
                    )));
                }

                let mut seen = HashSet::new();
                for target in default_to {
                    let target_id = target.as_str();
                    if !seen.insert(target_id) {
                        return Err(config_validation_error!(format!(
                            "Transform '{}' switch step default_to has duplicate target '{}'",
                            transform.id, target_id
                        )));
                    }
                    if !target_set.contains(target_id) {
                        return Err(config_validation_error!(format!(
                            "Transform '{}' switch step default_to references unknown target '{}'",
                            transform.id, target_id
                        )));
                    }
                }
            }
        }
    }

    Ok(())
}

const DEFAULT_SYSTEM_CHANNEL_SIZE: usize = 256;
const DEFAULT_SHUTDOWN_TIMEOUT_SECS: u64 = 5;

/// System configuration
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SystemConfig {
    /// Default buffer size for node channels (transform/sink/internal).
    ///
    /// The default value is `None` so directory-based config merging can distinguish between:
    /// - "not specified in this file" (None) vs
    /// - "explicitly set" (Some(...))
    ///
    /// The effective default is still applied by `channel_size()`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_size: Option<usize>,
    /// Timeout for graceful shutdown before aborting tasks.
    ///
    /// The default value is `None` so directory-based config merging can distinguish between:
    /// - "not specified in this file" (None) vs
    /// - "explicitly set" (Some(...))
    ///
    /// The effective default is still applied by `shutdown_timeout()`.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "humantime_serde::option"
    )]
    pub shutdown_timeout: Option<Duration>,
    /// Interval for periodic metrics logging (default: 60s).
    ///
    /// The default value is `None` so directory-based config merging can distinguish between:
    /// - "not specified in this file" (None) vs
    /// - "explicitly set" (Some(...))
    ///
    /// The effective default is still applied by `metrics_log_interval()`.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "humantime_serde::option"
    )]
    pub metrics_log_interval: Option<Duration>,
    /// Default retry policy for nodes that support retry (e.g. http_client sources).
    ///
    /// If a node omits its retry block, it inherits this policy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry: Option<RetryConfig>,
    /// Base directory for persistent data storage (default: "./data").
    ///
    /// The default value is `None` so directory-based config merging can distinguish.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data_dir: Option<String>,

    /// System notify defaults
    #[serde(default)]
    pub notify: SystemNotifyConfig,

    /// API server configuration
    #[serde(default)]
    pub api: SystemApiConfig,

    /// Database connection pool configuration
    #[serde(default)]
    pub database: SystemDatabaseConfig,
}

impl SystemConfig {
    /// Get system channel size with fallback to default
    pub fn channel_size(&self) -> usize {
        self.channel_size.unwrap_or(DEFAULT_SYSTEM_CHANNEL_SIZE)
    }

    /// Get shutdown timeout with fallback to default
    pub fn shutdown_timeout(&self) -> Duration {
        self.shutdown_timeout
            .unwrap_or(Duration::from_secs(DEFAULT_SHUTDOWN_TIMEOUT_SECS))
    }

    /// Get metrics logging interval with fallback to default
    pub fn metrics_log_interval(&self) -> Duration {
        self.metrics_log_interval.unwrap_or(Duration::from_secs(60))
    }

    /// Get data directory with fallback to default
    pub fn data_dir(&self) -> String {
        self.data_dir
            .clone()
            .unwrap_or_else(|| "./data".to_string())
    }

    /// SystemApiConfig
    pub fn api(&self) -> &SystemApiConfig {
        &self.api
    }
}

/// System API server configuration.
///
/// The API server provides health check and metrics endpoints for internal
/// monitoring. By default, it binds to `127.0.0.1:8000` (localhost only).
///
/// **Security:** These endpoints are unauthenticated and intended for internal
/// use only (e.g., Kubernetes probes, local Prometheus scraping). If external
/// access is required, use a reverse proxy with appropriate authentication.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SystemApiConfig {
    /// Enable API server (default: false)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    /// API server port (default: 8000)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port: Option<u16>,
    /// Bind address (default: "127.0.0.1" for localhost only)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bind: Option<String>,
}

impl SystemApiConfig {
    /// Get API server enabled status (default: false)
    pub fn enabled(&self) -> bool {
        self.enabled.unwrap_or(false)
    }

    /// Get API server port with fallback to default (8000)
    pub fn port(&self) -> u16 {
        self.port.unwrap_or(8000)
    }

    /// Get bind address with fallback to default (127.0.0.1)
    pub fn bind(&self) -> String {
        self.bind.clone().unwrap_or_else(|| "127.0.0.1".to_string())
    }

    /// Merge another system API config into this one.
    pub fn merge(&mut self, other: &SystemApiConfig) {
        merge_option_fields!(self, other, enabled, port, bind);
    }
}

/// System-level database configuration.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SystemDatabaseConfig {
    /// PostgreSQL connection pool configuration
    #[serde(default)]
    pub postgres: PostgresPoolConfig,
}

impl SystemDatabaseConfig {
    /// Merge another system database config into this one.
    pub fn merge(&mut self, other: &SystemDatabaseConfig) {
        self.postgres.merge(&other.postgres);
    }
}

/// PostgreSQL connection pool configuration.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PostgresPoolConfig {
    /// Maximum number of connections in the pool (default: 5)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_connections: Option<u32>,
}

impl PostgresPoolConfig {
    /// Get max connections with fallback to default (5)
    pub fn max_connections(&self) -> u32 {
        self.max_connections.unwrap_or(5)
    }

    /// Merge another postgres pool config into this one.
    pub fn merge(&mut self, other: &PostgresPoolConfig) {
        merge_option_fields!(self, other, max_connections);
    }
}

/// System-level notify configuration.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SystemNotifyConfig {
    /// Default notify silence settings
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub silence: Option<SystemNotifySilenceConfig>,
    /// Default notify active window settings
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_window: Option<SystemNotifyActiveWindowConfig>,
}

impl SystemNotifyConfig {
    /// Merge another system notify config into this one.
    pub fn merge(&mut self, other: &SystemNotifyConfig) {
        if let Some(other_silence) = &other.silence {
            if let Some(current) = &mut self.silence {
                current.merge(other_silence);
            } else {
                self.silence = Some(other_silence.clone());
            }
        }
        if let Some(other_window) = &other.active_window {
            if let Some(current) = &mut self.active_window {
                current.merge(other_window);
            } else {
                self.active_window = Some(other_window.clone());
            }
        }
    }
}

/// Days of week for notify active window configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum NotifyActiveWindowDay {
    /// Monday.
    Mon,
    /// Tuesday.
    Tue,
    /// Wednesday.
    Wed,
    /// Thursday.
    Thu,
    /// Friday.
    Fri,
    /// Saturday.
    Sat,
    /// Sunday.
    Sun,
}

impl NotifyActiveWindowDay {
    /// Convert to chrono weekday.
    pub fn weekday(self) -> chrono::Weekday {
        match self {
            NotifyActiveWindowDay::Mon => chrono::Weekday::Mon,
            NotifyActiveWindowDay::Tue => chrono::Weekday::Tue,
            NotifyActiveWindowDay::Wed => chrono::Weekday::Wed,
            NotifyActiveWindowDay::Thu => chrono::Weekday::Thu,
            NotifyActiveWindowDay::Fri => chrono::Weekday::Fri,
            NotifyActiveWindowDay::Sat => chrono::Weekday::Sat,
            NotifyActiveWindowDay::Sun => chrono::Weekday::Sun,
        }
    }
}

/// System-level active window configuration for notify sinks.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SystemNotifyActiveWindowConfig {
    /// Window start time (HH:MM)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start: Option<String>,
    /// Window end time (HH:MM)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end: Option<String>,
    /// Optional timezone (IANA name, e.g. Asia/Shanghai)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timezone: Option<String>,
    /// Optional active days list (defaults to all days)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub days: Option<Vec<NotifyActiveWindowDay>>,
    /// Severity threshold to bypass the active window
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bypass_severity: Option<crate::common::types::Severity>,
}

impl SystemNotifyActiveWindowConfig {
    fn merge(&mut self, other: &SystemNotifyActiveWindowConfig) {
        merge_option_fields!(self, other, start, end, timezone, days, bypass_severity);
    }
}

/// System-level silence configuration for notify sinks.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SystemNotifySilenceConfig {
    /// Default silence window (e.g. "2h")
    #[serde(default, with = "humantime_serde::option")]
    pub window: Option<Duration>,
    /// Default silence key template
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
}

impl SystemNotifySilenceConfig {
    fn merge(&mut self, other: &SystemNotifySilenceConfig) {
        merge_option_fields!(self, other, window, key);
    }
}

fn validate_notify_active_window(
    label: &str,
    config: &SystemNotifyActiveWindowConfig,
) -> Result<()> {
    let start = config.start.as_deref().ok_or_else(|| {
        config_validation_error!(format!(
            "{}.start is required when active_window is set",
            label
        ))
    })?;
    let end = config.end.as_deref().ok_or_else(|| {
        config_validation_error!(format!(
            "{}.end is required when active_window is set",
            label
        ))
    })?;

    let start_time = parse_notify_active_window_time(&format!("{}.start", label), start)?;
    let end_time = parse_notify_active_window_time(&format!("{}.end", label), end)?;
    if start_time == end_time {
        return Err(config_validation_error!(format!(
            "{}.start and {}.end must not be equal",
            label, label
        )));
    }

    if let Some(tz) = config.timezone.as_deref() {
        if tz.trim().is_empty() {
            return Err(config_validation_error!(format!(
                "{}.timezone must be non-empty",
                label
            )));
        }
        tz.parse::<Tz>().map_err(|e| {
            config_validation_error!(format!(
                "{}.timezone has invalid value '{}': {}",
                label, tz, e
            ))
        })?;
    }

    if let Some(days) = config.days.as_ref()
        && days.is_empty()
    {
        return Err(config_validation_error!(format!(
            "{}.days must not be empty",
            label
        )));
    }

    Ok(())
}

fn parse_notify_active_window_time(label: &str, value: &str) -> Result<NaiveTime> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(config_validation_error!(format!(
            "{} must be non-empty",
            label
        )));
    }
    NaiveTime::parse_from_str(trimmed, "%H:%M").map_err(|e| {
        config_validation_error!(format!(
            "{} must be in HH:MM format (got '{}'): {}",
            label, value, e
        ))
    })
}

fn validate_source_ttl(source_id: &str, ttl: &JsonValue) -> Result<()> {
    match ttl {
        JsonValue::String(s) => {
            if s.trim().is_empty() {
                return Err(config_validation_error!(format!(
                    "Source '{}' ttl must be non-empty",
                    source_id
                )));
            }
        }
        JsonValue::Number(n) => {
            if let Some(i) = n.as_i64() {
                if i < 0 {
                    return Err(config_validation_error!(format!(
                        "Source '{}' ttl must be >= 0",
                        source_id
                    )));
                }
            } else if n.as_u64().is_some() {
                // valid unsigned integer
            } else if let Some(f) = n.as_f64() {
                if !f.is_finite() || f < 0.0 {
                    return Err(config_validation_error!(format!(
                        "Source '{}' ttl must be a non-negative number",
                        source_id
                    )));
                }
                if f.fract() != 0.0 {
                    return Err(config_validation_error!(format!(
                        "Source '{}' ttl must be whole seconds (use string durations for sub-second)",
                        source_id
                    )));
                }
            } else {
                return Err(config_validation_error!(format!(
                    "Source '{}' ttl must be a valid number",
                    source_id
                )));
            }
        }
        _ => {
            return Err(config_validation_error!(format!(
                "Source '{}' ttl must be a string or number",
                source_id
            )));
        }
    }

    Ok(())
}

/// Internal channel configuration
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct InternalConfig {
    /// Audit channel settings
    #[serde(default)]
    pub audit: InternalChannelConfig,
    /// Event channel settings
    #[serde(default)]
    pub event: InternalChannelConfig,
    /// Notify channel settings
    #[serde(default)]
    pub notify: InternalChannelConfig,
    /// Metric channel settings
    #[serde(default)]
    pub metric: InternalChannelConfig,
    /// DLQ channel settings
    #[serde(default)]
    pub dlq: InternalChannelConfig,
}

impl InternalConfig {
    /// Iterate internal channel IDs with their configs in a stable order.
    pub fn iter(&self) -> impl Iterator<Item = (&'static str, &InternalChannelConfig)> {
        use crate::internal::{
            INTERNAL_AUDIT_ID, INTERNAL_DLQ_ID, INTERNAL_EVENT_ID, INTERNAL_METRIC_ID,
            INTERNAL_NOTIFY_ID,
        };
        [
            (INTERNAL_AUDIT_ID, &self.audit),
            (INTERNAL_EVENT_ID, &self.event),
            (INTERNAL_NOTIFY_ID, &self.notify),
            (INTERNAL_METRIC_ID, &self.metric),
            (INTERNAL_DLQ_ID, &self.dlq),
        ]
        .into_iter()
    }

    /// Return the internal channel config for a known internal ID.
    pub fn entry_for(&self, id: &str) -> Option<&InternalChannelConfig> {
        match id {
            crate::internal::INTERNAL_AUDIT_ID => Some(&self.audit),
            crate::internal::INTERNAL_EVENT_ID => Some(&self.event),
            crate::internal::INTERNAL_NOTIFY_ID => Some(&self.notify),
            crate::internal::INTERNAL_METRIC_ID => Some(&self.metric),
            crate::internal::INTERNAL_DLQ_ID => Some(&self.dlq),
            _ => None,
        }
    }

    /// Merge another internal config into this one, overriding set fields.
    pub fn merge(&mut self, other: &InternalConfig) {
        self.audit.merge(&other.audit);
        self.event.merge(&other.event);
        self.notify.merge(&other.notify);
        self.metric.merge(&other.metric);
        self.dlq.merge(&other.dlq);
    }
}

/// Internal channel entry configuration
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct InternalChannelConfig {
    /// Downstream node IDs (transforms, sinks, or internal channels)
    #[serde(default)]
    pub to: Vec<String>,
    /// Channel buffer size (overrides system setting)
    #[serde(default)]
    pub channel_size: Option<usize>,
    /// Optional logging configuration
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log: Option<InternalLogConfig>,
}

impl InternalChannelConfig {
    fn merge(&mut self, other: &InternalChannelConfig) {
        if !other.to.is_empty() {
            self.to = other.to.clone();
        }
        if other.channel_size.is_some() {
            self.channel_size = other.channel_size;
        }
        if let Some(other_log) = &other.log {
            let mut merged = self.log.clone().unwrap_or_default();
            if other_log.enabled.is_some() {
                merged.enabled = other_log.enabled;
            }
            if other_log.level.is_some() {
                merged.level = other_log.level;
            }
            self.log = Some(merged);
        }
    }
}

/// Logging configuration for internal channels.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct InternalLogConfig {
    /// Enable logging (default: true)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    /// Log level override
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub level: Option<LogLevel>,
}

/// Log level for internal channel messages.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LogLevel {
    /// Debug-level logging.
    Debug,
    /// Info-level logging.
    Info,
    /// Warning-level logging.
    Warn,
    /// Error-level logging.
    Error,
}

/// Source configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SourceConfig {
    /// Unique source ID
    pub id: String,
    /// Source type
    #[serde(rename = "type")]
    pub source_type: String,
    /// Downstream node IDs (transforms, sinks, or internal channels)
    #[serde(default)]
    pub to: Vec<String>,
    /// Optional TTL attached to message metadata ($META.ttl)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl: Option<JsonValue>,
    /// Source-specific configuration
    #[serde(default)]
    pub config: serde_yaml::Value,
}

/// Transform configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransformConfig {
    /// Unique transform ID
    pub id: String,
    /// Downstream node IDs (transforms, sinks, or internal channels)
    #[serde(default)]
    pub to: Vec<String>,
    /// Processing steps (executed sequentially)
    #[serde(default)]
    pub steps: Vec<StepConfig>,
    /// Channel buffer size (overrides system setting)
    #[serde(default)]
    pub channel_size: Option<usize>,
}

/// Step configuration within a transform
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StepConfig {
    /// Step type: "filter", "compute", "remap", "split", "switch"
    #[serde(rename = "type")]
    pub step_type: String,
    /// Step-specific configuration
    #[serde(default)]
    pub config: serde_yaml::Value,
}

/// Sink configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SinkConfig {
    /// Unique sink ID
    pub id: String,
    /// Sink type
    #[serde(rename = "type")]
    pub sink_type: String,
    /// Channel buffer size (overrides system setting)
    #[serde(default)]
    pub channel_size: Option<usize>,
    /// Sink-specific configuration
    #[serde(default)]
    pub config: serde_yaml::Value,
}

#[test]
fn test_system_api_config_merge() {
    let mut base = SystemApiConfig::default();
    assert!(!base.enabled());
    assert_eq!(base.port(), 8000);
    assert_eq!(base.bind(), "127.0.0.1");

    let other = SystemApiConfig {
        enabled: Some(true),
        port: Some(9090),
        bind: Some("0.0.0.0".to_string()),
    };

    base.merge(&other);
    assert!(base.enabled());
    assert_eq!(base.port(), 9090);
    assert_eq!(base.bind(), "0.0.0.0");
}

#[cfg(test)]
mod tests;

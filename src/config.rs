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
        if other.system.output_buffer_size.is_some() {
            self.system.output_buffer_size = other.system.output_buffer_size;
        }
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
        self.system.sinks.merge(&other.system.sinks);
        self.system.notify.merge(&other.system.notify);
        self.system.api.merge(&other.system.api);
        self.system.database.merge(&other.system.database);

        // Merge pipeline config
        self.pipeline.sources.extend(other.pipeline.sources);
        self.pipeline.transforms.extend(other.pipeline.transforms);
        self.pipeline.sinks.extend(other.pipeline.sinks);
    }

    /// Normalize configuration.
    pub fn normalize(&mut self) -> Result<()> {
        // Infer transform-to-transform inputs from upstream outputs so users can
        // declare the link on either side.
        let mut transform_index = HashMap::with_capacity(self.pipeline.transforms.len());
        for (idx, transform) in self.pipeline.transforms.iter().enumerate() {
            transform_index.insert(transform.id.clone(), idx);
        }

        let mut edges = Vec::new();
        for transform in &self.pipeline.transforms {
            for output in &transform.outputs {
                if transform_index.contains_key(output) {
                    edges.push((transform.id.clone(), output.clone()));
                }
            }
        }

        for (upstream, downstream) in edges {
            if upstream == downstream {
                continue;
            }
            if let Some(&idx) = transform_index.get(&downstream) {
                let inputs = &mut self.pipeline.transforms[idx].inputs;
                if !inputs.iter().any(|id| id == &upstream) {
                    inputs.push(upstream);
                }
            }
        }

        Ok(())
    }

    /// Return all edges in the pipeline (source -> transform, transform -> sink).
    ///
    /// Sources only emit, transforms connect sources to sinks.
    pub fn input_edges(&self) -> Vec<(&str, &str)> {
        let mut edges = Vec::new();

        for transform in &self.pipeline.transforms {
            for input in &transform.inputs {
                edges.push((input.as_str(), transform.id.as_str()));
            }
            for output in &transform.outputs {
                edges.push((transform.id.as_str(), output.as_str()));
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
        if matches!(self.system.output_buffer_size, Some(0)) {
            return Err(config_validation_error!(
                "system.output_buffer_size must be greater than 0"
            ));
        }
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

        let system_source_ids: HashSet<&str> = crate::source::system::VALID_SYSTEM_SOURCE_IDS
            .iter()
            .copied()
            .collect();
        let system_sink_ids: HashSet<&str> = crate::sink::system::VALID_SYSTEM_SINK_IDS
            .iter()
            .copied()
            .collect();

        // Collect all node IDs and check for duplicates
        for source in &self.pipeline.sources {
            if matches!(source.output_buffer_size, Some(0)) {
                return Err(config_validation_error!(format!(
                    "Source '{}' has output_buffer_size of 0 (must be greater than 0)",
                    source.id
                )));
            }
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
            if system_source_ids.contains(source.id.as_str()) {
                return Err(config_validation_error!(format!(
                    "Source '{}' is reserved for system use",
                    source.id
                )));
            }
        }
        // Collect transform IDs for chain validation
        let mut transform_ids: HashSet<&str> = HashSet::new();
        for transform in &self.pipeline.transforms {
            if matches!(transform.output_buffer_size, Some(0)) {
                return Err(config_validation_error!(format!(
                    "Transform '{}' has output_buffer_size of 0 (must be greater than 0)",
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
            if transform.inputs.is_empty() {
                return Err(config_validation_error!(format!(
                    "Transform '{}' has no inputs defined",
                    transform.id
                )));
            }
            if transform.outputs.is_empty() {
                return Err(config_validation_error!(format!(
                    "Transform '{}' has no outputs defined",
                    transform.id
                )));
            }
        }
        for sink in &self.pipeline.sinks {
            if !ids.insert(sink.id.as_str()) {
                return Err(config_validation_error!(format!(
                    "Duplicate sink ID: {}",
                    sink.id
                )));
            }
            sink_ids.insert(sink.id.as_str());
            if system_sink_ids.contains(sink.id.as_str()) {
                return Err(config_validation_error!(format!(
                    "Sink '{}' is reserved for system use",
                    sink.id
                )));
            }
        }

        // Track used nodes to detect orphans
        let mut used_source_ids: HashSet<&str> = HashSet::new();
        let mut used_sink_ids: HashSet<&str> = HashSet::new();
        let mut used_transform_ids: HashSet<&str> = HashSet::new();

        // Validate input references (sources or other transforms)
        for transform in &self.pipeline.transforms {
            for input_str in &transform.inputs {
                let input = input_str.as_str();
                // Input must be a source, system source, or another transform
                let is_source = source_ids.contains(input) || system_source_ids.contains(input);
                let is_transform = transform_ids.contains(input);

                if !is_source && !is_transform {
                    return Err(config_validation_error!(format!(
                        "Transform '{}' references unknown input '{}' (must be source or transform)",
                        transform.id, input
                    )));
                }

                // Prevent self-reference
                if input == transform.id {
                    return Err(config_validation_error!(format!(
                        "Transform '{}' cannot reference itself as input",
                        transform.id
                    )));
                }

                if source_ids.contains(input) {
                    used_source_ids.insert(input);
                }
                if is_transform {
                    used_transform_ids.insert(input);
                }
            }
            for output_str in &transform.outputs {
                let output = output_str.as_str();
                // Output must be a sink, system sink, or another transform
                let is_sink = sink_ids.contains(output) || system_sink_ids.contains(output);
                let is_transform = transform_ids.contains(output);

                if !is_sink && !is_transform {
                    return Err(config_validation_error!(format!(
                        "Transform '{}' references unknown output '{}' (must be sink or transform)",
                        transform.id, output
                    )));
                }

                // Prevent self-reference
                if output == transform.id {
                    return Err(config_validation_error!(format!(
                        "Transform '{}' cannot reference itself as output",
                        transform.id
                    )));
                }

                if sink_ids.contains(output) {
                    used_sink_ids.insert(output);
                }
                if is_sink {
                    used_transform_ids.insert(transform.id.as_str());
                }
                if is_transform {
                    used_transform_ids.insert(output);
                }
            }
        }

        // Check for unused sources
        for source in &self.pipeline.sources {
            if !used_source_ids.contains(source.id.as_str()) {
                return Err(config_validation_error!(format!(
                    "Source '{}' is not used by any transform",
                    source.id
                )));
            }
        }

        // Check for unused sinks
        for sink in &self.pipeline.sinks {
            if !used_sink_ids.contains(sink.id.as_str()) {
                return Err(config_validation_error!(format!(
                    "Sink '{}' is not used by any transform",
                    sink.id
                )));
            }
        }

        // Check for unused transforms
        for transform in &self.pipeline.transforms {
            if !used_transform_ids.contains(transform.id.as_str()) {
                return Err(config_validation_error!(format!(
                    "Transform '{}' is not used by any transform or sink",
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

        // Add edges from inputs and outputs to their consumers.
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

/// Default buffer size for broadcast outputs (fan-out channels).
const DEFAULT_OUTPUT_BUFFER_SIZE: usize = 1024;
const DEFAULT_SYSTEM_CHANNEL_SIZE: usize = 256;
const DEFAULT_SHUTDOWN_TIMEOUT_SECS: u64 = 5;

/// System configuration
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SystemConfig {
    /// Default broadcast output buffer size for sources/transforms (default: 1024)
    ///
    /// The default value is `None` so directory-based config merging can distinguish between:
    /// - "not specified in this file" (None) vs
    /// - "explicitly set" (Some(...))
    ///
    /// The effective default is still applied by `output_buffer_size()`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_buffer_size: Option<usize>,
    /// Buffer size for system channels (DLQ/Event/Notify).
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

    /// System sink configuration
    #[serde(default)]
    pub sinks: crate::sink::system::SystemSinksConfig,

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
    /// Get output buffer size with fallback to default
    pub fn output_buffer_size(&self) -> usize {
        self.output_buffer_size
            .unwrap_or(DEFAULT_OUTPUT_BUFFER_SIZE)
    }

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

/// Source configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SourceConfig {
    /// Unique source ID
    pub id: String,
    /// Source type
    #[serde(rename = "type")]
    pub source_type: String,
    /// Optional TTL attached to message metadata ($META.ttl)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl: Option<JsonValue>,
    /// Broadcast output buffer size (overrides system setting)
    #[serde(default)]
    pub output_buffer_size: Option<usize>,
    /// Source-specific configuration
    #[serde(default)]
    pub config: serde_yaml::Value,
}

/// Transform configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransformConfig {
    /// Unique transform ID
    pub id: String,
    /// Input node IDs (sources or transforms)
    #[serde(default)]
    pub inputs: Vec<String>,
    /// Downstream node IDs (sinks or transforms)
    #[serde(default)]
    pub outputs: Vec<String>,
    /// Processing steps (executed sequentially)
    #[serde(default)]
    pub steps: Vec<StepConfig>,
    /// Broadcast output buffer size (overrides system setting)
    #[serde(default)]
    pub output_buffer_size: Option<usize>,
}

/// Step configuration within a transform
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StepConfig {
    /// Step type: "filter", "remap", "window"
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

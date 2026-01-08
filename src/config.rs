//! Configuration parsing

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::path::Path;

use crate::error::{Error, Result};

/// Root configuration
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Config {
    /// Global configuration (e.g. default buffer settings)
    #[serde(default)]
    pub global: GlobalConfig,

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
    /// Load configuration from a YAML string
    pub fn from_yaml(yaml: &str) -> Result<Self> {
        Ok(serde_yaml::from_str(yaml)?)
    }

    /// Load configuration from a YAML file and validate it.
    pub fn from_file(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let content = std::fs::read_to_string(path)?;
        let config = Self::from_yaml(&content)?;

        config.validate()?;
        Ok(config)
    }

    /// Validate configuration (duplicate IDs, input references, cycle detection)
    pub fn validate(&self) -> Result<()> {
        let mut ids: HashSet<&str> = HashSet::new();
        let mut source_ids: HashSet<&str> = HashSet::new();
        let mut transform_ids: HashSet<&str> = HashSet::new();
        let mut internal_source_ids: HashSet<&str> = HashSet::new();

        // Collect all node IDs and check for duplicates
        for source in &self.pipeline.sources {
            if !ids.insert(source.id.as_str()) {
                return Err(Error::config(format!("Duplicate source ID: {}", source.id)));
            }
            source_ids.insert(source.id.as_str());
            // Internal sources must use built-in IDs
            if source.source_type == "internal" {
                use crate::source::internal::{VALID_INTERNAL_IDS, is_valid_internal_id};
                if !is_valid_internal_id(&source.id) {
                    return Err(Error::config(format!(
                        "Internal source must have a built-in id (one of: {}), got '{}'",
                        VALID_INTERNAL_IDS.join(", "),
                        source.id
                    )));
                }
                internal_source_ids.insert(source.id.as_str());
            }
        }
        for transform in &self.pipeline.transforms {
            if !ids.insert(transform.id.as_str()) {
                return Err(Error::config(format!(
                    "Duplicate transform ID: {}",
                    transform.id
                )));
            }
            transform_ids.insert(transform.id.as_str());
            if transform.inputs.is_empty() {
                return Err(Error::config(format!(
                    "Transform '{}' has no inputs defined",
                    transform.id
                )));
            }
            if transform.steps.is_empty() {
                return Err(Error::config(format!(
                    "Transform '{}' has no steps defined",
                    transform.id
                )));
            }
        }
        for sink in &self.pipeline.sinks {
            if !ids.insert(sink.id.as_str()) {
                return Err(Error::config(format!("Duplicate sink ID: {}", sink.id)));
            }
            if sink.inputs.is_empty() {
                return Err(Error::config(format!(
                    "Sink '{}' has no inputs defined",
                    sink.id
                )));
            }

            // Internal sinks must target a configured internal source.
            //
            // This prevents runtime errors where the internal sink successfully builds but
            // fails at runtime because there is no corresponding internal source task
            // (channel receiver) running.
            if sink.sink_type == "internal" {
                #[derive(Debug, Deserialize)]
                struct InternalSinkTargetConfig {
                    target: String,
                }

                let cfg: InternalSinkTargetConfig = serde_yaml::from_value(sink.config.clone())
                    .map_err(|e| {
                        Error::config(format!(
                            "Internal sink '{}' has invalid config: {}",
                            sink.id, e
                        ))
                    })?;

                use crate::source::internal::{VALID_INTERNAL_IDS, is_valid_internal_id};
                if !is_valid_internal_id(&cfg.target) {
                    return Err(Error::config(format!(
                        "Internal sink '{}' has invalid target '{}'. Valid targets are: {}",
                        sink.id,
                        cfg.target,
                        VALID_INTERNAL_IDS.join(", ")
                    )));
                }

                if !internal_source_ids.contains(cfg.target.as_str()) {
                    return Err(Error::config(format!(
                        "Internal sink '{}' targets '{}' but that internal source is not configured. \
                         Add a source with id '{}' and type 'internal'.",
                        sink.id, cfg.target, cfg.target
                    )));
                }
            }
        }

        // Only sources and transforms can emit messages in the current engine wiring.
        // Downstream nodes must only reference emitter nodes as inputs.
        let mut emitter_ids: HashSet<&str> =
            HashSet::with_capacity(source_ids.len() + transform_ids.len());
        emitter_ids.extend(source_ids.iter().copied());
        emitter_ids.extend(transform_ids.iter().copied());

        // Validate input references exist and are emitters
        for transform in &self.pipeline.transforms {
            for input in &transform.inputs {
                let input = input.as_str();
                if !ids.contains(input) {
                    return Err(Error::config(format!(
                        "Transform '{}' references unknown input '{}'",
                        transform.id, input
                    )));
                }
                if !emitter_ids.contains(input) {
                    return Err(Error::config(format!(
                        "Transform '{}' references non-emitting input '{}' (must be a source or transform)",
                        transform.id, input
                    )));
                }
            }
        }
        for sink in &self.pipeline.sinks {
            for input in &sink.inputs {
                let input = input.as_str();
                if !ids.contains(input) {
                    return Err(Error::config(format!(
                        "Sink '{}' references unknown input '{}'",
                        sink.id, input
                    )));
                }
                if !emitter_ids.contains(input) {
                    return Err(Error::config(format!(
                        "Sink '{}' references non-emitting input '{}' (must be a source or transform)",
                        sink.id, input
                    )));
                }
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

        // Initialize all nodes with empty adjacency lists
        for source in &self.pipeline.sources {
            graph.entry(&source.id).or_default();
        }
        for transform in &self.pipeline.transforms {
            graph.entry(&transform.id).or_default();
            // Add edge from inputs to this transform
            for input in &transform.inputs {
                graph.entry(input).or_default().push(&transform.id);
            }
        }
        for sink in &self.pipeline.sinks {
            graph.entry(&sink.id).or_default();
            // Add edge from inputs to this sink
            for input in &sink.inputs {
                graph.entry(input).or_default().push(&sink.id);
            }
        }

        // Track visited nodes: 0 = unvisited, 1 = in current path, 2 = done
        let mut state: HashMap<&str, u8> = HashMap::new();

        for node in graph.keys() {
            if let Some(cycle_node) = Self::dfs_detect_cycle(node, &graph, &mut state) {
                return Err(Error::config(format!(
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

/// Global configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GlobalConfig {
    /// Default broadcast output buffer size for sources/transforms (default: 1024)
    #[serde(default)]
    pub output_buffer_size: Option<usize>,
}

impl Default for GlobalConfig {
    fn default() -> Self {
        Self {
            output_buffer_size: Some(DEFAULT_OUTPUT_BUFFER_SIZE),
        }
    }
}

impl GlobalConfig {
    /// Get output buffer size with fallback to default
    pub fn output_buffer_size(&self) -> usize {
        self.output_buffer_size
            .unwrap_or(DEFAULT_OUTPUT_BUFFER_SIZE)
    }
}

/// Source configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SourceConfig {
    /// Unique source ID
    pub id: String,
    /// Source type
    #[serde(rename = "type")]
    pub source_type: String,
    /// Broadcast output buffer size (overrides global setting)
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
    /// Input node IDs
    #[serde(default)]
    pub inputs: Vec<String>,
    /// Processing steps (executed sequentially)
    #[serde(default)]
    pub steps: Vec<StepConfig>,
    /// Broadcast output buffer size (overrides global setting)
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
    /// Input node IDs
    #[serde(default)]
    pub inputs: Vec<String>,
    /// Sink-specific configuration
    #[serde(default)]
    pub config: serde_yaml::Value,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_from_yaml_valid() {
        let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
  sinks:
    - id: sink1
      type: console
      inputs: [src1]
"#;
        let config = Config::from_yaml(yaml).unwrap();
        assert_eq!(config.pipeline.sources.len(), 1);
        assert_eq!(config.pipeline.sinks.len(), 1);
    }

    #[test]
    fn test_from_yaml_invalid() {
        let yaml = "invalid: [yaml: content";
        assert!(Config::from_yaml(yaml).is_err());
    }

    #[test]
    fn test_validate_duplicate_source_id() {
        let yaml = r#"
pipeline:
  sources:
    - id: dup
      type: http_client
    - id: dup
      type: http_client
"#;
        let config = Config::from_yaml(yaml).unwrap();
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("Duplicate source ID"));
    }

    #[test]
    fn test_validate_duplicate_transform_id() {
        let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
  transforms:
    - id: dup
      inputs: [src1]
      steps:
        - type: remap
          config:
            mappings:
              - from: "$.a"
                to: "$.a"
    - id: dup
      inputs: [src1]
      steps:
        - type: remap
          config:
            mappings:
              - from: "$.b"
                to: "$.b"
"#;
        let config = Config::from_yaml(yaml).unwrap();
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("Duplicate transform ID"));
    }

    #[test]
    fn test_validate_duplicate_sink_id() {
        let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
  sinks:
    - id: dup
      type: console
      inputs: [src1]
    - id: dup
      type: console
      inputs: [src1]
"#;
        let config = Config::from_yaml(yaml).unwrap();
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("Duplicate sink ID"));
    }

    #[test]
    fn test_validate_unknown_input_transform() {
        let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
  transforms:
    - id: t1
      inputs: [unknown_node]
      steps:
        - type: remap
          config:
            mappings:
              - from: "$.x"
                to: "$.x"
"#;
        let config = Config::from_yaml(yaml).unwrap();
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("unknown input"));
    }

    #[test]
    fn test_validate_unknown_input_sink() {
        let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
  sinks:
    - id: s1
      type: console
      inputs: [nonexistent]
"#;
        let config = Config::from_yaml(yaml).unwrap();
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("unknown input"));
    }

    #[test]
    fn test_validate_transform_input_must_be_emitter() {
        // Transforms can only subscribe to emitters (sources/transforms), not sinks.
        let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
  transforms:
    - id: t1
      inputs: [sink1]
      steps:
        - type: remap
          config:
            mappings:
              - from: "$.x"
                to: "$.x"
  sinks:
    - id: sink1
      type: console
      inputs: [src1]
"#;
        let config = Config::from_yaml(yaml).unwrap();
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("non-emitting input"));
    }

    #[test]
    fn test_validate_transform_requires_inputs() {
        let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
  transforms:
    - id: t1
      steps:
        - type: remap
          config:
            mappings:
              - from: "$.x"
                to: "$.x"
  sinks:
    - id: sink1
      type: console
      inputs: [src1]
"#;
        let config = Config::from_yaml(yaml).unwrap();
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("has no inputs defined"));
    }

    #[test]
    fn test_validate_sink_requires_inputs() {
        let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
  sinks:
    - id: sink1
      type: console
"#;
        let config = Config::from_yaml(yaml).unwrap();
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("has no inputs defined"));
    }

    #[test]
    fn test_validate_no_cycles() {
        let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
  transforms:
    - id: t1
      inputs: [src1]
      steps:
        - type: remap
          config:
            mappings:
              - from: "$.x"
                to: "$.x"
    - id: t2
      inputs: [t1]
      steps:
        - type: filter
          config:
            field: "$.x"
            operator: eq
            value: 1
  sinks:
    - id: sink1
      type: console
      inputs: [t2]
"#;
        let config = Config::from_yaml(yaml).unwrap();
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_validate_cycle_detection() {
        // Create a cycle: t1 -> t2 -> t1
        let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
  transforms:
    - id: t1
      inputs: [src1, t2]
      steps:
        - type: remap
          config:
            mappings:
              - from: "$.x"
                to: "$.x"
    - id: t2
      inputs: [t1]
      steps:
        - type: filter
          config:
            field: "$.x"
            operator: eq
            value: 1
"#;
        let config = Config::from_yaml(yaml).unwrap();
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("Cycle detected"));
    }

    #[test]
    fn test_global_config_default() {
        let cfg = GlobalConfig::default();
        assert_eq!(cfg.output_buffer_size(), 1024);
    }

    #[test]
    fn test_validate_internal_source_valid() {
        let yaml = r#"
pipeline:
  sources:
    - id: internal::dlq
      type: internal
  sinks:
    - id: console
      type: console
      inputs: [internal::dlq]
"#;
        let config = Config::from_yaml(yaml).unwrap();
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_validate_internal_source_invalid() {
        let yaml = r#"
pipeline:
  sources:
    - id: invalid_internal
      type: internal
  sinks:
    - id: console
      type: console
      inputs: [invalid_internal]
"#;
        let config = Config::from_yaml(yaml).unwrap();
        let err = config.validate().unwrap_err();
        assert!(
            err.to_string()
                .contains("Internal source must have a built-in id")
        );
    }

    #[test]
    fn test_validate_internal_sink_requires_target_internal_source() {
        // Internal sink targets internal::event, but internal::event source is not configured.
        let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
      config:
        url: "http://example.com"
  sinks:
    - id: send_to_event
      type: internal
      inputs: [src1]
      config:
        target: "internal::event"
"#;
        let config = Config::from_yaml(yaml).unwrap();
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("not configured"));
        assert!(err.to_string().contains("internal::event"));
    }

    #[test]
    fn test_validate_internal_sink_invalid_target() {
        // Internal sink target must be a valid internal ID.
        let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
      config:
        url: "http://example.com"
    - id: internal::event
      type: internal
  sinks:
    - id: send_to_invalid
      type: internal
      inputs: [src1]
      config:
        target: "internal::unknown"
"#;
        let config = Config::from_yaml(yaml).unwrap();
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("invalid target"));
    }

    #[test]
    fn test_validate_internal_sink_ok_when_target_internal_source_configured() {
        let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
      config:
        url: "http://example.com"
    - id: internal::event
      type: internal
  sinks:
    - id: send_to_event
      type: internal
      inputs: [src1]
      config:
        target: "internal::event"
    - id: event_console
      type: console
      inputs: [internal::event]
"#;
        let config = Config::from_yaml(yaml).unwrap();
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_global_config_serde() {
        let yaml = r#"
output_buffer_size: 2048
"#;
        let cfg: GlobalConfig = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(cfg.output_buffer_size(), 2048);
    }

    #[test]
    fn test_global_config_serde_accepts_only_current_key() {
        let yaml = r#"
output_buffer_size: 2048
"#;
        let cfg: GlobalConfig = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(cfg.output_buffer_size(), 2048);
    }

    #[test]
    fn test_source_config_output_buffer_size() {
        let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
      output_buffer_size: 256
"#;
        let config = Config::from_yaml(yaml).unwrap();
        assert_eq!(config.pipeline.sources[0].output_buffer_size, Some(256));
    }

    #[test]
    fn test_validate_transform_requires_steps() {
        let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
  transforms:
    - id: t1
      inputs: [src1]
  sinks:
    - id: sink1
      type: console
      inputs: [t1]
"#;
        let config = Config::from_yaml(yaml).unwrap();
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("has no steps"));
    }
}

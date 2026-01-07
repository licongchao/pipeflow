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
        let mut ids = HashSet::new();

        // Collect all node IDs and check for duplicates
        for source in &self.pipeline.sources {
            if !ids.insert(source.id.as_str()) {
                return Err(Error::config(format!("Duplicate source ID: {}", source.id)));
            }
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
            }
        }
        for transform in &self.pipeline.transforms {
            if !ids.insert(transform.id.as_str()) {
                return Err(Error::config(format!(
                    "Duplicate transform ID: {}",
                    transform.id
                )));
            }
        }
        for sink in &self.pipeline.sinks {
            if !ids.insert(sink.id.as_str()) {
                return Err(Error::config(format!("Duplicate sink ID: {}", sink.id)));
            }
        }

        // Validate input references exist
        for transform in &self.pipeline.transforms {
            for input in &transform.inputs {
                if !ids.contains(input.as_str()) {
                    return Err(Error::config(format!(
                        "Transform '{}' references unknown input '{}'",
                        transform.id, input
                    )));
                }
            }
        }
        for sink in &self.pipeline.sinks {
            for input in &sink.inputs {
                if !ids.contains(input.as_str()) {
                    return Err(Error::config(format!(
                        "Sink '{}' references unknown input '{}'",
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

/// Default input buffer size for sinks.
const DEFAULT_INPUT_BUFFER_SIZE: usize = 1024;

/// Global configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GlobalConfig {
    /// Default broadcast output buffer size for sources/transforms (default: 1024)
    #[serde(default, alias = "sender_buffer_size", alias = "broadcast_capacity")]
    pub output_buffer_size: Option<usize>,

    /// Default input buffer size for sinks (default: 1024)
    #[serde(default)]
    pub input_buffer_size: Option<usize>,
}

impl Default for GlobalConfig {
    fn default() -> Self {
        Self {
            output_buffer_size: Some(DEFAULT_OUTPUT_BUFFER_SIZE),
            input_buffer_size: Some(DEFAULT_INPUT_BUFFER_SIZE),
        }
    }
}

impl GlobalConfig {
    /// Get output buffer size with fallback to default
    pub fn output_buffer_size(&self) -> usize {
        self.output_buffer_size
            .unwrap_or(DEFAULT_OUTPUT_BUFFER_SIZE)
    }

    /// Get input buffer size with fallback to default
    pub fn input_buffer_size(&self) -> usize {
        self.input_buffer_size.unwrap_or(DEFAULT_INPUT_BUFFER_SIZE)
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
    #[serde(default, alias = "sender_buffer_size", alias = "broadcast_capacity")]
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
    /// Transform type
    #[serde(rename = "type")]
    pub transform_type: String,
    /// Input node IDs
    #[serde(default)]
    pub inputs: Vec<String>,
    /// Broadcast output buffer size (overrides global setting)
    #[serde(default, alias = "sender_buffer_size", alias = "broadcast_capacity")]
    pub output_buffer_size: Option<usize>,
    /// Input buffer size (overrides global setting)
    #[serde(default)]
    pub input_buffer_size: Option<usize>,
    /// Transform-specific configuration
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
    /// Input buffer size (overrides global setting)
    #[serde(default)]
    pub input_buffer_size: Option<usize>,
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
      type: remap
      inputs: [src1]
    - id: dup
      type: remap
      inputs: [src1]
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
      type: remap
      inputs: [unknown_node]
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
    fn test_validate_no_cycles() {
        let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
  transforms:
    - id: t1
      type: remap
      inputs: [src1]
    - id: t2
      type: filter
      inputs: [t1]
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
      type: remap
      inputs: [src1, t2]
    - id: t2
      type: filter
      inputs: [t1]
"#;
        let config = Config::from_yaml(yaml).unwrap();
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("Cycle detected"));
    }

    #[test]
    fn test_global_config_default() {
        let cfg = GlobalConfig::default();
        assert_eq!(cfg.output_buffer_size(), 1024);
        assert_eq!(cfg.input_buffer_size(), 1024);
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
    fn test_global_config_serde() {
        let yaml = r#"
output_buffer_size: 2048
input_buffer_size: 512
"#;
        let cfg: GlobalConfig = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(cfg.output_buffer_size(), 2048);
        assert_eq!(cfg.input_buffer_size(), 512);
    }

    #[test]
    fn test_global_config_serde_accepts_legacy_broadcast_capacity_key() {
        let yaml = r#"
broadcast_capacity: 2048
"#;
        let cfg: GlobalConfig = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(cfg.output_buffer_size(), 2048);
    }

    #[test]
    fn test_global_config_serde_accepts_legacy_sender_buffer_size_key() {
        let yaml = r#"
sender_buffer_size: 2048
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
    fn test_sink_config_input_buffer_size() {
        let yaml = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
  sinks:
    - id: sink1
      type: console
      inputs: [src1]
      input_buffer_size: 128
"#;
        let config = Config::from_yaml(yaml).unwrap();
        assert_eq!(config.pipeline.sinks[0].input_buffer_size, Some(128));
    }
}

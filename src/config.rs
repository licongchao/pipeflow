//! Configuration parsing

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::path::Path;
use walkdir::WalkDir;

use crate::error::{Error, Result};

/// Root configuration
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Config {
    /// Global configuration (e.g. default buffer settings)
    #[serde(default)]
    pub global: GlobalConfig,
    /// Path to a directory containing additional pipeline configuration files
    pub pipelines_path: Option<String>,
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

    /// Validate path string for security (prevent directory traversal)
    fn validate_path_safety(path: &str) -> Result<()> {
        // Check for absolute paths
        if path.starts_with('/') || path.starts_with('\\') {
            return Err(Error::config(format!(
                "Absolute paths not allowed in pipelines_path: '{}'",
                path
            )));
        }

        // Check for parent directory references
        if path.contains("..") {
            return Err(Error::config(format!(
                "Parent directory references (..) not allowed in pipelines_path: '{}'",
                path
            )));
        }

        // Check for Windows-style drive letters (e.g., C:)
        if path.len() >= 2 && path.chars().nth(1) == Some(':') {
            return Err(Error::config(format!(
                "Absolute paths not allowed in pipelines_path: '{}'",
                path
            )));
        }

        Ok(())
    }

    /// Load configuration from a file, including referenced pipelines
    pub fn from_file(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let content = std::fs::read_to_string(path)?;
        let mut config = Self::from_yaml(&content)?;

        // If pipelines_path is set, load and merge configurations from that directory
        if let Some(ref pipelines_dir) = config.pipelines_path {
            // Security: Validate pipelines_path to prevent directory traversal attacks
            Self::validate_path_safety(pipelines_dir)?;

            let base_dir = path.parent().unwrap_or_else(|| Path::new("."));
            let full_dir = base_dir.join(pipelines_dir);

            // Security: Ensure resolved path is still under base_dir (canonicalize to resolve symlinks)
            if let (Ok(canonical_base), Ok(canonical_full)) =
                (base_dir.canonicalize(), full_dir.canonicalize())
                && !canonical_full.starts_with(&canonical_base)
            {
                return Err(Error::config(format!(
                    "pipelines_path '{}' escapes base directory",
                    pipelines_dir
                )));
            }

            if full_dir.exists() && full_dir.is_dir() {
                for entry in WalkDir::new(full_dir).min_depth(1).max_depth(1) {
                    let entry = entry?;
                    let path = entry.path();
                    let is_yaml = path
                        .extension()
                        .is_some_and(|ext| ext == "yaml" || ext == "yml");
                    if path.is_file() && is_yaml {
                        let sub_config = Self::from_file(path)?;
                        config.merge(sub_config)?;
                    }
                }
            }
        }

        config.validate()?;
        Ok(config)
    }

    /// Load and merge multiple configuration files
    pub fn from_files(paths: &[impl AsRef<Path>]) -> Result<Self> {
        let mut config = Config::default();
        for path in paths {
            let other = Config::from_file(path)?;
            config.merge(other)?;
        }

        config.validate()?;
        Ok(config)
    }

    /// Merge another configuration into this one
    pub fn merge(&mut self, other: Config) -> Result<()> {
        // Use latest channel/dead_letter config if not default
        // Logic: if 'other' has non-default values, we might want to take them.
        // For simplicity in this iteration, we keep the overwrite behavior but could improve it.
        // However, the user request specifically focused on the pipeline section merging.

        // We only overwrite global settings if they are not default in 'other'
        // But since we can't easily check 'is_default', we stick to current behavior
        // or just focus on pipeline merging.
        // Let's assume the "Main" config holds the global settings.

        // Merge pipeline sections
        self.pipeline.sources.extend(other.pipeline.sources);
        self.pipeline.transforms.extend(other.pipeline.transforms);
        self.pipeline.sinks.extend(other.pipeline.sinks);

        Ok(())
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

/// Global configuration
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct GlobalConfig {
    /// Default buffer configuration for all nodes
    #[serde(default)]
    pub buffer: BufferConfig,
}

/// Buffer strategy
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BufferStrategy {
    /// Block sender until space available
    #[default]
    Block,
    /// Drop oldest messages to make room
    Drop,
    /// Offload to disk (not fully implemented)
    Disk,
}

/// Buffer configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BufferConfig {
    /// Buffer size (capacity)
    pub size: Option<usize>,
    /// Buffer strategy
    pub strategy: Option<BufferStrategy>,
}

impl Default for BufferConfig {
    fn default() -> Self {
        Self {
            size: Some(1024),
            strategy: Some(BufferStrategy::Block),
        }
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
    /// Buffer configuration (optional override)
    pub buffer: Option<BufferConfig>,
    /// Source-specific configuration
    #[serde(default)]
    pub config: HashMap<String, serde_yaml::Value>,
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
    /// Buffer configuration (optional override)
    pub buffer: Option<BufferConfig>,
    /// Transform-specific configuration
    #[serde(default)]
    pub config: HashMap<String, serde_yaml::Value>,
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
    /// Buffer configuration (optional override)
    pub buffer: Option<BufferConfig>,
    /// Sink-specific configuration
    #[serde(default)]
    pub config: HashMap<String, serde_yaml::Value>,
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
    fn test_validate_path_safety_absolute() {
        let err = Config::validate_path_safety("/etc/passwd").unwrap_err();
        assert!(err.to_string().contains("Absolute paths not allowed"));
    }

    #[test]
    fn test_validate_path_safety_parent_ref() {
        let err = Config::validate_path_safety("../secret").unwrap_err();
        assert!(err.to_string().contains("Parent directory references"));
    }

    #[test]
    fn test_validate_path_safety_windows_drive() {
        let err = Config::validate_path_safety("C:\\Windows").unwrap_err();
        assert!(err.to_string().contains("Absolute paths not allowed"));
    }

    #[test]
    fn test_validate_path_safety_valid() {
        assert!(Config::validate_path_safety("pipelines").is_ok());
        assert!(Config::validate_path_safety("conf.d/extra").is_ok());
    }

    #[test]
    fn test_merge_configs() {
        let yaml1 = r#"
pipeline:
  sources:
    - id: src1
      type: http_client
"#;
        let yaml2 = r#"
pipeline:
  sources:
    - id: src2
      type: http_client
  sinks:
    - id: sink1
      type: console
      inputs: [src1, src2]
"#;
        let mut config1 = Config::from_yaml(yaml1).unwrap();
        let config2 = Config::from_yaml(yaml2).unwrap();
        config1.merge(config2).unwrap();

        assert_eq!(config1.pipeline.sources.len(), 2);
        assert_eq!(config1.pipeline.sinks.len(), 1);
    }

    #[test]
    fn test_buffer_config_default() {
        let cfg = BufferConfig::default();
        assert_eq!(cfg.size, Some(1024));
        assert_eq!(cfg.strategy, Some(BufferStrategy::Block));
    }

    #[test]
    fn test_buffer_strategy_serde() {
        let yaml = r#"strategy: drop"#;
        let cfg: BufferConfig = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(cfg.strategy, Some(BufferStrategy::Drop));
    }
}

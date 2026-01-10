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

    /// Load configuration from a YAML file or directory of YAML files and validate it.
    ///
    /// If `path` is a directory, all `*.yaml` and `*.yml` files in it satisfy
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
                return Err(Error::config(format!(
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
        // Merge global config (override)
        if other.global.output_buffer_size.is_some() {
            self.global.output_buffer_size = other.global.output_buffer_size;
        }

        // Merge pipeline config
        self.pipeline.sources.extend(other.pipeline.sources);
        self.pipeline.transforms.extend(other.pipeline.transforms);
        self.pipeline.sinks.extend(other.pipeline.sinks);
    }

    /// Normalize configuration:
    /// - Resolve 'outputs' (push) to 'inputs' (pull)
    /// - Auto-create missing internal sources referenced in inputs
    /// - Default internal sinks with no target to console/jsonl
    pub fn normalize(&mut self) -> Result<()> {
        // 0. Resolve 'outputs' fields to 'inputs'
        // Collect outputs from sources and transforms into a map: target -> [emitter_ids]
        let mut extra_inputs: HashMap<String, Vec<String>> = HashMap::new();

        let collect_outputs =
            |outputs: &[String], emitter_id: &str, map: &mut HashMap<String, Vec<String>>| {
                for target in outputs {
                    map.entry(target.clone())
                        .or_default()
                        .push(emitter_id.to_string());
                }
            };

        for source in &self.pipeline.sources {
            collect_outputs(&source.outputs, &source.id, &mut extra_inputs);
        }
        for transform in &self.pipeline.transforms {
            collect_outputs(&transform.outputs, &transform.id, &mut extra_inputs);
        }

        // Apply extra inputs to transforms and sinks, then deduplicate
        let apply_extra_inputs =
            |inputs: &mut Vec<String>, id: &str, map: &mut HashMap<String, Vec<String>>| {
                if let Some(extras) = map.remove(id) {
                    inputs.extend(extras);
                }
                inputs.sort();
                inputs.dedup();
            };

        for transform in &mut self.pipeline.transforms {
            apply_extra_inputs(&mut transform.inputs, &transform.id, &mut extra_inputs);
        }
        for sink in &mut self.pipeline.sinks {
            apply_extra_inputs(&mut sink.inputs, &sink.id, &mut extra_inputs);
        }

        // If extra_inputs is not empty, it means some outputs target non-existent nodes
        // (Note: sources can't be targets of outputs in this version)
        if !extra_inputs.is_empty() {
            let mut unknown_targets: Vec<_> = extra_inputs.keys().collect();
            unknown_targets.sort();
            return Err(Error::config(format!(
                "Configuration error: 'outputs' references unknown targets: {:?}",
                unknown_targets
            )));
        }

        let mut existing_source_ids: HashSet<String> =
            self.pipeline.sources.iter().map(|s| s.id.clone()).collect();

        // 1. Identify referenced internal sources that are missing
        let mut missing_internal_sources = HashSet::new();

        let mut check_input = |input: &str| {
            if input.starts_with("internal::") && !existing_source_ids.contains(input) {
                missing_internal_sources.insert(input.to_string());
            }
        };

        for transform in &self.pipeline.transforms {
            for input in &transform.inputs {
                check_input(input);
            }
        }
        for sink in &self.pipeline.sinks {
            for input in &sink.inputs {
                check_input(input);
            }
        }

        // 2. Add missing internal sources
        for id in missing_internal_sources {
            // Validate it's a known internal ID type
            use crate::source::internal::{VALID_INTERNAL_IDS, is_valid_internal_id};
            if !is_valid_internal_id(&id) {
                return Err(Error::config(format!(
                    "Auto-creation failed: '{}' is not a valid internal source ID. Valid IDs: {}",
                    id,
                    VALID_INTERNAL_IDS.join(", ")
                )));
            }

            tracing::info!("Auto-creating implicit internal source: {}", id);
            self.pipeline.sources.push(SourceConfig {
                id: id.clone(),
                source_type: "internal".to_string(),
                outputs: vec![],
                output_buffer_size: None,
                config: serde_yaml::Value::Null,
            });
            existing_source_ids.insert(id);
        }

        // 3. Fix internal sinks with no target -> console json
        for sink in &mut self.pipeline.sinks {
            if sink.sink_type == "internal" {
                let has_target = sink.config.get("target").is_some();
                if !has_target {
                    tracing::info!(
                        "Sink '{}' is type 'internal' but has no target. Defaulting to Console JSON.",
                        sink.id
                    );
                    sink.sink_type = "console".to_string();
                    sink.config = serde_yaml::from_str("format: json")
                        .expect("hardcoded 'format: json' is always valid YAML");
                }
            }
        }

        Ok(())
    }

    /// Return all input edges in the pipeline (input/emitter -> consumer).
    ///
    /// This only includes edges implied by `inputs` on transforms and sinks.
    /// Sources are emitters only and never consumers in the current model.
    pub fn input_edges(&self) -> Vec<(&str, &str)> {
        let mut edges = Vec::new();

        for transform in &self.pipeline.transforms {
            for input in &transform.inputs {
                edges.push((input.as_str(), transform.id.as_str()));
            }
        }

        for sink in &self.pipeline.sinks {
            for input in &sink.inputs {
                edges.push((input.as_str(), sink.id.as_str()));
            }
        }

        edges
    }

    /// Validate configuration (duplicate IDs, input references, cycle detection, unused nodes)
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
                let target = sink.internal_target()?.ok_or_else(|| {
                    Error::config(format!("Internal sink '{}' is missing target", sink.id))
                })?;

                use crate::source::internal::{VALID_INTERNAL_IDS, is_valid_internal_id};
                if !is_valid_internal_id(&target) {
                    return Err(Error::config(format!(
                        "Internal sink '{}' has invalid target '{}'. Valid targets are: {}",
                        sink.id,
                        target,
                        VALID_INTERNAL_IDS.join(", ")
                    )));
                }

                if !internal_source_ids.contains(target.as_str()) {
                    return Err(Error::config(format!(
                        "Internal sink '{}' targets '{}' but that internal source is not configured. \
                         Add a source with id '{}' and type 'internal'.",
                        sink.id, target, target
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

        // Track used emitters to detect orphans
        let mut used_emitter_ids: HashSet<&str> = HashSet::new();

        // Validate input references exist and are emitters
        for transform in &self.pipeline.transforms {
            for input_str in &transform.inputs {
                let input = input_str.as_str();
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
                used_emitter_ids.insert(input);
            }
        }
        for sink in &self.pipeline.sinks {
            for input_str in &sink.inputs {
                let input = input_str.as_str();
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
                used_emitter_ids.insert(input);
            }
        }

        // Check for unused sources
        for source in &self.pipeline.sources {
            if !used_emitter_ids.contains(source.id.as_str()) {
                return Err(Error::config(format!(
                    "Source '{}' is not used by any transform or sink",
                    source.id
                )));
            }
        }

        // Check for unused transforms
        for transform in &self.pipeline.transforms {
            if !used_emitter_ids.contains(transform.id.as_str()) {
                return Err(Error::config(format!(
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

        // Add edges from inputs to their consumers.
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
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct GlobalConfig {
    /// Default broadcast output buffer size for sources/transforms (default: 1024)
    ///
    /// The default value is `None` so directory-based config merging can distinguish between:
    /// - "not specified in this file" (None) vs
    /// - "explicitly set" (Some(...))
    ///
    /// The effective default is still applied by `output_buffer_size()`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_buffer_size: Option<usize>,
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
    /// Downstream node IDs (alternative to defining inputs on consumers)
    #[serde(default)]
    pub outputs: Vec<String>,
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
    /// Downstream node IDs (alternative to defining inputs on consumers)
    #[serde(default)]
    pub outputs: Vec<String>,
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

impl SinkConfig {
    /// Parse the target internal source ID for an internal sink.
    ///
    /// Returns:
    /// - `Ok(None)` if this sink is not of type `internal`
    /// - `Ok(Some(target))` if this is an internal sink with a valid `target` field
    pub fn internal_target(&self) -> Result<Option<String>> {
        if self.sink_type != "internal" {
            return Ok(None);
        }

        let cfg: crate::sink::internal::InternalSinkConfig =
            serde_yaml::from_value(self.config.clone()).map_err(|e| {
                Error::config(format!(
                    "Internal sink '{}' has invalid config: {}",
                    self.id, e
                ))
            })?;

        Ok(Some(cfg.target))
    }
}

#[cfg(test)]
mod tests;

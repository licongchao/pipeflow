//! Split step for 1→N message transformations
//!
//! Converts one message into multiple messages. Supports two modes:
//!
//! 1. **Array iteration**: Iterate over an array field, producing one message per element
//! 2. **Static outputs**: Define N output templates, producing exactly N messages
//!
//! # Array Iteration Mode
//!
//! ```yaml
//! - type: split
//!   config:
//!     source: "$.data"              # Array to iterate
//!     fields:                       # Fields to extract per element
//!       name: "$.name"              # Relative to array element
//!       symbol: "$.symbol"
//!       timestamp: "$$.metadata.timestamp"  # $$ = root document
//! ```
//!
//! # Static Outputs Mode
//!
//! ```yaml
//! - type: split
//!   config:
//!     outputs:
//!       - name: "metric_a"
//!         value: "$.data.metric_a"
//!       - name: "metric_b"
//!         value: "$.data.metric_b"
//! ```yaml
//! - type: split
//!   config:
//!     defaults:               # Optional: Common fields for all outputs
//!       source: "coingecko"
//!       timestamp: "$.timestamp"
//!     outputs:
//!       - name: "metric_a"
//!         value: "$.data.metric_a"
//!       - name: "metric_b"
//!         value: "$.data.metric_b"
//!         source: "overridden" # Override default
//! ```

use std::collections::HashMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::common::message::Message;
use crate::error::{Error, Result};
use crate::transform::json_path::CompiledPath;
use crate::transform::step::MultiStep;
use crate::transform::value::ValueSource;

/// Split step configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SplitStepConfig {
    // Mode 1: Array iteration
    /// JSONPath to array field to iterate over
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    /// Field mappings for each array element (relative paths)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fields: Option<HashMap<String, SplitFieldValue>>,

    // Mode 2: Static outputs
    /// Default fields to apply to all outputs (merged with overrides)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub defaults: Option<HashMap<String, SplitFieldValue>>,

    /// List of static output definitions
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outputs: Option<Vec<HashMap<String, SplitFieldValue>>>,
}

/// Value source for split field mappings
///
/// Supports static values, JSONPath (relative or root), and variables.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum SplitFieldValue {
    /// Numeric value
    Number(serde_json::Number),
    /// Boolean value
    Bool(bool),
    /// String value (static, JSONPath, root path, or variable)
    String(String),
    /// Complex JSON value
    Json(Value),
}

/// Resolved value source that can be relative to element or root
#[derive(Debug, Clone)]
pub enum SplitValueSource {
    /// Resolve relative to current array element ($.field)
    Relative(ValueSource),
    /// Resolve relative to root document ($$.field)
    Root(ValueSource),
    /// Static value (no resolution needed)
    Static(Value),
}

impl SplitValueSource {
    /// Compile a SplitFieldValue into a SplitValueSource
    ///
    /// In array iteration mode (`allow_relative=true`):
    /// - `$$.path` → Root (resolves against original message)
    /// - `$.path` → Relative (resolves against current array element)
    /// - `$VAR` → Root variable
    /// - Other → Static value
    ///
    /// In static outputs mode (`allow_relative=false`):
    /// - All paths resolve against the original message
    fn compile(value: &SplitFieldValue, allow_relative: bool) -> Result<Self> {
        match value {
            SplitFieldValue::Number(n) => Ok(Self::Static(Value::Number(n.clone()))),
            SplitFieldValue::Bool(b) => Ok(Self::Static(Value::Bool(*b))),
            SplitFieldValue::Json(v) => Ok(Self::Static(v.clone())),
            SplitFieldValue::String(s) => {
                let s = s.trim();

                // Check for root document prefix ($$.path)
                if allow_relative && s.starts_with("$$.") {
                    // Convert $$.path to $.path for ValueSource compilation
                    let root_path = format!("${}", &s[2..]);
                    let source = ValueSource::compile(Some(&root_path), None)?;
                    return Ok(Self::Root(source));
                }

                // Check for JSONPath or variable
                if s.starts_with('$') {
                    let source = ValueSource::compile(Some(s), None)?;
                    if allow_relative {
                        // In array iteration mode, $.path is relative to element
                        return Ok(Self::Relative(source));
                    } else {
                        // In static outputs mode, all paths are root-relative
                        return Ok(Self::Root(source));
                    }
                }

                // Check for template syntax
                if s.contains("{{") {
                    let source = ValueSource::compile(Some(s), None)?;
                    if allow_relative {
                        return Ok(Self::Relative(source));
                    } else {
                        return Ok(Self::Root(source));
                    }
                }

                // Static string value
                Ok(Self::Static(Value::String(s.to_string())))
            }
        }
    }

    /// Resolve the value given the element context and root message
    fn resolve(&self, element: &Value, root_msg: &Message) -> Value {
        match self {
            Self::Static(v) => v.clone(),
            Self::Root(source) => source.resolve(root_msg),
            Self::Relative(source) => {
                // Create a temporary message with element as payload
                // to reuse ValueSource resolution logic
                let temp_msg = Message {
                    meta: root_msg.meta.clone(),
                    payload: element.clone(),
                };
                source.resolve(&temp_msg)
            }
        }
    }

    /// Returns true if null values from this source should be skipped
    fn should_skip_null(&self) -> bool {
        match self {
            Self::Static(_) => false,
            Self::Root(source) | Self::Relative(source) => source.should_skip_null(),
        }
    }
}

/// Compiled field mappings for an output
#[derive(Debug)]
pub struct CompiledFields {
    /// List of (target_path, value_source) mappings
    pub mappings: Vec<(CompiledPath, SplitValueSource)>,
}

impl CompiledFields {
    /// Compile a HashMap of field definitions into CompiledFields
    fn compile(fields: &HashMap<String, SplitFieldValue>, allow_relative: bool) -> Result<Self> {
        let mut mappings = Vec::with_capacity(fields.len());

        for (key, value) in fields {
            // Target path is always $.key format
            let target_path = if key.starts_with('$') {
                CompiledPath::compile(key)?
            } else {
                CompiledPath::compile(&format!("$.{}", key))?
            };

            let source = SplitValueSource::compile(value, allow_relative)?;
            mappings.push((target_path, source));
        }

        Ok(Self { mappings })
    }

    /// Build a payload object from the compiled mappings
    fn build_payload(&self, element: &Value, root_msg: &Message) -> Value {
        let mut payload = Value::Object(serde_json::Map::new());

        for (target_path, source) in &self.mappings {
            let value = source.resolve(element, root_msg);

            // Skip null values from missing JSONPath extractions
            if value.is_null() && source.should_skip_null() {
                continue;
            }

            target_path.set(&mut payload, value);
        }

        payload
    }
}

/// Compiled split mode
#[derive(Debug)]
pub enum CompiledSplitMode {
    /// Iterate over array, produce one message per element
    ArrayIteration {
        /// Path to the array field
        source: CompiledPath,
        /// Field mappings for each element
        fields: CompiledFields,
    },
    /// Static output definitions
    StaticOutputs {
        /// List of output field mappings
        outputs: Vec<CompiledFields>,
    },
}

/// Split step that converts one message into multiple messages
pub struct SplitStep {
    mode: CompiledSplitMode,
}

impl SplitStep {
    /// Create a new split step from configuration
    pub fn new(config: SplitStepConfig) -> Result<Self> {
        let mode = match (&config.source, &config.fields, &config.outputs) {
            // Mode 1: Array iteration (source + fields, with optional defaults)
            (Some(source), Some(fields), None) => {
                let source_path = CompiledPath::compile(source)?;

                // Merge defaults with fields if present
                let final_fields = if let Some(defaults) = &config.defaults {
                    let mut merged = defaults.clone();
                    for (k, v) in fields {
                        merged.insert(k.clone(), v.clone());
                    }
                    merged
                } else {
                    fields.clone()
                };

                let compiled_fields = CompiledFields::compile(&final_fields, true)?;
                CompiledSplitMode::ArrayIteration {
                    source: source_path,
                    fields: compiled_fields,
                }
            }

            // Mode 2: Static outputs (with optional defaults)
            (None, None, Some(outputs)) => {
                if outputs.is_empty() {
                    return Err(Error::config(
                        "Split step requires at least one output definition",
                    ));
                }

                // Prepare defaults if present
                let defaults = config.defaults.as_ref();

                let compiled = outputs
                    .iter()
                    .map(|o| {
                        // If defaults exist, merge them.
                        // Output-specific fields override defaults.
                        let final_fields = if let Some(defs) = defaults {
                            let mut merged = defs.clone();
                            for (k, v) in o {
                                merged.insert(k.clone(), v.clone());
                            }
                            merged
                        } else {
                            o.clone()
                        };

                        CompiledFields::compile(&final_fields, false)
                    })
                    .collect::<Result<Vec<_>>>()?;
                CompiledSplitMode::StaticOutputs { outputs: compiled }
            }

            // Invalid combinations
            (Some(_), None, None) => {
                return Err(Error::config(
                    "Split step with 'source' requires 'fields' mapping",
                ));
            }
            (None, Some(_), None) => {
                return Err(Error::config(
                    "Split step with 'fields' requires 'source' array path",
                ));
            }
            (Some(_), _, Some(_)) | (_, Some(_), Some(_)) => {
                return Err(Error::config(
                    "Split step cannot mix (source + fields) with outputs",
                ));
            }
            (None, None, None) => {
                return Err(Error::config(
                    "Split step requires either (source + fields) or outputs",
                ));
            }
        };

        Ok(Self { mode })
    }
}

impl MultiStep for SplitStep {
    fn step_type(&self) -> &'static str {
        "split"
    }

    fn process(&self, msg: Message) -> Result<Vec<Message>> {
        match &self.mode {
            CompiledSplitMode::ArrayIteration { source, fields } => {
                let Some(array_value) = source.extract(&msg.payload) else {
                    // Source path not found, emit nothing
                    tracing::debug!(
                        source = %source,
                        "Split source path not found, skipping"
                    );
                    return Ok(vec![]);
                };

                let Some(arr) = array_value.as_array() else {
                    return Err(Error::transform(format!(
                        "Split source '{}' is not an array",
                        source
                    )));
                };

                let mut results = Vec::with_capacity(arr.len());
                for element in arr {
                    let payload = fields.build_payload(element, &msg);
                    let derived = msg.derive(&msg.meta.source_node, payload);
                    results.push(derived);
                }

                tracing::debug!(
                    output_count = results.len(),
                    "Split array iteration produced messages"
                );

                Ok(results)
            }

            CompiledSplitMode::StaticOutputs { outputs } => {
                let mut results = Vec::with_capacity(outputs.len());
                for output in outputs {
                    let payload = output.build_payload(&msg.payload, &msg);
                    let derived = msg.derive(&msg.meta.source_node, payload);
                    results.push(derived);
                }

                tracing::debug!(
                    output_count = results.len(),
                    "Split static outputs produced messages"
                );

                Ok(results)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn make_msg(payload: Value) -> Message {
        Message::new("test_source", payload)
    }

    // ========== Array Iteration Mode Tests ==========

    #[test]
    fn test_split_array_simple() {
        let config = SplitStepConfig {
            source: Some("$.items".into()),
            fields: Some(
                [
                    ("name".into(), SplitFieldValue::String("$.name".into())),
                    ("id".into(), SplitFieldValue::String("$.id".into())),
                ]
                .into_iter()
                .collect(),
            ),
            outputs: None,
            defaults: None,
        };

        let step = SplitStep::new(config).unwrap();
        let msg = make_msg(json!({
            "items": [
                {"id": 1, "name": "Alice"},
                {"id": 2, "name": "Bob"}
            ]
        }));

        let results = step.process(msg).unwrap();

        assert_eq!(results.len(), 2);
        assert_eq!(results[0].payload["name"], "Alice");
        assert_eq!(results[0].payload["id"], 1);
        assert_eq!(results[1].payload["name"], "Bob");
        assert_eq!(results[1].payload["id"], 2);
    }

    #[test]
    fn test_split_array_nested_path() {
        let config = SplitStepConfig {
            source: Some("$.data".into()),
            fields: Some(
                [
                    ("symbol".into(), SplitFieldValue::String("$.symbol".into())),
                    (
                        "price".into(),
                        SplitFieldValue::String("$.quotes.USD.price".into()),
                    ),
                ]
                .into_iter()
                .collect(),
            ),
            outputs: None,
            defaults: None,
        };

        let step = SplitStep::new(config).unwrap();
        let msg = make_msg(json!({
            "data": [
                {"symbol": "BTC", "quotes": {"USD": {"price": 95472}}},
                {"symbol": "ETH", "quotes": {"USD": {"price": 3303.26}}}
            ]
        }));

        let results = step.process(msg).unwrap();

        assert_eq!(results.len(), 2);
        assert_eq!(results[0].payload["symbol"], "BTC");
        assert_eq!(results[0].payload["price"], 95472);
        assert_eq!(results[1].payload["symbol"], "ETH");
        assert_eq!(results[1].payload["price"], 3303.26);
    }

    #[test]
    fn test_split_array_with_root_access() {
        let config = SplitStepConfig {
            source: Some("$.items".into()),
            fields: Some(
                [
                    ("name".into(), SplitFieldValue::String("$.name".into())),
                    (
                        "timestamp".into(),
                        SplitFieldValue::String("$$.metadata.timestamp".into()),
                    ),
                ]
                .into_iter()
                .collect(),
            ),
            outputs: None,
            defaults: None,
        };

        let step = SplitStep::new(config).unwrap();
        let msg = make_msg(json!({
            "metadata": {"timestamp": 1768534160},
            "items": [
                {"name": "Item1"},
                {"name": "Item2"}
            ]
        }));

        let results = step.process(msg).unwrap();

        assert_eq!(results.len(), 2);
        assert_eq!(results[0].payload["name"], "Item1");
        assert_eq!(results[0].payload["timestamp"], 1768534160);
        assert_eq!(results[1].payload["name"], "Item2");
        assert_eq!(results[1].payload["timestamp"], 1768534160);
    }

    #[test]
    fn test_split_array_with_static_value() {
        let config = SplitStepConfig {
            source: Some("$.items".into()),
            fields: Some(
                [
                    ("name".into(), SplitFieldValue::String("$.name".into())),
                    (
                        "source".into(),
                        SplitFieldValue::String("coinmarketcap".into()),
                    ),
                ]
                .into_iter()
                .collect(),
            ),
            outputs: None,
            defaults: None,
        };

        let step = SplitStep::new(config).unwrap();
        let msg = make_msg(json!({
            "items": [{"name": "BTC"}, {"name": "ETH"}]
        }));

        let results = step.process(msg).unwrap();

        assert_eq!(results.len(), 2);
        assert_eq!(results[0].payload["source"], "coinmarketcap");
        assert_eq!(results[1].payload["source"], "coinmarketcap");
    }

    #[test]
    fn test_split_empty_array() {
        let config = SplitStepConfig {
            source: Some("$.items".into()),
            fields: Some([("name".into(), SplitFieldValue::String("$.name".into()))].into()),
            outputs: None,
            defaults: None,
        };

        let step = SplitStep::new(config).unwrap();
        let msg = make_msg(json!({"items": []}));

        let results = step.process(msg).unwrap();
        assert!(results.is_empty());
    }

    #[test]
    fn test_split_source_not_found() {
        let config = SplitStepConfig {
            source: Some("$.missing".into()),
            fields: Some([("name".into(), SplitFieldValue::String("$.name".into()))].into()),
            outputs: None,
            defaults: None,
        };

        let step = SplitStep::new(config).unwrap();
        let msg = make_msg(json!({"other": "data"}));

        let results = step.process(msg).unwrap();
        assert!(results.is_empty());
    }

    #[test]
    fn test_split_source_not_array() {
        let config = SplitStepConfig {
            source: Some("$.data".into()),
            fields: Some([("name".into(), SplitFieldValue::String("$.name".into()))].into()),
            outputs: None,
            defaults: None,
        };

        let step = SplitStep::new(config).unwrap();
        let msg = make_msg(json!({"data": "not_an_array"}));

        let result = step.process(msg);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("not an array"));
    }

    // ========== Static Outputs Mode Tests ==========

    #[test]
    fn test_split_static_outputs() {
        let config = SplitStepConfig {
            source: None,
            fields: None,
            defaults: None,
            outputs: Some(vec![
                [
                    ("name".into(), SplitFieldValue::String("metric_a".into())),
                    (
                        "value".into(),
                        SplitFieldValue::String("$.data.metric_a".into()),
                    ),
                ]
                .into_iter()
                .collect(),
                [
                    ("name".into(), SplitFieldValue::String("metric_b".into())),
                    (
                        "value".into(),
                        SplitFieldValue::String("$.data.metric_b".into()),
                    ),
                ]
                .into_iter()
                .collect(),
            ]),
        };

        let step = SplitStep::new(config).unwrap();
        let msg = make_msg(json!({
            "data": {"metric_a": 100, "metric_b": 200}
        }));

        let results = step.process(msg).unwrap();

        assert_eq!(results.len(), 2);
        assert_eq!(results[0].payload["name"], "metric_a");
        assert_eq!(results[0].payload["value"], 100);
        assert_eq!(results[1].payload["name"], "metric_b");
        assert_eq!(results[1].payload["value"], 200);
    }

    #[test]
    fn test_split_static_outputs_with_defaults() {
        let config = SplitStepConfig {
            source: None,
            fields: None,
            defaults: Some(
                [
                    ("unit".into(), SplitFieldValue::String("count".into())),
                    (
                        "timestamp".into(),
                        SplitFieldValue::String("$.updated_at".into()),
                    ),
                ]
                .into_iter()
                .collect(),
            ),
            outputs: Some(vec![
                [
                    ("name".into(), SplitFieldValue::String("metric_a".into())),
                    (
                        "value".into(),
                        SplitFieldValue::String("$.data.metric_a".into()),
                    ),
                ]
                .into_iter()
                .collect(),
                [
                    ("name".into(), SplitFieldValue::String("metric_b".into())),
                    (
                        "value".into(),
                        SplitFieldValue::String("$.data.metric_b".into()),
                    ),
                    // Override default unit
                    ("unit".into(), SplitFieldValue::String("percent".into())),
                ]
                .into_iter()
                .collect(),
            ]),
        };

        let step = SplitStep::new(config).unwrap();
        let msg = make_msg(json!({
            "updated_at": 1234567890,
            "data": {"metric_a": 100, "metric_b": 200}
        }));

        let results = step.process(msg).unwrap();

        assert_eq!(results.len(), 2);

        // First output should inherit defaults
        assert_eq!(results[0].payload["name"], "metric_a");
        assert_eq!(results[0].payload["value"], 100);
        assert_eq!(results[0].payload["unit"], "count");
        assert_eq!(results[0].payload["timestamp"], 1234567890);

        // Second output should override default unit
        assert_eq!(results[1].payload["name"], "metric_b");
        assert_eq!(results[1].payload["value"], 200);
        assert_eq!(results[1].payload["unit"], "percent");
        assert_eq!(results[1].payload["timestamp"], 1234567890);
    }

    #[test]
    fn test_split_static_outputs_nested_path() {
        let config = SplitStepConfig {
            source: None,
            fields: None,
            defaults: None,
            outputs: Some(vec![
                [
                    ("name".into(), SplitFieldValue::String("total_cap".into())),
                    (
                        "value".into(),
                        SplitFieldValue::String("$.data.quotes.USD.total_market_cap".into()),
                    ),
                ]
                .into_iter()
                .collect(),
            ]),
        };

        let step = SplitStep::new(config).unwrap();
        let msg = make_msg(json!({
            "data": {"quotes": {"USD": {"total_market_cap": 3500000000000i64}}}
        }));

        let results = step.process(msg).unwrap();

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].payload["name"], "total_cap");
        assert_eq!(results[0].payload["value"], 3500000000000i64);
    }

    #[test]
    fn test_split_static_outputs_missing_field_skipped() {
        let config = SplitStepConfig {
            source: None,
            fields: None,
            defaults: None,
            outputs: Some(vec![
                [
                    ("name".into(), SplitFieldValue::String("test".into())),
                    (
                        "value".into(),
                        SplitFieldValue::String("$.missing.path".into()),
                    ),
                ]
                .into_iter()
                .collect(),
            ]),
        };

        let step = SplitStep::new(config).unwrap();
        let msg = make_msg(json!({"other": "data"}));

        let results = step.process(msg).unwrap();

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].payload["name"], "test");
        // Missing field should be skipped
        assert!(results[0].payload.get("value").is_none());
    }

    // ========== Correlation ID Tests ==========

    #[test]
    fn test_split_sets_correlation_id() {
        let config = SplitStepConfig {
            source: Some("$.items".into()),
            fields: Some([("name".into(), SplitFieldValue::String("$.name".into()))].into()),
            outputs: None,
            defaults: None,
        };

        let step = SplitStep::new(config).unwrap();
        let msg = make_msg(json!({"items": [{"name": "A"}, {"name": "B"}]}));
        let parent_id = msg.meta.id;

        let results = step.process(msg).unwrap();

        assert_eq!(results.len(), 2);
        // Each derived message should have correlation_id pointing to parent
        assert_eq!(results[0].meta.correlation_id, Some(parent_id));
        assert_eq!(results[1].meta.correlation_id, Some(parent_id));
        // Each derived message should have unique id
        assert_ne!(results[0].meta.id, results[1].meta.id);
        assert_ne!(results[0].meta.id, parent_id);
    }

    // ========== Config Validation Tests ==========

    #[test]
    fn test_split_config_error_empty() {
        let config = SplitStepConfig {
            source: None,
            fields: None,
            outputs: None,
            defaults: None,
        };

        let result = SplitStep::new(config);
        assert!(result.is_err());
    }

    #[test]
    fn test_split_config_error_source_without_fields() {
        let config = SplitStepConfig {
            source: Some("$.items".into()),
            fields: None,
            outputs: None,
            defaults: None,
        };

        let result = SplitStep::new(config);
        assert!(result.is_err());
    }

    #[test]
    fn test_split_config_error_fields_without_source() {
        let config = SplitStepConfig {
            source: None,
            fields: Some([("name".into(), SplitFieldValue::String("$.name".into()))].into()),
            outputs: None,
            defaults: None,
        };

        let result = SplitStep::new(config);
        assert!(result.is_err());
    }

    #[test]
    fn test_split_config_error_mixed_modes() {
        let config = SplitStepConfig {
            source: Some("$.items".into()),
            fields: Some([("name".into(), SplitFieldValue::String("$.name".into()))].into()),
            outputs: Some(vec![]),
            defaults: None,
        };

        let result = SplitStep::new(config);
        assert!(result.is_err());
    }

    #[test]
    fn test_split_config_error_empty_outputs() {
        let config = SplitStepConfig {
            source: None,
            fields: None,
            outputs: Some(vec![]),
            defaults: None,
        };

        let result = SplitStep::new(config);
        assert!(result.is_err());
    }

    // ========== Numeric and Boolean Field Value Tests ==========

    #[test]
    fn test_split_with_numeric_values() {
        let config = SplitStepConfig {
            source: Some("$.items".into()),
            fields: Some(
                [
                    ("name".into(), SplitFieldValue::String("$.name".into())),
                    ("default_count".into(), SplitFieldValue::Number(42.into())),
                ]
                .into_iter()
                .collect(),
            ),
            outputs: None,
            defaults: None,
        };

        let step = SplitStep::new(config).unwrap();
        let msg = make_msg(json!({"items": [{"name": "test"}]}));

        let results = step.process(msg).unwrap();

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].payload["default_count"], 42);
    }

    #[test]
    fn test_split_with_boolean_values() {
        let config = SplitStepConfig {
            source: Some("$.items".into()),
            fields: Some(
                [
                    ("name".into(), SplitFieldValue::String("$.name".into())),
                    ("active".into(), SplitFieldValue::Bool(true)),
                ]
                .into_iter()
                .collect(),
            ),
            outputs: None,
            defaults: None,
        };

        let step = SplitStep::new(config).unwrap();
        let msg = make_msg(json!({"items": [{"name": "test"}]}));

        let results = step.process(msg).unwrap();

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].payload["active"], true);
    }

    // ========== Array Iteration with Defaults Tests ==========

    #[test]
    fn test_split_array_with_defaults() {
        let config = SplitStepConfig {
            source: Some("$.items".into()),
            fields: Some(
                [
                    ("name".into(), SplitFieldValue::String("$.name".into())),
                    ("value".into(), SplitFieldValue::String("$.value".into())),
                ]
                .into_iter()
                .collect(),
            ),
            outputs: None,
            defaults: Some(
                [
                    (
                        "category".into(),
                        SplitFieldValue::String("crypto_exchanges".into()),
                    ),
                    ("source".into(), SplitFieldValue::String("coingecko".into())),
                    ("unit".into(), SplitFieldValue::String("BTC".into())),
                ]
                .into_iter()
                .collect(),
            ),
        };

        let step = SplitStep::new(config).unwrap();
        let msg = make_msg(json!({
            "items": [
                {"name": "Binance", "value": 95861.95},
                {"name": "Bybit", "value": 18270.53}
            ]
        }));

        let results = step.process(msg).unwrap();

        assert_eq!(results.len(), 2);

        // First result should have defaults merged
        assert_eq!(results[0].payload["name"], "Binance");
        assert_eq!(results[0].payload["value"], 95861.95);
        assert_eq!(results[0].payload["category"], "crypto_exchanges");
        assert_eq!(results[0].payload["source"], "coingecko");
        assert_eq!(results[0].payload["unit"], "BTC");

        // Second result should also have defaults merged
        assert_eq!(results[1].payload["name"], "Bybit");
        assert_eq!(results[1].payload["value"], 18270.53);
        assert_eq!(results[1].payload["category"], "crypto_exchanges");
        assert_eq!(results[1].payload["source"], "coingecko");
        assert_eq!(results[1].payload["unit"], "BTC");
    }

    #[test]
    fn test_split_array_fields_override_defaults() {
        let config = SplitStepConfig {
            source: Some("$.items".into()),
            fields: Some(
                [
                    ("name".into(), SplitFieldValue::String("$.name".into())),
                    // Override default unit
                    ("unit".into(), SplitFieldValue::String("USD".into())),
                ]
                .into_iter()
                .collect(),
            ),
            outputs: None,
            defaults: Some(
                [
                    ("category".into(), SplitFieldValue::String("metrics".into())),
                    ("unit".into(), SplitFieldValue::String("BTC".into())),
                ]
                .into_iter()
                .collect(),
            ),
        };

        let step = SplitStep::new(config).unwrap();
        let msg = make_msg(json!({"items": [{"name": "test"}]}));

        let results = step.process(msg).unwrap();

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].payload["name"], "test");
        assert_eq!(results[0].payload["category"], "metrics"); // From defaults
        assert_eq!(results[0].payload["unit"], "USD"); // Overridden by fields
    }
}

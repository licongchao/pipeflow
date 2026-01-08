//! Remap step for field mapping
//!
//! Transforms message payload by remapping fields from source paths to target paths.
//! Supports JSONPath-like expressions for field access.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::{Error, Result};
use crate::message::Message;
use crate::transform::json_path;
use crate::transform::step::Step;

/// Single field mapping definition
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FieldMapping {
    /// Source field path (JSONPath-like, e.g., `$.data.user_id`)
    /// One of `from` or `value` must be specified.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<String>,
    /// Static value to inject (e.g., "warning", 123, true)
    /// One of `from` or `value` must be specified.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<Value>,
    /// Target field path (e.g., `$.user_id`)
    pub to: String,
}

/// Remap step configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemapStepConfig {
    /// List of field mappings to apply
    pub mappings: Vec<FieldMapping>,
    /// Controls whether unmapped fields are preserved in the output (default: false).
    ///
    /// - `false`: Output contains ONLY the mapped fields. Original fields are discarded.
    /// - `true`: Output starts with all original fields, then mappings are applied on top.
    ///   If a mapping's `to` path matches an existing field, it will be **overwritten**.
    ///   The original `from` field is also preserved unless explicitly remapped.
    ///
    /// **Snapshot semantics**: All mappings read from the *original* payload state,
    /// so later mappings won't see changes made by earlier ones within the same step.
    #[serde(default)]
    pub keep_unmapped: bool,
}

/// Pre-compiled field mapping for efficient runtime execution
struct CompiledMapping {
    /// Pre-compiled source path (optional)
    from: Option<json_path::CompiledPath>,
    /// Static value to inject (optional)
    value: Option<Value>,
    /// Pre-compiled target path
    to: json_path::CompiledPath,
}

/// Remap step that transforms message payload by remapping fields
pub struct RemapStep {
    /// Pre-compiled mappings (compiled once at construction)
    mappings: Vec<CompiledMapping>,
    /// Whether to keep unmapped fields
    keep_unmapped: bool,
}

impl RemapStep {
    /// Create a new remap step from configuration
    ///
    /// Pre-compiles all JSONPath expressions for efficient runtime execution.
    pub fn new(config: RemapStepConfig) -> Result<Self> {
        if config.mappings.is_empty() {
            return Err(Error::config("Remap step requires at least one mapping"));
        }

        // Pre-compile all mappings
        let mut mappings = Vec::with_capacity(config.mappings.len());
        for m in &config.mappings {
            if m.from.is_none() && m.value.is_none() {
                return Err(Error::config(
                    "Remap mapping must specify either 'from' or 'value'",
                ));
            }

            let from = if let Some(path) = &m.from {
                Some(json_path::CompiledPath::compile(path)?)
            } else {
                None
            };

            let to = json_path::CompiledPath::compile(&m.to)?;

            mappings.push(CompiledMapping {
                from,
                value: m.value.clone(),
                to,
            });
        }

        Ok(Self {
            mappings,
            keep_unmapped: config.keep_unmapped,
        })
    }
}

impl Step for RemapStep {
    fn step_type(&self) -> &'static str {
        "remap"
    }

    fn process(&self, mut msg: Message) -> Result<Option<Message>> {
        // Move payload out to avoid cloning the full JSON value up front.
        let source = std::mem::take(&mut msg.payload);

        if self.keep_unmapped {
            // Keep original fields and add remapped fields on top, while preserving
            // "snapshot" semantics (mappings read from the original payload).
            let mut updates: Vec<(&json_path::CompiledPath, Value)> =
                Vec::with_capacity(self.mappings.len());

            for mapping in &self.mappings {
                let extracted_value = if let Some(val) = &mapping.value {
                    Some(val.clone())
                } else if let Some(path) = &mapping.from {
                    path.extract(&source).cloned()
                } else {
                    None // Should be unreachable due to config validation
                };

                if let Some(value) = extracted_value {
                    updates.push((&mapping.to, value));
                    tracing::trace!(
                        to = %mapping.to,
                        "Remapped field"
                    );
                } else if let Some(path) = &mapping.from {
                    tracing::debug!(
                        from = %path,
                        "Source field not found, skipping mapping"
                    );
                }
            }

            let mut new_payload = source;
            for (to, value) in updates {
                to.set(&mut new_payload, value);
            }

            msg.payload = new_payload;
            return Ok(Some(msg));
        }

        // keep_unmapped = false: build a new payload only from mapped fields.
        let mut new_payload = Value::Object(serde_json::Map::new());

        for mapping in &self.mappings {
            let extracted_value = if let Some(val) = &mapping.value {
                Some(val.clone())
            } else if let Some(path) = &mapping.from {
                path.extract(&source).cloned()
            } else {
                None
            };

            if let Some(value) = extracted_value {
                mapping.to.set(&mut new_payload, value);
                tracing::trace!(
                    to = %mapping.to,
                    "Remapped field"
                );
            } else if let Some(path) = &mapping.from {
                tracing::debug!(
                    from = %path,
                    "Source field not found, skipping mapping"
                );
            }
        }

        msg.payload = new_payload;
        Ok(Some(msg))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn make_msg(payload: Value) -> Message {
        Message::new("test", payload)
    }

    // ========== Config Tests ==========

    #[test]
    fn test_config_deserialize() {
        let yaml = r#"
mappings:
  - from: $.data.user_id
    to: $.user_id
  - from: $.data.name
    to: $.username
"#;
        let config: RemapStepConfig = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(config.mappings.len(), 2);
        assert!(!config.keep_unmapped);
    }

    #[test]
    fn test_config_with_keep_unmapped() {
        let yaml = r#"
mappings:
  - from: $.old_field
    to: $.new_field
keep_unmapped: true
"#;
        let config: RemapStepConfig = serde_yaml::from_str(yaml).unwrap();
        assert!(config.keep_unmapped);
    }

    // ========== RemapStep Tests ==========

    #[test]
    fn test_remap_simple_field() {
        let config = RemapStepConfig {
            mappings: vec![FieldMapping {
                from: Some("$.old".into()),
                value: None,
                to: "$.new".into(),
            }],
            keep_unmapped: false,
        };
        let step = RemapStep::new(config).unwrap();

        let msg = make_msg(json!({"old": "value", "other": "ignored"}));
        let result = step.process(msg).unwrap().unwrap();

        assert_eq!(result.payload, json!({"new": "value"}));
    }

    #[test]
    fn test_remap_nested_to_flat() {
        let config = RemapStepConfig {
            mappings: vec![
                FieldMapping {
                    from: Some("$.data.user.id".into()),
                    value: None,
                    to: "$.user_id".into(),
                },
                FieldMapping {
                    from: Some("$.data.user.name".into()),
                    value: None,
                    to: "$.username".into(),
                },
            ],
            keep_unmapped: false,
        };
        let step = RemapStep::new(config).unwrap();

        let msg = make_msg(json!({
            "data": {
                "user": {
                    "id": 123,
                    "name": "Alice"
                }
            }
        }));
        let result = step.process(msg).unwrap().unwrap();

        assert_eq!(result.payload["user_id"], 123);
        assert_eq!(result.payload["username"], "Alice");
    }

    #[test]
    fn test_remap_flat_to_nested() {
        let config = RemapStepConfig {
            mappings: vec![
                FieldMapping {
                    from: Some("$.id".into()),
                    value: None,
                    to: "$.user.id".into(),
                },
                FieldMapping {
                    from: Some("$.name".into()),
                    value: None,
                    to: "$.user.name".into(),
                },
            ],
            keep_unmapped: false,
        };
        let step = RemapStep::new(config).unwrap();

        let msg = make_msg(json!({"id": 456, "name": "Bob"}));
        let result = step.process(msg).unwrap().unwrap();

        assert_eq!(result.payload["user"]["id"], 456);
        assert_eq!(result.payload["user"]["name"], "Bob");
    }

    #[test]
    fn test_remap_keep_unmapped() {
        let config = RemapStepConfig {
            mappings: vec![FieldMapping {
                from: Some("$.old".into()),
                value: None,
                to: "$.new".into(),
            }],
            keep_unmapped: true,
        };
        let step = RemapStep::new(config).unwrap();

        let msg = make_msg(json!({"old": "value", "other": "kept"}));
        let result = step.process(msg).unwrap().unwrap();

        assert_eq!(result.payload["new"], "value");
        assert_eq!(result.payload["other"], "kept");
        assert_eq!(result.payload["old"], "value"); // Original also kept
    }

    #[test]
    fn test_remap_missing_source_field_skipped() {
        let config = RemapStepConfig {
            mappings: vec![
                FieldMapping {
                    from: Some("$.exists".into()),
                    value: None,
                    to: "$.found".into(),
                },
                FieldMapping {
                    from: Some("$.missing".into()),
                    value: None,
                    to: "$.not_found".into(),
                },
            ],
            keep_unmapped: false,
        };
        let step = RemapStep::new(config).unwrap();

        let msg = make_msg(json!({"exists": "here"}));
        let result = step.process(msg).unwrap().unwrap();

        assert_eq!(result.payload["found"], "here");
        assert!(result.payload.get("not_found").is_none());
    }

    #[test]
    fn test_remap_array_index() {
        let config = RemapStepConfig {
            mappings: vec![FieldMapping {
                from: Some("$.items[0].id".into()),
                value: None,
                to: "$.first_id".into(),
            }],
            keep_unmapped: false,
        };
        let step = RemapStep::new(config).unwrap();

        let msg = make_msg(json!({"items": [{"id": 1}, {"id": 2}]}));
        let result = step.process(msg).unwrap().unwrap();

        assert_eq!(result.payload["first_id"], 1);
    }

    #[test]
    fn test_remap_empty_mappings_error() {
        let config = RemapStepConfig {
            mappings: vec![],
            keep_unmapped: false,
        };
        assert!(RemapStep::new(config).is_err());
    }

    #[test]
    fn test_remap_complex_object() {
        let config = RemapStepConfig {
            mappings: vec![FieldMapping {
                from: Some("$.data".into()),
                value: None,
                to: "$.payload".into(),
            }],
            keep_unmapped: false,
        };
        let step = RemapStep::new(config).unwrap();

        let msg = make_msg(json!({"data": {"nested": {"value": 42}}}));
        let result = step.process(msg).unwrap().unwrap();

        assert_eq!(result.payload["payload"]["nested"]["value"], 42);
    }
    #[test]
    fn test_remap_literal_value() {
        let config = RemapStepConfig {
            mappings: vec![FieldMapping {
                from: None,
                value: Some(json!("static_value")),
                to: "$.injected".into(),
            }],
            keep_unmapped: false,
        };
        let step = RemapStep::new(config).unwrap();

        let msg = make_msg(json!({"data": "ignored"}));
        let result = step.process(msg).unwrap().unwrap();

        assert_eq!(result.payload["injected"], "static_value");
    }
}

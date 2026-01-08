//! Remap step for field mapping
//!
//! Transforms message payload by remapping fields from source paths to target paths.
//! Supports JSONPath-like expressions for field access.

use regex::Regex;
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
    /// OR static string (e.g. "my_value")
    /// OR template string (e.g. "Value: {{ $.data.value }}")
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

/// Source for a mapping value
enum MappingSource {
    /// Extract from JSON path relative to root
    Path(json_path::CompiledPath),
    /// Use a static value
    Static(Value),
    /// String template with interpolation regions (e.g., "{{ $.field }}")
    Template {
        /// Format string with placeholders replaced by {} for formatting
        /// Actually, we'll keep the original parts to reconstruct efficiently
        parts: Vec<TemplatePart>,
    },
}

enum TemplatePart {
    Literal(String),
    Path(json_path::CompiledPath),
}

/// Pre-compiled field mapping for efficient runtime execution
struct CompiledMapping {
    /// Source for the value
    source: MappingSource,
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

        // Regex for template interpolation: {{ $.path }}
        static TEMPLATE_RE: std::sync::OnceLock<Regex> = std::sync::OnceLock::new();
        let template_re = TEMPLATE_RE.get_or_init(|| Regex::new(r"\{\{\s*(.*?)\s*\}\}").unwrap());

        // Pre-compile all mappings
        let mut mappings = Vec::with_capacity(config.mappings.len());
        for m in &config.mappings {
            if m.from.is_none() && m.value.is_none() {
                return Err(Error::config(
                    "Remap mapping must specify either 'from' or 'value'",
                ));
            }

            let source = if let Some(val) = &m.value {
                MappingSource::Static(val.clone())
            } else if let Some(from_str) = &m.from {
                // Heuristic for `from`:
                // 1. Starts with `$` -> JSONPath
                // 2. Contains `{{` -> Template
                // 3. Else -> Static string

                if from_str.trim().starts_with('$') {
                    // It's a path
                    MappingSource::Path(json_path::CompiledPath::compile(from_str)?)
                } else if from_str.contains("{{") {
                    // It's a template
                    let mut parts = Vec::new();
                    let mut last_end = 0;

                    for cap in template_re.captures_iter(from_str) {
                        let full_match = cap.get(0).unwrap();
                        let path_str = cap.get(1).unwrap().as_str();

                        // Add literal part before the match
                        if full_match.start() > last_end {
                            parts.push(TemplatePart::Literal(
                                from_str[last_end..full_match.start()].to_string(),
                            ));
                        }

                        // Add path part
                        parts.push(TemplatePart::Path(json_path::CompiledPath::compile(
                            path_str,
                        )?));

                        last_end = full_match.end();
                    }

                    // Add remaining literal part
                    if last_end < from_str.len() {
                        parts.push(TemplatePart::Literal(from_str[last_end..].to_string()));
                    }

                    MappingSource::Template { parts }
                } else {
                    // Treat as static string
                    MappingSource::Static(Value::String(from_str.clone()))
                }
            } else {
                unreachable!() // Checked above
            };

            let to = json_path::CompiledPath::compile(&m.to)?;

            mappings.push(CompiledMapping { source, to });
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

        // Calculate all updates based on source payload
        let mut updates: Vec<(&json_path::CompiledPath, Value)> =
            Vec::with_capacity(self.mappings.len());

        for mapping in &self.mappings {
            let extracted_value = match &mapping.source {
                MappingSource::Static(val) => Some(val.clone()),
                MappingSource::Path(path) => path.extract(&source).cloned(),
                MappingSource::Template { parts } => {
                    let mut result = String::new();
                    let mut all_found = true;

                    for part in parts {
                        match part {
                            TemplatePart::Literal(s) => result.push_str(s),
                            TemplatePart::Path(path) => {
                                if let Some(val) = path.extract(&source) {
                                    if let Some(s) = val.as_str() {
                                        result.push_str(s);
                                    } else {
                                        // Fallback for non-string values: simplistic to_string
                                        // For full fidelity we might want better formatting,
                                        // but for now simple string display is reasonable.
                                        result.push_str(&val.to_string());
                                    }
                                } else {
                                    // If any part of the template is missing, the entire mapping fails (returns None).
                                    all_found = false;
                                    tracing::debug!(
                                        path = %path,
                                        "Template field missing, skipping mapping"
                                    );
                                    break;
                                }
                            }
                        }
                    }

                    if all_found {
                        Some(Value::String(result))
                    } else {
                        None
                    }
                }
            };

            if let Some(value) = extracted_value {
                updates.push((&mapping.to, value));
                tracing::trace!(to = %mapping.to, "Remapped field");
            } else if let MappingSource::Path(path) = &mapping.source {
                tracing::debug!(from = %path, "Source field not found, skipping mapping");
            }
        }

        // Construct new payload
        let mut new_payload = if self.keep_unmapped {
            source
        } else {
            Value::Object(serde_json::Map::new())
        };

        // Apply updates
        for (to, value) in updates {
            to.set(&mut new_payload, value);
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

    // ========== Existing Tests (Updated) ==========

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
        assert_eq!(result.payload["old"], "value");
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

    // ========== New Tests ==========

    #[test]
    fn test_remap_literal_value_from() {
        // Test `from` as a static string (no $, no {{)
        let config = RemapStepConfig {
            mappings: vec![FieldMapping {
                from: Some("static_value".into()),
                value: None,
                to: "$.injected".into(),
            }],
            keep_unmapped: false,
        };
        let step = RemapStep::new(config).unwrap();

        let msg = make_msg(json!({"data": "ignored"}));
        let result = step.process(msg).unwrap().unwrap();

        assert_eq!(result.payload["injected"], "static_value");
    }

    #[test]
    fn test_remap_template() {
        // Test `from` as a template
        let config = RemapStepConfig {
            mappings: vec![FieldMapping {
                from: Some("Hello {{ $.name }}!".into()),
                value: None,
                to: "$.greeting".into(),
            }],
            keep_unmapped: false,
        };
        let step = RemapStep::new(config).unwrap();

        let msg = make_msg(json!({"name": "World"}));
        let result = step.process(msg).unwrap().unwrap();

        assert_eq!(result.payload["greeting"], "Hello World!");
    }

    #[test]
    fn test_remap_template_multiple_parts() {
        let config = RemapStepConfig {
            mappings: vec![FieldMapping {
                from: Some("{{ $.first }} and {{ $.second }}".into()),
                value: None,
                to: "$.combined".into(),
            }],
            keep_unmapped: false,
        };
        let step = RemapStep::new(config).unwrap();

        let msg = make_msg(json!({"first": "A", "second": "B"}));
        let result = step.process(msg).unwrap().unwrap();

        assert_eq!(result.payload["combined"], "A and B");
    }

    #[test]
    fn test_remap_template_mixed_types() {
        // Integers should be converted to string in template
        let config = RemapStepConfig {
            mappings: vec![FieldMapping {
                from: Some("Count: {{ $.count }}".into()),
                value: None,
                to: "$.info".into(),
            }],
            keep_unmapped: false,
        };
        let step = RemapStep::new(config).unwrap();

        let msg = make_msg(json!({"count": 42}));
        let result = step.process(msg).unwrap().unwrap();

        assert_eq!(result.payload["info"], "Count: 42");
    }

    #[test]
    fn test_remap_template_missing_field() {
        // If a template field is missing, the mapping should be skipped
        let config = RemapStepConfig {
            mappings: vec![FieldMapping {
                from: Some("Hello {{ $.missing }}".into()),
                value: None,
                to: "$.greeting".into(),
            }],
            keep_unmapped: false,
        };
        let step = RemapStep::new(config).unwrap();

        let msg = make_msg(json!({"name": "World"}));
        let result = step.process(msg).unwrap().unwrap();

        assert!(result.payload.get("greeting").is_none());
    }

    #[test]
    fn test_remap_value_precedence() {
        // If both `value` and `from` are present (though config usually prevents this via struct definition optionality,
        // deserialization allows both to be None or Some. Our validation logic says "Must specify at least one".
        // If both are Some, `value` takes precedence in our logic implementation loop.
        let config = RemapStepConfig {
            mappings: vec![FieldMapping {
                from: Some("$.ignore".into()),
                value: Some(json!("priority")),
                to: "$.result".into(),
            }],
            keep_unmapped: false,
        };
        let step = RemapStep::new(config).unwrap();

        let msg = make_msg(json!({"ignore": "ignored"}));
        let result = step.process(msg).unwrap().unwrap();

        assert_eq!(result.payload["result"], "priority");
    }
}

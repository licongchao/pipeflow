//! Shared value resolution and field mapping for transforms and sinks
//!
//! Provides unified value sources (static, variables, JSONPath, templates)
//! and field mapping types for use in sink column mappings and transform remap steps.

use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::OnceLock;

use crate::error::{Error, Result};
use crate::message::Message;

use super::json_path::CompiledPath;

/// Built-in variables available in mappings
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BuiltinVar {
    /// Current timestamp (ISO 8601 format)
    Now,
    /// UUIDv7 (time-ordered)
    Uuid,
    /// Unix timestamp (milliseconds since epoch)
    Timestamp,
    /// Source node ID from message metadata
    SourceId,
    /// Message ID from metadata
    MsgId,
}

impl BuiltinVar {
    /// Parse a variable string (e.g., "$NOW") into a BuiltinVar
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "$NOW" => Some(Self::Now),
            "$UUID" => Some(Self::Uuid),
            "$TIMESTAMP" => Some(Self::Timestamp),
            "$SOURCE_ID" => Some(Self::SourceId),
            "$MSG_ID" => Some(Self::MsgId),
            _ => None,
        }
    }

    /// Evaluate the variable to produce a JSON value
    pub fn evaluate(&self, msg: &Message) -> Value {
        match self {
            Self::Now => Value::String(chrono::Utc::now().to_rfc3339()),
            Self::Uuid => Value::String(uuid::Uuid::now_v7().to_string()),
            Self::Timestamp => Value::Number(chrono::Utc::now().timestamp_millis().into()),
            Self::SourceId => Value::String(msg.meta.source_node.clone()),
            Self::MsgId => Value::String(msg.meta.id.to_string()),
        }
    }
}

/// Part of a template string
#[derive(Debug, Clone)]
pub enum TemplatePart {
    /// Literal text
    Literal(String),
    /// JSONPath extraction
    Path(CompiledPath),
    /// Built-in variable
    Variable(BuiltinVar),
}

/// Source for a mapped value
#[derive(Debug, Clone)]
pub enum ValueSource {
    /// Static JSON value
    Static(Value),
    /// Built-in variable
    Variable(BuiltinVar),
    /// JSONPath extraction from payload
    JsonPath(CompiledPath),
    /// Template with interpolation
    Template(Vec<TemplatePart>),
}

impl ValueSource {
    /// Returns true if null values from this source should be skipped in mappings.
    ///
    /// JSONPath and Template sources return null when the field is missing,
    /// which typically means "skip this mapping" rather than "set to null".
    pub fn should_skip_null(&self) -> bool {
        matches!(self, Self::JsonPath(_) | Self::Template(_))
    }

    /// Compile a value source from `from` and `value` config fields
    ///
    /// Logic:
    /// - If `value` is present: check for variable syntax, else use as static
    /// - If `from` is present:
    ///   - Starts with `$` (not `{{`) → JSONPath or Variable
    ///   - Contains `{{` → Template
    ///   - Else → Static string
    pub fn compile(from: Option<&str>, value: Option<&Value>) -> Result<Self> {
        if from.is_none() && value.is_none() {
            return Err(Error::config("Must specify either 'from' or 'value'"));
        }

        if let Some(val) = value {
            // Check for built-in variable in string value
            if let Some(var_str) = val.as_str()
                && let Some(var) = BuiltinVar::parse(var_str)
            {
                return Ok(Self::Variable(var));
            }
            return Ok(Self::Static(val.clone()));
        }

        let from_str = from.unwrap();

        // Check for simple variable (e.g., "$UUID" without template syntax)
        if let Some(var) = BuiltinVar::parse(from_str.trim()) {
            return Ok(Self::Variable(var));
        }

        // Check for JSONPath (starts with $ but not a known variable and no template)
        if from_str.trim().starts_with('$') && !from_str.contains("{{") {
            return Ok(Self::JsonPath(CompiledPath::compile(from_str)?));
        }

        // Check for template
        if from_str.contains("{{") {
            return Ok(Self::Template(Self::compile_template(from_str)?));
        }

        // Plain static string
        Ok(Self::Static(Value::String(from_str.to_string())))
    }

    /// Compile a template string into parts
    fn compile_template(template: &str) -> Result<Vec<TemplatePart>> {
        static TEMPLATE_RE: OnceLock<Regex> = OnceLock::new();
        let re = TEMPLATE_RE
            .get_or_init(|| Regex::new(r"\{\{\s*(.*?)\s*\}\}").expect("template regex is valid"));

        let mut parts = Vec::new();
        let mut last_end = 0;

        for cap in re.captures_iter(template) {
            // SAFETY: Regex guarantees capture groups exist:
            // - Group 0 is always the full match
            // - Group 1 is the inner content from (.*?)
            let full_match = cap.get(0).unwrap();
            let inner = cap.get(1).unwrap().as_str().trim();

            // Add literal before match
            if full_match.start() > last_end {
                parts.push(TemplatePart::Literal(
                    template[last_end..full_match.start()].to_string(),
                ));
            }

            // Check if inner is a variable or path
            if let Some(var) = BuiltinVar::parse(inner) {
                parts.push(TemplatePart::Variable(var));
            } else {
                parts.push(TemplatePart::Path(CompiledPath::compile(inner)?));
            }

            last_end = full_match.end();
        }

        // Add remaining literal
        if last_end < template.len() {
            parts.push(TemplatePart::Literal(template[last_end..].to_string()));
        }

        Ok(parts)
    }

    /// Resolve the value source to a concrete JSON value
    pub fn resolve(&self, msg: &Message) -> Value {
        match self {
            Self::Static(val) => val.clone(),
            Self::Variable(var) => var.evaluate(msg),
            Self::JsonPath(path) => path.extract(&msg.payload).cloned().unwrap_or(Value::Null),
            Self::Template(parts) => {
                let mut result = String::new();
                let mut all_found = true;

                for part in parts {
                    match part {
                        TemplatePart::Literal(s) => result.push_str(s),
                        TemplatePart::Variable(var) => {
                            append_value_as_string(&mut result, &var.evaluate(msg));
                        }
                        TemplatePart::Path(path) => {
                            if let Some(val) = path.extract(&msg.payload) {
                                append_value_as_string(&mut result, val);
                            } else {
                                all_found = false;
                            }
                        }
                    }
                }

                if all_found {
                    Value::String(result)
                } else {
                    Value::Null
                }
            }
        }
    }

    /// Resolve the value source to a string, using a fallback if null or missing.
    ///
    /// This is a convenience method for sinks that need string output with defaults.
    pub fn resolve_to_string(&self, msg: &Message, fallback: impl FnOnce() -> String) -> String {
        let value = self.resolve(msg);
        if value.is_null() && self.should_skip_null() {
            return fallback();
        }
        match value {
            Value::String(s) => s,
            other => other.to_string(),
        }
    }

    /// Compile an optional template string into an optional ValueSource.
    ///
    /// This is a convenience method for sinks that have optional template fields.
    pub fn compile_optional(template: Option<&str>) -> Result<Option<Self>> {
        match template {
            Some(t) => Self::compile(Some(t), None).map(Some),
            None => Ok(None),
        }
    }
}

/// Append a JSON value to a string buffer, using the raw string for String values.
fn append_value_as_string(buf: &mut String, val: &Value) {
    if let Some(s) = val.as_str() {
        buf.push_str(s);
    } else {
        buf.push_str(&val.to_string());
    }
}

// ============================================================================
// Shared Field Mapping Types
// ============================================================================

/// Field mapping definition for transforms and sinks
///
/// Specifies how to extract or generate a value and where to place it.
/// Used by remap transforms.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FieldMapping {
    /// Source field path (JSONPath-like, e.g., `$.data.user_id`)
    /// OR template string (e.g. "Value: {{ $.data.value }}")
    /// OR built-in variable (e.g., "$UUID")
    /// One of `from` or `value` must be specified.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<String>,
    /// Static value or built-in variable to inject
    /// Examples: "warning", 123, true, "$UUID", "$NOW"
    /// One of `from` or `value` must be specified.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<Value>,
    /// Target field path (e.g., `$.user_id`)
    pub to: String,
}

/// Pre-compiled field mapping for efficient runtime execution
pub struct CompiledMapping {
    /// Source for the value (using shared ValueSource)
    pub source: ValueSource,
    /// Pre-compiled target path
    pub to: CompiledPath,
}

impl FieldMapping {
    /// Compile this mapping into an efficient runtime representation
    pub fn compile(&self) -> Result<CompiledMapping> {
        let source = ValueSource::compile(self.from.as_deref(), self.value.as_ref())?;
        let to = CompiledPath::compile(&self.to)?;
        Ok(CompiledMapping { source, to })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn make_msg(payload: Value) -> Message {
        Message::new("test_source", payload)
    }

    #[test]
    fn test_builtin_var_parse() {
        assert_eq!(BuiltinVar::parse("$NOW"), Some(BuiltinVar::Now));
        assert_eq!(BuiltinVar::parse("$UUID"), Some(BuiltinVar::Uuid));
        assert_eq!(BuiltinVar::parse("$TIMESTAMP"), Some(BuiltinVar::Timestamp));
        assert_eq!(BuiltinVar::parse("$SOURCE_ID"), Some(BuiltinVar::SourceId));
        assert_eq!(BuiltinVar::parse("$MSG_ID"), Some(BuiltinVar::MsgId));
        assert_eq!(BuiltinVar::parse("$UNKNOWN"), None);
        assert_eq!(BuiltinVar::parse("NOW"), None);
    }

    #[test]
    fn test_builtin_var_evaluate() {
        let msg = make_msg(json!({}));

        let now = BuiltinVar::Now.evaluate(&msg);
        assert!(now.as_str().unwrap().contains("T")); // ISO 8601

        let uuid = BuiltinVar::Uuid.evaluate(&msg);
        assert_eq!(uuid.as_str().unwrap().len(), 36); // UUID format

        let ts = BuiltinVar::Timestamp.evaluate(&msg);
        assert!(ts.as_i64().unwrap() > 0);

        let source = BuiltinVar::SourceId.evaluate(&msg);
        assert_eq!(source.as_str().unwrap(), "test_source");
    }

    #[test]
    fn test_value_source_static() {
        let source = ValueSource::compile(None, Some(&json!("hello"))).unwrap();
        let msg = make_msg(json!({}));
        assert_eq!(source.resolve(&msg), json!("hello"));
    }

    #[test]
    fn test_value_source_variable() {
        let source = ValueSource::compile(None, Some(&json!("$UUID"))).unwrap();
        let msg = make_msg(json!({}));
        let result = source.resolve(&msg);
        assert_eq!(result.as_str().unwrap().len(), 36);
    }

    #[test]
    fn test_value_source_jsonpath() {
        let source = ValueSource::compile(Some("$.user.name"), None).unwrap();
        let msg = make_msg(json!({"user": {"name": "Alice"}}));
        assert_eq!(source.resolve(&msg), json!("Alice"));
    }

    #[test]
    fn test_value_source_template() {
        let source = ValueSource::compile(Some("Hello {{ $.name }}!"), None).unwrap();
        let msg = make_msg(json!({"name": "World"}));
        assert_eq!(source.resolve(&msg), json!("Hello World!"));
    }

    #[test]
    fn test_value_source_template_with_variable() {
        let source = ValueSource::compile(Some("ID: {{ $UUID }}"), None).unwrap();
        let msg = make_msg(json!({}));
        let result = source.resolve(&msg);
        assert!(result.as_str().unwrap().starts_with("ID: "));
        assert!(result.as_str().unwrap().len() >= 40); // "ID: " + 36 char UUID
    }

    #[test]
    fn test_value_source_from_variable() {
        // Variable specified in `from` field directly
        let source = ValueSource::compile(Some("$NOW"), None).unwrap();
        let msg = make_msg(json!({}));
        let result = source.resolve(&msg);
        assert!(result.as_str().unwrap().contains("T"));
    }
}

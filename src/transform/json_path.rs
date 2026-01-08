//! JSONPath-like helpers for `serde_json::Value`.
//!
//! This is intentionally **not** full JSONPath. It supports a small, predictable subset:
//! - Root `$` or `$.` prefix
//! - Dot-separated object keys
//! - Single array index per segment: `items[0]` or `[0]`
//!
//! # Pre-compiled Paths
//!
//! For performance-critical code paths (like transform pipelines), use [`CompiledPath`]
//! to parse the path once and reuse it for every message. This avoids repeated string
//! parsing and provides ~4x speedup over runtime parsing.

use serde_json::Value;

use crate::error::{Error, Result};

// =============================================================================
// Compiled Path (Pre-parsed for efficiency)
// =============================================================================

/// A single segment in a compiled JSONPath.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Segment {
    /// Object key access: `.field`
    Key(String),
    /// Array index access: `[0]`
    Index(usize),
    /// Combined key + index: `field[0]`
    KeyIndex(String, usize),
}

/// Pre-compiled JSONPath for efficient repeated access.
///
/// Parses the path string once at construction time, then provides O(1) per-segment
/// traversal without any string parsing at runtime.
///
/// # Example
///
/// ```ignore
/// let path = CompiledPath::compile("$.data.users[0].name")?;
/// let value = path.extract(&json_payload);
/// ```
#[derive(Debug, Clone)]
pub struct CompiledPath {
    /// Original path string (for logging/debugging)
    raw: String,
    /// Pre-parsed segments
    segments: Vec<Segment>,
}

impl CompiledPath {
    /// Compile a JSONPath-like expression into a reusable accessor.
    ///
    /// # Errors
    ///
    /// Returns an error if the path contains invalid array index syntax.
    pub fn compile(path: &str) -> Result<Self> {
        let path = path.trim();
        let raw = path.to_string();

        // Handle empty path or root
        if path.is_empty() || path == "$" {
            return Ok(Self {
                raw,
                segments: vec![],
            });
        }

        // Remove leading `$.` or `$`
        let path = path
            .strip_prefix("$.")
            .or_else(|| path.strip_prefix('$'))
            .unwrap_or(path);

        let mut segments = Vec::new();

        for segment in path.split('.') {
            if segment.is_empty() {
                continue;
            }

            if let Some(bracket_pos) = segment.find('[') {
                let field_part = &segment[..bracket_pos];
                let index_part = &segment[bracket_pos..];

                let index_str = index_part.trim_start_matches('[').trim_end_matches(']');
                let index: usize = index_str.parse().map_err(|_| {
                    Error::config(format!("Invalid array index in path: {}", segment))
                })?;

                if field_part.is_empty() {
                    segments.push(Segment::Index(index));
                } else {
                    segments.push(Segment::KeyIndex(field_part.to_string(), index));
                }
            } else {
                segments.push(Segment::Key(segment.to_string()));
            }
        }

        Ok(Self { raw, segments })
    }

    /// Get the original path string (for debugging/logging).
    #[allow(dead_code)]
    pub fn raw(&self) -> &str {
        &self.raw
    }

    /// Extract a value from JSON using this pre-compiled path.
    ///
    /// This is the fast path - no string parsing happens here.
    pub fn extract<'a>(&self, value: &'a Value) -> Option<&'a Value> {
        let mut current = value;

        for segment in &self.segments {
            current = match segment {
                Segment::Key(key) => current.get(key)?,
                Segment::Index(idx) => current.get(idx)?,
                Segment::KeyIndex(key, idx) => current.get(key)?.get(idx)?,
            };
        }

        Some(current)
    }

    /// Set a value in JSON at this path, creating intermediate objects/arrays as needed.
    pub fn set(&self, target: &mut Value, value: Value) {
        if self.segments.is_empty() {
            *target = value;
            return;
        }

        let mut current = target;
        let last_idx = self.segments.len() - 1;

        for (i, segment) in self.segments.iter().enumerate() {
            let is_last = i == last_idx;

            match segment {
                Segment::Key(key) => {
                    if !current.is_object() {
                        *current = Value::Object(serde_json::Map::new());
                    }
                    let obj = current.as_object_mut().unwrap();

                    if is_last {
                        obj.insert(key.clone(), value);
                        return;
                    }

                    obj.entry(key.clone())
                        .or_insert(Value::Object(serde_json::Map::new()));
                    current = obj.get_mut(key).unwrap();
                }
                Segment::Index(idx) => {
                    if !current.is_array() {
                        *current = Value::Array(Vec::new());
                    }
                    let arr = current.as_array_mut().unwrap();
                    while arr.len() <= *idx {
                        arr.push(Value::Null);
                    }

                    if is_last {
                        arr[*idx] = value;
                        return;
                    }

                    current = &mut arr[*idx];
                }
                Segment::KeyIndex(key, idx) => {
                    // Navigate to key first
                    if !current.is_object() {
                        *current = Value::Object(serde_json::Map::new());
                    }
                    let obj = current.as_object_mut().unwrap();
                    obj.entry(key.clone()).or_insert(Value::Null);
                    current = obj.get_mut(key).unwrap();

                    // Then navigate to array index
                    if !current.is_array() {
                        *current = Value::Array(Vec::new());
                    }
                    let arr = current.as_array_mut().unwrap();
                    while arr.len() <= *idx {
                        arr.push(Value::Null);
                    }

                    if is_last {
                        arr[*idx] = value;
                        return;
                    }

                    current = &mut arr[*idx];
                }
            }
        }
    }
}

impl std::fmt::Display for CompiledPath {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.raw)
    }
}

// =============================================================================
// Legacy functions (kept for backward compatibility, delegate to CompiledPath)
// =============================================================================

/// Extract a value from JSON using a JSONPath-like expression.
///
/// **Note**: For repeated access with the same path, prefer [`CompiledPath`]
/// which avoids re-parsing the path string on every call.
#[allow(dead_code)]
pub(crate) fn extract<'a>(payload: &'a Value, path: &str) -> Option<&'a Value> {
    // For simple cases, use direct parsing to avoid allocation
    let path = path.trim();

    if path.is_empty() || path == "$" {
        return Some(payload);
    }

    let path = path
        .strip_prefix("$.")
        .or_else(|| path.strip_prefix('$'))
        .unwrap_or(path);

    let mut current = payload;

    for segment in path.split('.') {
        if segment.is_empty() {
            continue;
        }

        if let Some(bracket_pos) = segment.find('[') {
            let field_part = &segment[..bracket_pos];
            let index_part = &segment[bracket_pos..];

            if !field_part.is_empty() {
                current = current.get(field_part)?;
            }

            let index_str = index_part.trim_start_matches('[').trim_end_matches(']');
            let index: usize = index_str.parse().ok()?;
            current = current.get(index)?;
        } else {
            current = current.get(segment)?;
        }
    }

    Some(current)
}

/// Set a value in JSON at the given path, creating intermediate objects/arrays as needed.
///
/// **Note**: For repeated access with the same path, prefer [`CompiledPath`]
/// which avoids re-parsing the path string on every call.
#[allow(dead_code)]
pub(crate) fn set(target: &mut Value, path: &str, value: Value) {
    // Delegate to compiled path for consistency
    if let Ok(compiled) = CompiledPath::compile(path) {
        compiled.set(target, value);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    // ========== CompiledPath::compile() tests ==========

    #[test]
    fn test_compile_root() {
        let path = CompiledPath::compile("$").unwrap();
        assert!(path.segments.is_empty());
    }

    #[test]
    fn test_compile_simple_field() {
        let path = CompiledPath::compile("$.name").unwrap();
        assert_eq!(path.segments, vec![Segment::Key("name".into())]);
    }

    #[test]
    fn test_compile_nested_fields() {
        let path = CompiledPath::compile("$.user.profile.email").unwrap();
        assert_eq!(
            path.segments,
            vec![
                Segment::Key("user".into()),
                Segment::Key("profile".into()),
                Segment::Key("email".into()),
            ]
        );
    }

    #[test]
    fn test_compile_array_index() {
        let path = CompiledPath::compile("$.items[0]").unwrap();
        assert_eq!(path.segments, vec![Segment::KeyIndex("items".into(), 0)]);
    }

    #[test]
    fn test_compile_nested_with_array() {
        let path = CompiledPath::compile("$.data.users[2].name").unwrap();
        assert_eq!(
            path.segments,
            vec![
                Segment::Key("data".into()),
                Segment::KeyIndex("users".into(), 2),
                Segment::Key("name".into()),
            ]
        );
    }

    #[test]
    fn test_compile_invalid_index_error() {
        let result = CompiledPath::compile("$.items[abc]");
        assert!(result.is_err());
    }

    // ========== CompiledPath::extract() tests ==========

    #[test]
    fn test_compiled_extract_root() {
        let path = CompiledPath::compile("$").unwrap();
        let payload = json!({"key": "value"});
        assert_eq!(path.extract(&payload), Some(&payload));
    }

    #[test]
    fn test_compiled_extract_simple() {
        let path = CompiledPath::compile("$.name").unwrap();
        let payload = json!({"name": "Alice"});
        assert_eq!(path.extract(&payload), Some(&json!("Alice")));
    }

    #[test]
    fn test_compiled_extract_nested() {
        let path = CompiledPath::compile("$.user.profile.email").unwrap();
        let payload = json!({"user": {"profile": {"email": "alice@example.com"}}});
        assert_eq!(path.extract(&payload), Some(&json!("alice@example.com")));
    }

    #[test]
    fn test_compiled_extract_array() {
        let path = CompiledPath::compile("$.items[1].id").unwrap();
        let payload = json!({"items": [{"id": 1}, {"id": 2}]});
        assert_eq!(path.extract(&payload), Some(&json!(2)));
    }

    #[test]
    fn test_compiled_extract_missing() {
        let path = CompiledPath::compile("$.nonexistent").unwrap();
        let payload = json!({"name": "Alice"});
        assert_eq!(path.extract(&payload), None);
    }

    // ========== CompiledPath::set() tests ==========

    #[test]
    fn test_compiled_set_root() {
        let path = CompiledPath::compile("$").unwrap();
        let mut target = json!({"old": "value"});
        path.set(&mut target, json!({"new": "value"}));
        assert_eq!(target, json!({"new": "value"}));
    }

    #[test]
    fn test_compiled_set_simple() {
        let path = CompiledPath::compile("$.name").unwrap();
        let mut target = json!({});
        path.set(&mut target, json!("Alice"));
        assert_eq!(target, json!({"name": "Alice"}));
    }

    #[test]
    fn test_compiled_set_nested() {
        let path = CompiledPath::compile("$.user.profile.email").unwrap();
        let mut target = json!({});
        path.set(&mut target, json!("alice@example.com"));
        assert_eq!(
            target,
            json!({"user": {"profile": {"email": "alice@example.com"}}})
        );
    }

    #[test]
    fn test_compiled_set_array() {
        let path = CompiledPath::compile("$.items[0]").unwrap();
        let mut target = json!({});
        path.set(&mut target, json!({"id": 1}));
        assert_eq!(target, json!({"items": [{"id": 1}]}));
    }

    // ========== Legacy extract() tests ==========

    #[test]
    fn test_extract_root() {
        let payload = json!({"key": "value"});
        assert_eq!(extract(&payload, "$"), Some(&payload));
        assert_eq!(extract(&payload, ""), Some(&payload));
    }

    #[test]
    fn test_extract_simple_field() {
        let payload = json!({"name": "Alice", "age": 30});
        assert_eq!(extract(&payload, "$.name"), Some(&json!("Alice")));
        assert_eq!(extract(&payload, "$.age"), Some(&json!(30)));
    }

    #[test]
    fn test_extract_nested_field() {
        let payload = json!({"user": {"profile": {"email": "alice@example.com"}}});
        assert_eq!(
            extract(&payload, "$.user.profile.email"),
            Some(&json!("alice@example.com"))
        );
    }

    #[test]
    fn test_extract_array_index() {
        let payload = json!({"items": [{"id": 1}, {"id": 2}, {"id": 3}]});
        assert_eq!(extract(&payload, "$.items[0].id"), Some(&json!(1)));
        assert_eq!(extract(&payload, "$.items[2].id"), Some(&json!(3)));
    }

    #[test]
    fn test_extract_missing_field() {
        let payload = json!({"name": "Alice"});
        assert_eq!(extract(&payload, "$.nonexistent"), None);
        assert_eq!(extract(&payload, "$.name.nested"), None);
    }

    #[test]
    fn test_extract_out_of_bounds_array() {
        let payload = json!({"items": [1, 2, 3]});
        assert_eq!(extract(&payload, "$.items[10]"), None);
    }

    #[test]
    fn test_extract_without_dollar_prefix() {
        let payload = json!({"key": "value"});
        assert_eq!(extract(&payload, "key"), Some(&json!("value")));
    }

    // ========== Legacy set() tests ==========

    #[test]
    fn test_set_root() {
        let mut target = json!({"old": "value"});
        set(&mut target, "$", json!({"new": "value"}));
        assert_eq!(target, json!({"new": "value"}));
    }

    #[test]
    fn test_set_simple_field() {
        let mut target = json!({});
        set(&mut target, "$.name", json!("Alice"));
        assert_eq!(target, json!({"name": "Alice"}));
    }

    #[test]
    fn test_set_nested_field_creates_intermediate() {
        let mut target = json!({});
        set(
            &mut target,
            "$.user.profile.email",
            json!("alice@example.com"),
        );
        assert_eq!(
            target,
            json!({"user": {"profile": {"email": "alice@example.com"}}})
        );
    }

    #[test]
    fn test_set_array_index() {
        let mut target = json!({});
        set(&mut target, "$.items[0]", json!({"id": 1}));
        assert_eq!(target, json!({"items": [{"id": 1}]}));
    }

    #[test]
    fn test_set_array_expands() {
        let mut target = json!({"items": []});
        set(&mut target, "$.items[2]", json!("third"));
        assert_eq!(target, json!({"items": [null, null, "third"]}));
    }

    #[test]
    fn test_set_overwrites_existing() {
        let mut target = json!({"name": "Old"});
        set(&mut target, "$.name", json!("New"));
        assert_eq!(target, json!({"name": "New"}));
    }
}

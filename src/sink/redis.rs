//! Redis sink for setting key/value pairs
//!
//! Supports SET and SETEX (TTL) operations with dynamic key/value mapping.
//! Also supports batch writing (MSET) when `items` is configured.
//!
//! # Single Key Mode
//!
//! ```yaml
//! url: "redis://localhost:6379/0"
//! key:
//!   from: "user:{{ $.id }}"
//! value:
//!   from: "$"
//! ttl: "60s"
//! ```
//!
//! # Batch Mode
//!
//! Writes all fields in the referenced object as key-value pairs.
//!
//! ```yaml
//! url: "redis://localhost:6379/0"
//! items:
//!   from: "$"  # Input: {"k1": "v1", "k2": "v2"} -> SET k1 v1, SET k2 v2
//! ttl: "60s"   # Optional: applies to all keys (uses pipeline)
//! ```

use std::time::Duration;

use async_trait::async_trait;
use redis::AsyncCommands;
use redis::aio::ConnectionManager;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::Mutex;

use crate::common::message::{Message, SharedMessage};
use crate::error::{Error, Result};
use crate::sink::{Sink, SinkDecision};
use crate::transform::value::ValueSource;

/// Convert a JSON value to string, preserving string values directly
fn json_value_to_string(v: &Value) -> String {
    if let Some(s) = v.as_str() {
        s.to_string()
    } else {
        v.to_string()
    }
}

fn parse_ttl_string(value: &str) -> std::result::Result<Option<Duration>, String> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err("ttl must be non-empty".to_string());
    }
    if trimmed == "0" {
        return Ok(None);
    }
    if let Ok(secs) = trimmed.parse::<u64>() {
        if secs == 0 {
            return Ok(None);
        }
        return Ok(Some(Duration::from_secs(secs)));
    }
    let d = humantime::parse_duration(trimmed).map_err(|e| e.to_string())?;
    if d.as_secs() == 0 {
        return Ok(None);
    }
    Ok(Some(d))
}

fn parse_ttl_value(value: &Value) -> Result<Option<Duration>> {
    if let Some(s) = value.as_str() {
        return parse_ttl_string(s)
            .map_err(|e| Error::sink(format!("Failed to parse TTL duration '{}': {}", s, e)));
    }

    if let Some(i) = value.as_i64() {
        if i < 0 {
            return Err(Error::sink("TTL must be >= 0"));
        }
        if i == 0 {
            return Ok(None);
        }
        return Ok(Some(Duration::from_secs(i as u64)));
    }

    if let Some(u) = value.as_u64() {
        if u == 0 {
            return Ok(None);
        }
        return Ok(Some(Duration::from_secs(u)));
    }

    if let Some(f) = value.as_f64() {
        if !f.is_finite() || f < 0.0 {
            return Err(Error::sink("TTL must be a non-negative number"));
        }
        if f == 0.0 {
            return Ok(None);
        }
        if f.fract() != 0.0 {
            return Err(Error::sink(
                "TTL must be whole seconds (use string durations for sub-second)",
            ));
        }
        return Ok(Some(Duration::from_secs(f as u64)));
    }

    Err(Error::sink(format!(
        "TTL resolved to unsupported value: {}",
        value
    )))
}

/// Value mapping configuration for Redis fields
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RedisValueConfig {
    /// Source field path or template string
    /// One of `from` or `value` must be specified.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<String>,
    /// Static value or built-in variable
    /// One of `from` or `value` must be specified.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<Value>,
}

impl RedisValueConfig {
    fn compile(&self) -> Result<ValueSource> {
        ValueSource::compile(self.from.as_deref(), self.value.as_ref())
    }
}

/// Configuration for Redis key TTL (Time To Live).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum RedisTtlConfig {
    /// Static string duration (e.g. "60s")
    Static(String),
    /// Dynamic configuration object
    Dynamic(RedisTtlOptions),
}

/// Options for dynamic TTL configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RedisTtlOptions {
    /// Source field path or template string
    pub from: String,
    /// Default duration if value is missing/empty (e.g. "60s")
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default: Option<String>,
}

/// Redis sink configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RedisSinkConfig {
    /// Redis connection URL (e.g. redis://localhost:6379/0)
    pub url: String,

    // Single Key Mode
    /// Key mapping (optional if items is set)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<RedisValueConfig>,
    /// Value mapping (optional if items is set)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<RedisValueConfig>,

    // Batch Mode
    /// Batch items mapping (resolves to an Object)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub items: Option<RedisValueConfig>,

    /// Optional TTL for SETEX
    /// Can be a static string (e.g. "30s") or a dynamic object; "0" disables expiration
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl: Option<RedisTtlConfig>,
}

impl RedisSinkConfig {
    fn validate_and_normalize(&mut self) -> Result<()> {
        if self.url.trim().is_empty() {
            return Err(Error::config("redis sink requires 'url' in config"));
        }

        let has_single = self.key.is_some() && self.value.is_some();
        let has_batch = self.items.is_some();

        if !has_single && !has_batch {
            return Err(Error::config(
                "redis sink requires either 'key'/'value' pair OR 'items'",
            ));
        }

        if has_single && has_batch {
            return Err(Error::config(
                "redis sink cannot have both 'key'/'value' AND 'items'",
            ));
        }

        // Validate TTL config if present
        if let Some(ttl_config) = &self.ttl {
            match ttl_config {
                RedisTtlConfig::Static(s) => {
                    parse_ttl_string(s).map_err(|e| {
                        Error::config(format!("redis sink has invalid 'ttl': {}", e))
                    })?;
                }
                RedisTtlConfig::Dynamic(opts) => {
                    if opts.from.trim().is_empty() {
                        return Err(Error::config(
                            "redis sink 'ttl.from' cannot be empty in dynamic mode",
                        ));
                    }
                    if let Some(def) = &opts.default {
                        parse_ttl_string(def).map_err(|e| {
                            Error::config(format!("redis sink has invalid 'ttl.default': {}", e))
                        })?;
                    }
                }
            }
        }
        Ok(())
    }
}

/// Pre-compiled TTL configuration
struct CompiledTtl {
    source: ValueSource,
    default: Option<Duration>,
}

impl CompiledTtl {
    fn resolve(&self, msg: &SharedMessage) -> Result<Option<Duration>> {
        let value = self.source.resolve(msg.as_ref());

        // Handle null/empty by checking default
        if (value.is_null() && self.source.should_skip_null())
            || (value.is_string() && value.as_str().unwrap().trim().is_empty())
        {
            return Ok(self.default);
        }
        parse_ttl_value(&value)
    }
}

/// Redis sink for setting values
pub struct RedisSink {
    id: String,
    key: Option<ValueSource>,
    value: Option<ValueSource>,
    items: Option<ValueSource>,
    ttl: Option<CompiledTtl>,
    connection: Mutex<ConnectionManager>,
}

impl RedisSink {
    /// Create a new Redis sink
    pub async fn new(id: impl Into<String>, config: RedisSinkConfig) -> Result<Self> {
        let id = id.into();
        let mut config = config;
        config.validate_and_normalize()?;

        let key = config.key.map(|k| k.compile()).transpose()?;
        let value = config.value.map(|v| v.compile()).transpose()?;
        let items = config.items.map(|i| i.compile()).transpose()?;

        let ttl = if let Some(ttl_config) = config.ttl {
            match ttl_config {
                RedisTtlConfig::Static(s) => {
                    let default = parse_ttl_string(&s).map_err(|e| {
                        Error::config(format!("redis sink has invalid 'ttl': {}", e))
                    })?;
                    Some(CompiledTtl {
                        source: ValueSource::Static(Value::String(s)),
                        default,
                    })
                }
                RedisTtlConfig::Dynamic(opts) => {
                    let source = ValueSource::compile(Some(&opts.from), None)?;
                    let default = opts
                        .default
                        .map(|def| {
                            parse_ttl_string(&def).map_err(|e| {
                                Error::config(format!(
                                    "redis sink has invalid 'ttl.default': {}",
                                    e
                                ))
                            })
                        })
                        .transpose()?;
                    Some(CompiledTtl {
                        source,
                        default: default.flatten(),
                    })
                }
            }
        } else {
            None
        };

        let client = redis::Client::open(config.url.clone())
            .map_err(|e| Error::config(format!("redis sink has invalid 'url': {}", e)))?;
        let connection = ConnectionManager::new(client)
            .await
            .map_err(|e| Error::sink(format!("Failed to connect to redis: {}", e)))?;

        Ok(Self {
            id,
            key,
            value,
            items,
            ttl,
            connection: Mutex::new(connection),
        })
    }

    fn resolve_string(
        source: &ValueSource,
        msg: &Message,
        label: &str,
        allow_empty: bool,
    ) -> Result<String> {
        let value = source.resolve(msg);

        if value.is_null() && source.should_skip_null() {
            return Err(Error::sink(format!(
                "redis sink missing '{}' from message payload",
                label
            )));
        }

        let resolved = if let Some(s) = value.as_str() {
            s.to_string()
        } else {
            value.to_string()
        };

        if !allow_empty && resolved.trim().is_empty() {
            return Err(Error::sink(format!(
                "redis sink resolved empty '{}' value",
                label
            )));
        }

        Ok(resolved)
    }
}

#[async_trait]
impl Sink for RedisSink {
    fn id(&self) -> &str {
        &self.id
    }

    async fn process(&self, msg: SharedMessage) -> Result<SinkDecision> {
        let msg_ref = msg.as_ref();
        let mut conn = self.connection.lock().await;

        // Resolve TTL once per message
        let ttl_duration = if let Some(ttl_compiler) = &self.ttl {
            ttl_compiler.resolve(&msg)?
        } else {
            None
        };

        if let Some(items_source) = &self.items {
            // Batch Mode
            let items_val = items_source.resolve(msg_ref);
            let items_obj = items_val
                .as_object()
                .ok_or_else(|| Error::sink("redis sink 'items' must resolve to a JSON object"))?;

            if items_obj.is_empty() {
                return Ok(SinkDecision::default());
            }

            if let Some(ttl) = ttl_duration {
                // Pipeline with SETEX
                let ttl_secs = ttl.as_secs();
                let mut pipe = redis::pipe();
                for (k, v) in items_obj {
                    pipe.set_ex(k, json_value_to_string(v), ttl_secs);
                }
                let _: () = pipe
                    .query_async(&mut *conn)
                    .await
                    .map_err(|e| Error::sink(format!("redis pipeline SETEX failed: {}", e)))?;
            } else {
                // MSET
                let kv_pairs: Vec<(String, String)> = items_obj
                    .iter()
                    .map(|(k, v)| (k.clone(), json_value_to_string(v)))
                    .collect();

                let _: () = conn
                    .mset(&kv_pairs)
                    .await
                    .map_err(|e| Error::sink(format!("redis MSET failed: {}", e)))?;
            }
        } else if let (Some(key_source), Some(value_source)) = (&self.key, &self.value) {
            // Single Key Mode
            let key = Self::resolve_string(key_source, msg_ref, "key", false)?;
            let value = Self::resolve_string(value_source, msg_ref, "value", true)?;

            if let Some(ttl) = ttl_duration {
                let _: () = conn
                    .set_ex(key, value, ttl.as_secs())
                    .await
                    .map_err(|e| Error::sink(format!("redis SETEX failed: {}", e)))?;
            } else {
                let _: () = conn
                    .set(key, value)
                    .await
                    .map_err(|e| Error::sink(format!("redis SET failed: {}", e)))?;
            }
        }

        Ok(SinkDecision::default())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_redis_sink_config_single() {
        let mut config = RedisSinkConfig {
            url: "redis://localhost:6379/0".to_string(),
            key: Some(RedisValueConfig {
                from: Some("k".into()),
                value: None,
            }),
            value: Some(RedisValueConfig {
                from: Some("v".into()),
                value: None,
            }),
            items: None,
            ttl: None,
        };
        config.validate_and_normalize().unwrap();
    }

    #[test]
    fn test_redis_sink_config_batch() {
        let mut config = RedisSinkConfig {
            url: "redis://localhost:6379/0".to_string(),
            key: None,
            value: None,
            items: Some(RedisValueConfig {
                from: Some("$".into()),
                value: None,
            }),
            ttl: Some(RedisTtlConfig::Static("60s".to_string())),
        };
        config.validate_and_normalize().unwrap();
    }

    #[test]
    fn test_redis_sink_config_missing_required() {
        let mut config = RedisSinkConfig {
            url: "redis://localhost:6379/0".to_string(),
            key: None,
            value: None,
            items: None,
            ttl: None,
        };
        assert!(config.validate_and_normalize().is_err());
    }

    #[test]
    fn test_redis_sink_config_conflict() {
        let mut config = RedisSinkConfig {
            url: "redis://localhost:6379/0".to_string(),
            key: Some(RedisValueConfig {
                from: Some("k".into()),
                value: None,
            }),
            value: Some(RedisValueConfig {
                from: Some("v".into()),
                value: None,
            }),
            items: Some(RedisValueConfig {
                from: Some("$".into()),
                value: None,
            }),
            ttl: None,
        };
        assert!(config.validate_and_normalize().is_err());
    }

    #[test]
    fn test_redis_sink_config_allows_zero_ttl() {
        let mut config = RedisSinkConfig {
            url: "redis://localhost:6379/0".to_string(),
            key: None,
            value: None,
            items: Some(RedisValueConfig {
                from: Some("$".into()),
                value: None,
            }),
            ttl: Some(RedisTtlConfig::Static("0s".to_string())),
        };
        config.validate_and_normalize().unwrap();
    }

    #[test]
    fn test_redis_sink_config_dynamic_ttl_valid() {
        let mut config = RedisSinkConfig {
            url: "redis://localhost:6379/0".to_string(),
            key: Some(RedisValueConfig {
                from: Some("k".into()),
                value: None,
            }),
            value: Some(RedisValueConfig {
                from: Some("v".into()),
                value: None,
            }),
            items: None,
            ttl: Some(RedisTtlConfig::Dynamic(RedisTtlOptions {
                from: "{{ $.ttl }}".into(),
                default: Some("60s".into()),
            })),
        };
        config.validate_and_normalize().unwrap();
    }

    #[test]
    fn test_compiled_ttl_numeric_value() {
        let ttl = CompiledTtl {
            source: ValueSource::Static(Value::Number(serde_json::Number::from(120))),
            default: Some(Duration::from_secs(60)),
        };
        let msg: SharedMessage = std::sync::Arc::new(Message::new("test", serde_json::Value::Null));
        let resolved = ttl.resolve(&msg).unwrap();
        assert_eq!(resolved, Some(Duration::from_secs(120)));

        let ttl_zero = CompiledTtl {
            source: ValueSource::Static(Value::Number(serde_json::Number::from(0))),
            default: Some(Duration::from_secs(60)),
        };
        let resolved_zero = ttl_zero.resolve(&msg).unwrap();
        assert_eq!(resolved_zero, None);
    }

    #[test]
    fn test_parse_ttl_string_variants() {
        // Numeric seconds string
        assert_eq!(parse_ttl_string("120"), Ok(Some(Duration::from_secs(120))));

        // Zero string
        assert_eq!(parse_ttl_string("0"), Ok(None));

        // Humantime duration
        assert_eq!(parse_ttl_string("2m"), Ok(Some(Duration::from_secs(120))));
        assert_eq!(parse_ttl_string("1h"), Ok(Some(Duration::from_secs(3600))));

        // Zero duration
        assert_eq!(parse_ttl_string("0s"), Ok(None));

        // Empty string is error
        assert!(parse_ttl_string("").is_err());
        assert!(parse_ttl_string("   ").is_err());

        // Invalid string
        assert!(parse_ttl_string("invalid").is_err());
    }

    #[test]
    fn test_parse_ttl_value_types() {
        // String value
        let result = parse_ttl_value(&Value::String("60s".to_string()));
        assert_eq!(result.unwrap(), Some(Duration::from_secs(60)));

        // Integer value
        let result = parse_ttl_value(&Value::Number(120.into()));
        assert_eq!(result.unwrap(), Some(Duration::from_secs(120)));

        // Zero integer
        let result = parse_ttl_value(&Value::Number(0.into()));
        assert_eq!(result.unwrap(), None);

        // Negative integer is error
        let result = parse_ttl_value(&Value::Number((-1).into()));
        assert!(result.is_err());

        // Floating point
        let result = parse_ttl_value(&serde_json::json!(60.0));
        assert_eq!(result.unwrap(), Some(Duration::from_secs(60)));

        // Fractional float is error
        let result = parse_ttl_value(&serde_json::json!(60.5));
        assert!(result.is_err());

        // Boolean is unsupported
        let result = parse_ttl_value(&Value::Bool(true));
        assert!(result.is_err());

        // Null is unsupported
        let result = parse_ttl_value(&Value::Null);
        assert!(result.is_err());
    }

    #[test]
    fn test_json_value_to_string() {
        // String value is preserved
        let result = json_value_to_string(&Value::String("hello".to_string()));
        assert_eq!(result, "hello");

        // Number is serialized
        let result = json_value_to_string(&Value::Number(42.into()));
        assert_eq!(result, "42");

        // Boolean is serialized
        let result = json_value_to_string(&Value::Bool(true));
        assert_eq!(result, "true");

        // Object is serialized as JSON
        let result = json_value_to_string(&serde_json::json!({"key": "value"}));
        assert_eq!(result, r#"{"key":"value"}"#);

        // Array is serialized as JSON
        let result = json_value_to_string(&serde_json::json!([1, 2, 3]));
        assert_eq!(result, "[1,2,3]");

        // Null is serialized
        let result = json_value_to_string(&Value::Null);
        assert_eq!(result, "null");
    }

    #[test]
    fn test_redis_sink_config_empty_url_error() {
        let mut config = RedisSinkConfig {
            url: "  ".to_string(),
            key: Some(RedisValueConfig {
                from: Some("k".into()),
                value: None,
            }),
            value: Some(RedisValueConfig {
                from: Some("v".into()),
                value: None,
            }),
            items: None,
            ttl: None,
        };
        let err = config.validate_and_normalize().unwrap_err();
        assert!(err.to_string().contains("requires 'url'"));
    }

    #[test]
    fn test_redis_sink_config_dynamic_ttl_empty_from_error() {
        let mut config = RedisSinkConfig {
            url: "redis://localhost:6379/0".to_string(),
            key: Some(RedisValueConfig {
                from: Some("k".into()),
                value: None,
            }),
            value: Some(RedisValueConfig {
                from: Some("v".into()),
                value: None,
            }),
            items: None,
            ttl: Some(RedisTtlConfig::Dynamic(RedisTtlOptions {
                from: "  ".to_string(),
                default: None,
            })),
        };
        let err = config.validate_and_normalize().unwrap_err();
        assert!(err.to_string().contains("ttl.from"));
    }

    #[test]
    fn test_redis_sink_config_invalid_ttl_error() {
        let mut config = RedisSinkConfig {
            url: "redis://localhost:6379/0".to_string(),
            key: Some(RedisValueConfig {
                from: Some("k".into()),
                value: None,
            }),
            value: Some(RedisValueConfig {
                from: Some("v".into()),
                value: None,
            }),
            items: None,
            ttl: Some(RedisTtlConfig::Static("invalid".to_string())),
        };
        let err = config.validate_and_normalize().unwrap_err();
        assert!(err.to_string().contains("ttl"));
    }

    #[test]
    fn test_redis_sink_config_invalid_default_ttl_error() {
        let mut config = RedisSinkConfig {
            url: "redis://localhost:6379/0".to_string(),
            key: Some(RedisValueConfig {
                from: Some("k".into()),
                value: None,
            }),
            value: Some(RedisValueConfig {
                from: Some("v".into()),
                value: None,
            }),
            items: None,
            ttl: Some(RedisTtlConfig::Dynamic(RedisTtlOptions {
                from: "$.ttl".to_string(),
                default: Some("invalid".to_string()),
            })),
        };
        let err = config.validate_and_normalize().unwrap_err();
        assert!(err.to_string().contains("ttl.default"));
    }

    #[test]
    fn test_redis_value_config_compile() {
        // With from
        let config = RedisValueConfig {
            from: Some("$.key".to_string()),
            value: None,
        };
        assert!(config.compile().is_ok());

        // With value
        let config = RedisValueConfig {
            from: None,
            value: Some(Value::String("static".to_string())),
        };
        assert!(config.compile().is_ok());
    }
}

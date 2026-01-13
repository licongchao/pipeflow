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

use crate::error::{Error, Result};
use crate::message::{Message, SharedMessage};
use crate::sink::Sink;
use crate::transform::value::ValueSource;

/// Convert a JSON value to string, preserving string values directly
fn json_value_to_string(v: &Value) -> String {
    if let Some(s) = v.as_str() {
        s.to_string()
    } else {
        v.to_string()
    }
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

    /// Optional TTL for SETEX (e.g. "30s", "5m")
    #[serde(
        default,
        with = "humantime_serde::option",
        skip_serializing_if = "Option::is_none"
    )]
    pub ttl: Option<Duration>,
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

        if let Some(ttl) = self.ttl
            && ttl.as_secs() == 0
        {
            return Err(Error::config("redis sink requires 'ttl' to be at least 1s"));
        }
        Ok(())
    }
}

/// Redis sink for setting values
pub struct RedisSink {
    id: String,
    key: Option<ValueSource>,
    value: Option<ValueSource>,
    items: Option<ValueSource>,
    ttl: Option<Duration>,
    connection: Mutex<ConnectionManager>,
}

impl RedisSink {
    /// Create a new Redis sink
    pub async fn new(id: impl Into<String>, config: RedisSinkConfig) -> Result<Self> {
        let id = id.into();
        let mut config = config;
        config.validate_and_normalize()?;

        let key = if let Some(k) = config.key {
            Some(k.compile()?)
        } else {
            None
        };

        let value = if let Some(v) = config.value {
            Some(v.compile()?)
        } else {
            None
        };

        let items = if let Some(i) = config.items {
            Some(i.compile()?)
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
            ttl: config.ttl,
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

    async fn process(&self, msg: SharedMessage) -> Result<()> {
        let msg_ref = msg.as_ref();
        let mut conn = self.connection.lock().await;

        if let Some(items_source) = &self.items {
            // Batch Mode
            let items_val = items_source.resolve(msg_ref);
            let items_obj = items_val
                .as_object()
                .ok_or_else(|| Error::sink("redis sink 'items' must resolve to a JSON object"))?;

            if items_obj.is_empty() {
                return Ok(());
            }

            if let Some(ttl) = self.ttl {
                // Pipeline with SETEX (TTL validated in validate_and_normalize)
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

            if let Some(ttl) = self.ttl {
                // TTL validated in validate_and_normalize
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

        Ok(())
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
            ttl: Some(Duration::from_secs(60)),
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
    fn test_redis_sink_config_rejects_zero_ttl() {
        let mut config = RedisSinkConfig {
            url: "redis://localhost:6379/0".to_string(),
            key: None,
            value: None,
            items: Some(RedisValueConfig {
                from: Some("$".into()),
                value: None,
            }),
            ttl: Some(Duration::from_secs(0)),
        };

        let err = config.validate_and_normalize().unwrap_err();
        assert!(err.to_string().contains("redis sink requires 'ttl'"));
    }
}

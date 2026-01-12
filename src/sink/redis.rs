//! Redis sink for setting key/value pairs
//!
//! Supports SET and SETEX (TTL) operations with dynamic key/value mapping.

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
    /// Key mapping
    pub key: RedisValueConfig,
    /// Value mapping
    pub value: RedisValueConfig,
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
    key: ValueSource,
    value: ValueSource,
    ttl: Option<Duration>,
    connection: Mutex<ConnectionManager>,
}

impl RedisSink {
    /// Create a new Redis sink
    pub async fn new(id: impl Into<String>, config: RedisSinkConfig) -> Result<Self> {
        let id = id.into();
        let mut config = config;
        config.validate_and_normalize()?;

        let key = config.key.compile()?;
        let value = config.value.compile()?;

        let client = redis::Client::open(config.url.clone())
            .map_err(|e| Error::config(format!("redis sink has invalid 'url': {}", e)))?;
        let connection = ConnectionManager::new(client)
            .await
            .map_err(|e| Error::sink(format!("Failed to connect to redis: {}", e)))?;

        Ok(Self {
            id,
            key,
            value,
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
        let key = Self::resolve_string(&self.key, msg_ref, "key", false)?;
        let value = Self::resolve_string(&self.value, msg_ref, "value", true)?;

        let mut conn = self.connection.lock().await;

        if let Some(ttl) = self.ttl {
            let ttl_secs = ttl.as_secs();
            if ttl_secs == 0 {
                return Err(Error::sink("redis sink 'ttl' must be >= 1s"));
            }

            let _: () = conn
                .set_ex(key, value, ttl_secs)
                .await
                .map_err(|e| Error::sink(format!("redis SETEX failed: {}", e)))?;
        } else {
            let _: () = conn
                .set(key, value)
                .await
                .map_err(|e| Error::sink(format!("redis SET failed: {}", e)))?;
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_redis_sink_config_validation() {
        let mut config = RedisSinkConfig {
            url: "redis://localhost:6379/0".to_string(),
            key: RedisValueConfig {
                from: Some("$.key".to_string()),
                value: None,
            },
            value: RedisValueConfig {
                from: Some("$.value".to_string()),
                value: None,
            },
            ttl: Some(Duration::from_secs(5)),
        };

        config.validate_and_normalize().unwrap();
    }

    #[test]
    fn test_redis_sink_config_rejects_zero_ttl() {
        let mut config = RedisSinkConfig {
            url: "redis://localhost:6379/0".to_string(),
            key: RedisValueConfig {
                from: Some("$.key".to_string()),
                value: None,
            },
            value: RedisValueConfig {
                from: Some("$.value".to_string()),
                value: None,
            },
            ttl: Some(Duration::from_secs(0)),
        };

        let err = config.validate_and_normalize().unwrap_err();
        assert!(err.to_string().contains("redis sink requires 'ttl'"));
    }
}

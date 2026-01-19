//! Redis source for polling keys via GET or MGET
//!
//! Fetches one or more keys on a configurable interval and emits their values as JSON.
//! Values are parsed as JSON when possible, otherwise emitted as strings.
//!
//! # Single Key Mode
//!
//! ```yaml
//! - id: redis_single
//!   type: redis
//!   config:
//!     url: "redis://localhost:6379/0"
//!     key: "crypto:price:BTC"
//!     interval: "60s"
//! ```
//!
//! Output: `{"key": "crypto:price:BTC", "value": {...}}`
//!
//! # Multi-Key Mode
//!
//! ```yaml
//! - id: redis_multi
//!   type: redis
//!   config:
//!     url: "redis://localhost:6379/0"
//!     keys:
//!       - "crypto:price:BTC"
//!       - "crypto:price:ETH"
//!       - "crypto:fng:latest"
//!     interval: "60s"
//! ```
//!
//! Output: `{"crypto:price:BTC": {...}, "crypto:price:ETH": {...}, "crypto:fng:latest": {...}}`

use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::Local;
use cron::Schedule;
use redis::AsyncCommands;
use redis::aio::ConnectionManager;
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;

use crate::common::message::{Message, SharedMessage};
use crate::error::{Error, Result};
use crate::source::{MessageSender, Source};

fn default_interval() -> Duration {
    Duration::from_secs(5)
}

fn default_mode() -> String {
    "poll".to_string()
}

fn default_parse_json() -> bool {
    true
}

/// Redis source configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RedisSourceConfig {
    /// Redis connection URL (e.g. redis://localhost:6379/0)
    pub url: String,
    /// Single key to fetch (mutually exclusive with `keys`)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// Multiple keys to fetch (mutually exclusive with `key`)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keys: Option<Vec<String>>,
    /// Fetch interval in poll mode
    #[serde(default = "default_interval", with = "humantime_serde")]
    pub interval: Duration,
    /// Cron schedule for timed runs (poll mode only)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule: Option<String>,
    /// Mode: "poll" (default) or "oneshot"
    #[serde(default = "default_mode")]
    pub mode: String,
    /// Parse JSON values when possible
    #[serde(default = "default_parse_json")]
    pub parse_json: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RedisReadMode {
    Poll,
    Oneshot,
}

/// Normalized key configuration
#[derive(Debug, Clone)]
enum KeyConfig {
    Single(String),
    Multi(Vec<String>),
}

impl RedisSourceConfig {
    fn validate_and_normalize(&mut self) -> Result<(RedisReadMode, KeyConfig)> {
        if self.url.trim().is_empty() {
            return Err(Error::config("redis source requires 'url' in config"));
        }

        // Validate key configuration
        let key_config = match (&self.key, &self.keys) {
            (Some(key), None) => {
                let k = key.trim().to_string();
                if k.is_empty() {
                    return Err(Error::config("redis source requires non-empty 'key'"));
                }
                KeyConfig::Single(k)
            }
            (None, Some(keys)) => {
                if keys.is_empty() {
                    return Err(Error::config("redis source requires non-empty 'keys' list"));
                }
                let normalized: Vec<String> = keys
                    .iter()
                    .map(|k| k.trim().to_string())
                    .filter(|k| !k.is_empty())
                    .collect();
                if normalized.is_empty() {
                    return Err(Error::config(
                        "redis source 'keys' contains only empty strings",
                    ));
                }
                KeyConfig::Multi(normalized)
            }
            (Some(_), Some(_)) => {
                return Err(Error::config(
                    "redis source cannot have both 'key' and 'keys' specified",
                ));
            }
            (None, None) => {
                return Err(Error::config(
                    "redis source requires either 'key' or 'keys' in config",
                ));
            }
        };

        self.mode = self.mode.trim().to_lowercase();
        let mode = match self.mode.as_str() {
            "poll" => RedisReadMode::Poll,
            "oneshot" => RedisReadMode::Oneshot,
            other => {
                return Err(Error::config(format!(
                    "redis source has unsupported 'mode': {} (expected 'poll' or 'oneshot')",
                    other
                )));
            }
        };

        if mode == RedisReadMode::Poll && self.schedule.is_none() && self.interval.is_zero() {
            return Err(Error::config(
                "redis source requires 'interval' to be > 0 in poll mode",
            ));
        }

        if mode == RedisReadMode::Oneshot && self.schedule.is_some() {
            return Err(Error::config(
                "redis source does not support 'schedule' in oneshot mode",
            ));
        }

        Ok((mode, key_config))
    }

    fn parse_schedule(&self) -> Result<Option<Schedule>> {
        let Some(ref schedule) = self.schedule else {
            return Ok(None);
        };
        let normalized = normalize_schedule(schedule);
        Schedule::from_str(&normalized)
            .map(Some)
            .map_err(|e| Error::config(format!("redis source has invalid 'schedule': {}", e)))
    }
}

fn normalize_schedule(schedule: &str) -> String {
    if schedule.split_whitespace().count() == 5 {
        format!("0 {}", schedule)
    } else {
        schedule.to_string()
    }
}

/// Redis source that polls keys and emits their values
#[derive(Debug)]
pub struct RedisSource {
    id: String,
    config: RedisSourceConfig,
    mode: RedisReadMode,
    key_config: KeyConfig,
    client: redis::Client,
    schedule: Option<Schedule>,
}

impl RedisSource {
    /// Create a new Redis source
    pub fn new(id: impl Into<String>, config: RedisSourceConfig) -> Result<Self> {
        let id = id.into();
        let mut config = config;
        let (mode, key_config) = config.validate_and_normalize()?;
        let schedule = config.parse_schedule()?;

        let client = redis::Client::open(config.url.clone())
            .map_err(|e| Error::config(format!("redis source has invalid 'url': {}", e)))?;

        Ok(Self {
            id,
            config,
            mode,
            key_config,
            client,
            schedule,
        })
    }

    async fn connect(&self) -> Result<ConnectionManager> {
        ConnectionManager::new(self.client.clone())
            .await
            .map_err(|e| Error::source(format!("Failed to connect to redis: {}", e)))
    }

    fn parse_value(&self, raw: String) -> serde_json::Value {
        if self.config.parse_json {
            serde_json::from_str(&raw).unwrap_or(serde_json::Value::String(raw))
        } else {
            serde_json::Value::String(raw)
        }
    }

    /// Fetch a single key and send as message
    async fn fetch_single_and_send(
        &self,
        conn: &mut ConnectionManager,
        sender: &MessageSender,
        key: &str,
    ) -> Result<bool> {
        let value: Option<String> = conn
            .get(key)
            .await
            .map_err(|e| Error::source(format!("redis GET failed: {}", e)))?;

        let Some(raw) = value else {
            tracing::debug!(
                source_id = %self.id,
                key = %key,
                "Redis key missing"
            );
            return Ok(true);
        };

        let payload = serde_json::json!({
            "key": key,
            "value": self.parse_value(raw),
        });

        let message: SharedMessage = Arc::new(Message::new(&self.id, payload));
        if sender.send(message).is_err() {
            tracing::debug!(source_id = %self.id, "No active subscribers, stopping source");
            return Ok(false);
        }

        Ok(true)
    }

    /// Fetch multiple keys using MGET and send as a single message
    async fn fetch_multi_and_send(
        &self,
        conn: &mut ConnectionManager,
        sender: &MessageSender,
        keys: &[String],
    ) -> Result<bool> {
        let values: Vec<Option<String>> = conn
            .mget(keys)
            .await
            .map_err(|e| Error::source(format!("redis MGET failed: {}", e)))?;

        // Build a map of key -> value
        let mut payload = serde_json::Map::new();
        for (key, value) in keys.iter().zip(values.into_iter()) {
            if let Some(raw) = value {
                payload.insert(key.clone(), self.parse_value(raw));
            } else {
                tracing::debug!(
                    source_id = %self.id,
                    key = %key,
                    "Redis key missing"
                );
                // Include null for missing keys
                payload.insert(key.clone(), serde_json::Value::Null);
            }
        }

        if payload.values().all(|v| v.is_null()) {
            tracing::debug!(
                source_id = %self.id,
                "All Redis keys missing"
            );
            return Ok(true);
        }

        let message: SharedMessage =
            Arc::new(Message::new(&self.id, serde_json::Value::Object(payload)));
        if sender.send(message).is_err() {
            tracing::debug!(source_id = %self.id, "No active subscribers, stopping source");
            return Ok(false);
        }

        Ok(true)
    }

    /// Fetch and send based on key configuration
    async fn fetch_and_send(
        &self,
        conn: &mut ConnectionManager,
        sender: &MessageSender,
    ) -> Result<bool> {
        match &self.key_config {
            KeyConfig::Single(key) => self.fetch_single_and_send(conn, sender, key).await,
            KeyConfig::Multi(keys) => self.fetch_multi_and_send(conn, sender, keys).await,
        }
    }
}

#[async_trait]
impl Source for RedisSource {
    fn id(&self) -> &str {
        &self.id
    }

    async fn run(
        &self,
        sender: MessageSender,
        mut shutdown: broadcast::Receiver<()>,
    ) -> Result<()> {
        let key_info = match &self.key_config {
            KeyConfig::Single(k) => k.clone(),
            KeyConfig::Multi(keys) => format!("{} keys", keys.len()),
        };

        tracing::info!(
            source_id = %self.id,
            mode = ?self.mode,
            keys = %key_info,
            schedule = ?self.config.schedule,
            "Redis source started"
        );

        let mut conn = self.connect().await?;

        match self.mode {
            RedisReadMode::Oneshot => match self.fetch_and_send(&mut conn, &sender).await {
                Ok(_) => {}
                Err(e) => {
                    tracing::warn!(
                        source_id = %self.id,
                        error = %e,
                        "Redis fetch failed"
                    );
                    sender.report_error(&e.to_string());
                }
            },
            RedisReadMode::Poll => {
                if let Some(ref schedule) = self.schedule {
                    loop {
                        let now = Local::now();
                        let next = schedule.upcoming(Local).next().ok_or_else(|| {
                            Error::source("Redis schedule produced no future dates")
                        })?;
                        let delay = (next - now).to_std().map_err(|e| {
                            Error::source(format!("Redis schedule delay error: {}", e))
                        })?;

                        tracing::debug!(
                            source_id = %self.id,
                            next_run = %next,
                            delay = ?delay,
                            "Redis source scheduled run"
                        );

                        tokio::select! {
                            biased;
                            _ = shutdown.recv() => {
                                tracing::info!(source_id = %self.id, "Redis source shutting down");
                                break;
                            }
                            _ = tokio::time::sleep(delay) => {
                                match self.fetch_and_send(&mut conn, &sender).await {
                                    Ok(true) => {}
                                    Ok(false) => break, // No subscribers
                                    Err(e) => {
                                        tracing::warn!(
                                            source_id = %self.id,
                                            error = %e,
                                            "Redis fetch failed, will retry on next schedule"
                                        );
                                        sender.report_error(&e.to_string());
                                    }
                                }
                            }
                        }
                    }

                    return Ok(());
                }

                let mut interval = tokio::time::interval(self.config.interval);
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                interval.tick().await;

                loop {
                    tokio::select! {
                        biased;
                        _ = shutdown.recv() => {
                            tracing::info!(source_id = %self.id, "Redis source shutting down");
                            break;
                        }
                        _ = interval.tick() => {
                            match self.fetch_and_send(&mut conn, &sender).await {
                                Ok(true) => {}
                                Ok(false) => break, // No subscribers
                                Err(e) => {
                                    tracing::warn!(
                                        source_id = %self.id,
                                        error = %e,
                                        "Redis fetch failed, will retry on next interval"
                                    );
                                    sender.report_error(&e.to_string());
                                }
                            }
                        }
                    }
                }
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_redis_source_config_single_key() {
        let mut config = RedisSourceConfig {
            url: "redis://localhost:6379/0".to_string(),
            key: Some("test".to_string()),
            keys: None,
            interval: Duration::from_secs(5),
            schedule: None,
            mode: "poll".to_string(),
            parse_json: true,
        };

        let (mode, key_config) = config.validate_and_normalize().unwrap();
        assert_eq!(mode, RedisReadMode::Poll);
        assert!(matches!(key_config, KeyConfig::Single(_)));
    }

    #[test]
    fn test_redis_source_config_multi_keys() {
        let mut config = RedisSourceConfig {
            url: "redis://localhost:6379/0".to_string(),
            key: None,
            keys: Some(vec!["key1".to_string(), "key2".to_string()]),
            interval: Duration::from_secs(5),
            schedule: None,
            mode: "poll".to_string(),
            parse_json: true,
        };

        let (mode, key_config) = config.validate_and_normalize().unwrap();
        assert_eq!(mode, RedisReadMode::Poll);
        match key_config {
            KeyConfig::Multi(keys) => {
                assert_eq!(keys.len(), 2);
                assert_eq!(keys[0], "key1");
                assert_eq!(keys[1], "key2");
            }
            _ => panic!("Expected Multi key config"),
        }
    }

    #[test]
    fn test_redis_source_config_both_key_and_keys_error() {
        let mut config = RedisSourceConfig {
            url: "redis://localhost:6379/0".to_string(),
            key: Some("single".to_string()),
            keys: Some(vec!["key1".to_string()]),
            interval: Duration::from_secs(5),
            schedule: None,
            mode: "poll".to_string(),
            parse_json: true,
        };

        let err = config.validate_and_normalize().unwrap_err();
        assert!(err.to_string().contains("cannot have both"));
    }

    #[test]
    fn test_redis_source_config_no_key_error() {
        let mut config = RedisSourceConfig {
            url: "redis://localhost:6379/0".to_string(),
            key: None,
            keys: None,
            interval: Duration::from_secs(5),
            schedule: None,
            mode: "poll".to_string(),
            parse_json: true,
        };

        let err = config.validate_and_normalize().unwrap_err();
        assert!(err.to_string().contains("requires either 'key' or 'keys'"));
    }

    #[test]
    fn test_redis_source_config_invalid_mode() {
        let mut config = RedisSourceConfig {
            url: "redis://localhost:6379/0".to_string(),
            key: Some("test".to_string()),
            keys: None,
            interval: Duration::from_secs(5),
            schedule: None,
            mode: "invalid".to_string(),
            parse_json: true,
        };

        let err = config.validate_and_normalize().unwrap_err();
        assert!(
            err.to_string()
                .contains("redis source has unsupported 'mode'")
        );
    }

    #[test]
    fn test_redis_source_config_rejects_schedule_in_oneshot() {
        let mut config = RedisSourceConfig {
            url: "redis://localhost:6379/0".to_string(),
            key: Some("test".to_string()),
            keys: None,
            interval: Duration::from_secs(5),
            schedule: Some("0 0 * * *".to_string()),
            mode: "oneshot".to_string(),
            parse_json: true,
        };

        let err = config.validate_and_normalize().unwrap_err();
        assert!(err.to_string().contains("schedule"));
    }

    #[test]
    fn test_redis_source_config_rejects_invalid_schedule() {
        let config = RedisSourceConfig {
            url: "redis://localhost:6379/0".to_string(),
            key: Some("test".to_string()),
            keys: None,
            interval: Duration::from_secs(5),
            schedule: Some("invalid-cron".to_string()),
            mode: "poll".to_string(),
            parse_json: true,
        };

        let result = RedisSource::new("test", config);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("schedule"));
    }

    #[test]
    fn test_redis_source_config_empty_url_error() {
        let mut config = RedisSourceConfig {
            url: "  ".to_string(),
            key: Some("test".to_string()),
            keys: None,
            interval: Duration::from_secs(5),
            schedule: None,
            mode: "poll".to_string(),
            parse_json: true,
        };

        let err = config.validate_and_normalize().unwrap_err();
        assert!(err.to_string().contains("requires 'url'"));
    }

    #[test]
    fn test_redis_source_config_empty_key_error() {
        let mut config = RedisSourceConfig {
            url: "redis://localhost:6379/0".to_string(),
            key: Some("  ".to_string()),
            keys: None,
            interval: Duration::from_secs(5),
            schedule: None,
            mode: "poll".to_string(),
            parse_json: true,
        };

        let err = config.validate_and_normalize().unwrap_err();
        assert!(err.to_string().contains("non-empty 'key'"));
    }

    #[test]
    fn test_redis_source_config_empty_keys_list_error() {
        let mut config = RedisSourceConfig {
            url: "redis://localhost:6379/0".to_string(),
            key: None,
            keys: Some(vec![]),
            interval: Duration::from_secs(5),
            schedule: None,
            mode: "poll".to_string(),
            parse_json: true,
        };

        let err = config.validate_and_normalize().unwrap_err();
        assert!(err.to_string().contains("non-empty 'keys' list"));
    }

    #[test]
    fn test_redis_source_config_keys_with_only_whitespace_error() {
        let mut config = RedisSourceConfig {
            url: "redis://localhost:6379/0".to_string(),
            key: None,
            keys: Some(vec!["  ".to_string(), "".to_string()]),
            interval: Duration::from_secs(5),
            schedule: None,
            mode: "poll".to_string(),
            parse_json: true,
        };

        let err = config.validate_and_normalize().unwrap_err();
        assert!(err.to_string().contains("only empty strings"));
    }

    #[test]
    fn test_redis_source_config_oneshot_mode() {
        let mut config = RedisSourceConfig {
            url: "redis://localhost:6379/0".to_string(),
            key: Some("test".to_string()),
            keys: None,
            interval: Duration::ZERO, // oneshot mode allows zero interval
            schedule: None,
            mode: "oneshot".to_string(),
            parse_json: true,
        };

        let (mode, key_config) = config.validate_and_normalize().unwrap();
        assert_eq!(mode, RedisReadMode::Oneshot);
        assert!(matches!(key_config, KeyConfig::Single(_)));
    }

    #[test]
    fn test_redis_source_config_poll_zero_interval_error() {
        let mut config = RedisSourceConfig {
            url: "redis://localhost:6379/0".to_string(),
            key: Some("test".to_string()),
            keys: None,
            interval: Duration::ZERO,
            schedule: None,
            mode: "poll".to_string(),
            parse_json: true,
        };

        let err = config.validate_and_normalize().unwrap_err();
        assert!(err.to_string().contains("interval"));
    }

    #[test]
    fn test_normalize_schedule_adds_seconds() {
        // 5-part cron should get "0 " prefix
        let result = normalize_schedule("0 * * * *");
        assert_eq!(result, "0 0 * * * *");

        // 6-part cron should remain unchanged
        let result = normalize_schedule("30 0 * * * *");
        assert_eq!(result, "30 0 * * * *");
    }

    #[test]
    fn test_redis_source_config_valid_schedule() {
        let config = RedisSourceConfig {
            url: "redis://localhost:6379/0".to_string(),
            key: Some("test".to_string()),
            keys: None,
            interval: Duration::ZERO,
            schedule: Some("0 0 * * *".to_string()),
            mode: "poll".to_string(),
            parse_json: true,
        };

        let result = RedisSource::new("test", config);
        assert!(result.is_ok());
    }

    #[test]
    fn test_redis_source_parse_value_json() {
        let config = RedisSourceConfig {
            url: "redis://localhost:6379/0".to_string(),
            key: Some("test".to_string()),
            keys: None,
            interval: Duration::from_secs(5),
            schedule: None,
            mode: "oneshot".to_string(),
            parse_json: true,
        };
        let source = RedisSource::new("test", config).unwrap();

        // Valid JSON
        let value = source.parse_value(r#"{"key": "value"}"#.to_string());
        assert!(value.is_object());
        assert_eq!(value["key"], "value");

        // JSON array
        let value = source.parse_value(r#"[1, 2, 3]"#.to_string());
        assert!(value.is_array());

        // JSON number
        let value = source.parse_value("42".to_string());
        assert_eq!(value, 42);

        // Invalid JSON falls back to string
        let value = source.parse_value("not json".to_string());
        assert_eq!(value, "not json");
    }

    #[test]
    fn test_redis_source_parse_value_no_json() {
        let config = RedisSourceConfig {
            url: "redis://localhost:6379/0".to_string(),
            key: Some("test".to_string()),
            keys: None,
            interval: Duration::from_secs(5),
            schedule: None,
            mode: "oneshot".to_string(),
            parse_json: false,
        };
        let source = RedisSource::new("test", config).unwrap();

        // Even valid JSON should be treated as string
        let value = source.parse_value(r#"{"key": "value"}"#.to_string());
        assert!(value.is_string());
        assert_eq!(value.as_str().unwrap(), r#"{"key": "value"}"#);
    }

    #[test]
    fn test_redis_source_config_mode_normalization() {
        let mut config = RedisSourceConfig {
            url: "redis://localhost:6379/0".to_string(),
            key: Some("test".to_string()),
            keys: None,
            interval: Duration::from_secs(5),
            schedule: None,
            mode: "  POLL  ".to_string(), // uppercase with whitespace
            parse_json: true,
        };

        let (mode, _) = config.validate_and_normalize().unwrap();
        assert_eq!(mode, RedisReadMode::Poll);
    }

    #[test]
    fn test_redis_source_default_values() {
        assert_eq!(default_interval(), Duration::from_secs(5));
        assert_eq!(default_mode(), "poll");
        assert!(default_parse_json());
    }
}

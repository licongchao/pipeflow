//! Redis source for polling a key via GET
//!
//! Fetches a key on a configurable interval and emits its value as JSON.
//! Values are parsed as JSON when possible, otherwise emitted as strings.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use redis::AsyncCommands;
use redis::aio::ConnectionManager;
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;

use crate::error::{Error, Result};
use crate::message::{Message, SharedMessage};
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
    /// Key to fetch
    pub key: String,
    /// Fetch interval in poll mode
    #[serde(default = "default_interval", with = "humantime_serde")]
    pub interval: Duration,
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

impl RedisSourceConfig {
    fn validate_and_normalize(&mut self) -> Result<RedisReadMode> {
        if self.url.trim().is_empty() {
            return Err(Error::config("redis source requires 'url' in config"));
        }
        self.key = self.key.trim().to_string();
        if self.key.is_empty() {
            return Err(Error::config("redis source requires non-empty 'key'"));
        }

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

        if mode == RedisReadMode::Poll && self.interval.is_zero() {
            return Err(Error::config(
                "redis source requires 'interval' to be > 0 in poll mode",
            ));
        }

        Ok(mode)
    }
}

/// Redis source that polls a key and emits its value
#[derive(Debug)]
pub struct RedisSource {
    id: String,
    config: RedisSourceConfig,
    mode: RedisReadMode,
    client: redis::Client,
}

impl RedisSource {
    /// Create a new Redis source
    pub fn new(id: impl Into<String>, config: RedisSourceConfig) -> Result<Self> {
        let id = id.into();
        let mut config = config;
        let mode = config.validate_and_normalize()?;

        let client = redis::Client::open(config.url.clone())
            .map_err(|e| Error::config(format!("redis source has invalid 'url': {}", e)))?;

        Ok(Self {
            id,
            config,
            mode,
            client,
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

    async fn fetch_and_send(
        &self,
        conn: &mut ConnectionManager,
        sender: &MessageSender,
    ) -> Result<bool> {
        let value: Option<String> = conn
            .get(&self.config.key)
            .await
            .map_err(|e| Error::source(format!("redis GET failed: {}", e)))?;

        let Some(raw) = value else {
            tracing::debug!(
                source_id = %self.id,
                key = %self.config.key,
                "Redis key missing"
            );
            return Ok(true);
        };

        let payload = serde_json::json!({
            "key": self.config.key.clone(),
            "value": self.parse_value(raw),
        });

        let message: SharedMessage = Arc::new(Message::new(&self.id, payload));
        if sender.send(message).is_err() {
            tracing::debug!(source_id = %self.id, "No active subscribers, stopping source");
            return Ok(false);
        }

        Ok(true)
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
        tracing::info!(
            source_id = %self.id,
            mode = ?self.mode,
            key = %self.config.key,
            "Redis source started"
        );

        let mut conn = self.connect().await?;

        match self.mode {
            RedisReadMode::Oneshot => {
                let _ = self.fetch_and_send(&mut conn, &sender).await?;
            }
            RedisReadMode::Poll => {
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
                            if !self.fetch_and_send(&mut conn, &sender).await? {
                                break;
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
    fn test_redis_source_config_validation() {
        let mut config = RedisSourceConfig {
            url: "redis://localhost:6379/0".to_string(),
            key: "test".to_string(),
            interval: Duration::from_secs(5),
            mode: "poll".to_string(),
            parse_json: true,
        };

        let mode = config.validate_and_normalize().unwrap();
        assert_eq!(mode, RedisReadMode::Poll);

        config.mode = "oneshot".to_string();
        let mode = config.validate_and_normalize().unwrap();
        assert_eq!(mode, RedisReadMode::Oneshot);
    }

    #[test]
    fn test_redis_source_config_invalid_mode() {
        let mut config = RedisSourceConfig {
            url: "redis://localhost:6379/0".to_string(),
            key: "test".to_string(),
            interval: Duration::from_secs(5),
            mode: "invalid".to_string(),
            parse_json: true,
        };

        let err = config.validate_and_normalize().unwrap_err();
        assert!(
            err.to_string()
                .contains("redis source has unsupported 'mode'")
        );
    }
}

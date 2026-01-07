//! HTTP client source for polling APIs
//!
//! Periodically fetches data from an HTTP endpoint and emits it as messages.

use std::collections::HashMap;
use std::net::IpAddr;
use std::time::Duration;

use async_trait::async_trait;
use reqwest::Client;
use reqwest::Url;
use tokio::sync::broadcast;
use tokio::sync::mpsc::Sender;

use crate::error::{Error, Result};
use crate::message::Message;
use crate::source::Source;

/// Configuration for the HTTP client source
#[derive(Debug, Clone)]
pub struct HttpClientConfig {
    /// Target URL to poll
    pub url: String,
    /// Polling interval in seconds
    pub interval_secs: u64,
    /// HTTP method (GET, POST, etc.)
    pub method: String,
    /// Optional request headers
    pub headers: HashMap<String, String>,
}

impl Default for HttpClientConfig {
    fn default() -> Self {
        Self {
            url: String::new(),
            interval_secs: 60,
            method: "GET".to_string(),
            headers: HashMap::new(),
        }
    }
}

/// HTTP client source that polls an API endpoint
#[derive(Debug)]
pub struct HttpClientSource {
    id: String,
    config: HttpClientConfig,
    #[allow(dead_code)]
    client: Client,
}

impl HttpClientSource {
    /// Create a new HTTP client source
    pub fn new(id: impl Into<String>, config: HttpClientConfig) -> Result<Self> {
        if config.url.is_empty() {
            return Err(Error::config("http_client source requires 'url' in config"));
        }

        // NOTE: reqwest honors HTTP(S)_PROXY env vars by default. In some developer/CI
        // environments, that can accidentally route loopback (127.0.0.1/localhost)
        // requests through a proxy and break local integration tests.
        //
        // We only bypass proxies for loopback destinations; non-loopback URLs keep
        // default proxy behavior.
        let bypass_proxy = Url::parse(&config.url)
            .ok()
            .and_then(|u| u.host_str().map(|h| h.to_string()))
            .is_some_and(|host| {
                if host.eq_ignore_ascii_case("localhost") {
                    return true;
                }
                host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
            });

        let mut builder = Client::builder().timeout(Duration::from_secs(30));
        if bypass_proxy {
            builder = builder.no_proxy();
        }

        let client = builder
            .build()
            .map_err(|e| Error::source(format!("Failed to create HTTP client: {}", e)))?;

        Ok(Self {
            id: id.into(),
            config,
            client,
        })
    }

    /// Parse configuration from a HashMap
    pub fn from_config(
        id: impl Into<String>,
        config: &HashMap<String, serde_yaml::Value>,
    ) -> Result<Self> {
        let url = config
            .get("url")
            .and_then(|v| v.as_str())
            .map(String::from)
            .ok_or_else(|| Error::config("http_client source requires 'url' in config"))?;

        let interval_secs = config
            .get("interval")
            .and_then(|v| v.as_u64())
            .unwrap_or(60);

        let method = config
            .get("method")
            .and_then(|v| v.as_str())
            .unwrap_or("GET")
            .to_uppercase();

        let headers = config
            .get("headers")
            .and_then(|v| v.as_mapping())
            .map(|m| {
                m.iter()
                    .filter_map(|(k, v)| {
                        let key = k.as_str()?.to_string();
                        let val = v.as_str()?.to_string();
                        Some((key, val))
                    })
                    .collect()
            })
            .unwrap_or_default();

        Self::new(
            id,
            HttpClientConfig {
                url,
                interval_secs,
                method,
                headers,
            },
        )
    }

    /// Execute an HTTP request and return the response as JSON
    async fn fetch(&self) -> Result<serde_json::Value> {
        let mut request = match self.config.method.as_str() {
            "GET" => self.client.get(&self.config.url),
            "POST" => self.client.post(&self.config.url),
            "PUT" => self.client.put(&self.config.url),
            "DELETE" => self.client.delete(&self.config.url),
            other => {
                return Err(Error::source(format!("Unsupported HTTP method: {}", other)));
            }
        };

        // Add custom headers
        for (key, value) in &self.config.headers {
            request = request.header(key, value);
        }

        let response = request
            .send()
            .await
            .map_err(|e| Error::source(format!("HTTP request failed: {}", e)))?;

        let status = response.status();
        if !status.is_success() {
            return Err(Error::source(format!(
                "HTTP request returned status {}",
                status
            )));
        }

        response
            .json()
            .await
            .map_err(|e| Error::source(format!("Failed to parse response as JSON: {}", e)))
    }
}

#[async_trait]
impl Source for HttpClientSource {
    fn id(&self) -> &str {
        &self.id
    }

    async fn run(
        &self,
        sender: Sender<Message>,
        mut shutdown: broadcast::Receiver<()>,
    ) -> Result<()> {
        tracing::info!(
            source_id = %self.id,
            url = %self.config.url,
            interval_secs = %self.config.interval_secs,
            "HTTP client source started"
        );

        // Perform immediate first fetch before entering the interval loop
        match self.fetch().await {
            Ok(payload) => {
                let message = Message::new(&self.id, payload);
                if let Err(e) = sender.send(message).await {
                    tracing::error!(
                        source_id = %self.id,
                        error = %e,
                        "Failed to send message downstream"
                    );
                    return Ok(());
                }
                tracing::debug!(source_id = %self.id, "Initial fetch completed and sent");
            }
            Err(e) => {
                tracing::warn!(
                    source_id = %self.id,
                    error = %e,
                    "Initial HTTP fetch failed, will continue with interval polling"
                );
            }
        }

        // Set up interval for subsequent fetches
        let mut interval = tokio::time::interval(Duration::from_secs(self.config.interval_secs));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // Skip the first tick since we already did an immediate fetch
        interval.tick().await;

        loop {
            tokio::select! {
                biased;

                _ = shutdown.recv() => {
                    tracing::info!(source_id = %self.id, "HTTP client source shutting down");
                    break;
                }

                _ = interval.tick() => {
                    match self.fetch().await {
                        Ok(payload) => {
                            let message = Message::new(&self.id, payload);
                            if let Err(e) = sender.send(message).await {
                                tracing::error!(
                                    source_id = %self.id,
                                    error = %e,
                                    "Failed to send message downstream"
                                );
                                break;
                            }
                            tracing::debug!(source_id = %self.id, "Fetched and sent message");
                        }
                        Err(e) => {
                            tracing::warn!(
                                source_id = %self.id,
                                error = %e,
                                "HTTP fetch failed, will retry on next interval"
                            );
                            // Continue polling despite errors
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
    fn test_config_default() {
        let cfg = HttpClientConfig::default();
        assert_eq!(cfg.interval_secs, 60);
        assert_eq!(cfg.method, "GET");
        assert!(cfg.headers.is_empty());
    }

    #[test]
    fn test_new_requires_url() {
        let cfg = HttpClientConfig::default();
        let result = HttpClientSource::new("test", cfg);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("url"));
    }

    #[test]
    fn test_new_with_valid_url() {
        let cfg = HttpClientConfig {
            url: "https://example.com".to_string(),
            ..Default::default()
        };
        let result = HttpClientSource::new("test", cfg);
        assert!(result.is_ok());
    }

    #[test]
    fn test_from_config_parses_url() {
        let mut config = HashMap::new();
        config.insert(
            "url".to_string(),
            serde_yaml::Value::String("https://api.example.com".to_string()),
        );

        let source = HttpClientSource::from_config("test_source", &config).unwrap();
        assert_eq!(source.config.url, "https://api.example.com");
        assert_eq!(source.config.interval_secs, 60); // default
    }

    #[test]
    fn test_from_config_parses_all_fields() {
        let mut config = HashMap::new();
        config.insert(
            "url".to_string(),
            serde_yaml::Value::String("https://api.example.com".to_string()),
        );
        config.insert("interval".to_string(), serde_yaml::Value::Number(10.into()));
        config.insert(
            "method".to_string(),
            serde_yaml::Value::String("post".to_string()),
        );

        let source = HttpClientSource::from_config("test", &config).unwrap();
        assert_eq!(source.config.interval_secs, 10);
        assert_eq!(source.config.method, "POST"); // normalized to uppercase
    }

    #[test]
    fn test_from_config_missing_url_errors() {
        let config = HashMap::new();
        let result = HttpClientSource::from_config("test", &config);
        assert!(result.is_err());
    }
}

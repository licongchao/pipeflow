//! HTTP client source for polling APIs
//!
//! Periodically fetches data from an HTTP endpoint and emits it as messages.

mod config;
mod request;
mod scheduler;

pub use config::{ExpectBodyConfig, HttpClientConfig, HttpClientEndpointConfig, RetryConfig};

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use cron::Schedule;
use tokio::sync::broadcast;

use crate::common::message::{Message, SharedMessage};
use crate::error::Result;
use crate::source::{MessageSender, Source};
use config::CompiledExpectBody;
use request::{HttpClientEndpoint, HttpRequestor};
use scheduler::next_schedule_delay;

/// HTTP client source that polls an API endpoint
#[derive(Debug)]
pub struct HttpClientSource {
    id: String,
    config: HttpClientConfig,
    endpoints: Vec<HttpClientEndpoint>,
    schedule: Option<Schedule>,
    requestor: HttpRequestor,
}

impl HttpClientSource {
    /// Create a new HTTP client source
    pub fn new(id: impl Into<String>, config: HttpClientConfig) -> Result<Self> {
        let mut config = config;
        let parsed_urls = config.validate_and_normalize()?;
        let headers = config.build_headers()?;
        let schedule = config.parse_schedule()?;

        let mut endpoints = Vec::with_capacity(parsed_urls.len());
        for (name, parsed_url) in parsed_urls {
            endpoints.push(HttpClientEndpoint::new(name, parsed_url)?);
        }

        // Compile expect_body if configured
        let expect_body = config
            .expect_body
            .as_ref()
            .map(CompiledExpectBody::compile)
            .transpose()?;

        let id = id.into();
        let requestor = HttpRequestor::new(
            id.clone(),
            config.method.clone(),
            headers,
            config.expect_status.clone(),
            expect_body,
            config.error_body_limit,
        );

        Ok(Self {
            config,
            endpoints,
            schedule,
            id,
            requestor,
        })
    }

    /// Execute an HTTP request and return the response as JSON
    async fn fetch(&self, endpoint: &HttpClientEndpoint) -> Result<serde_json::Value> {
        self.requestor
            .fetch(endpoint, self.config.retry.as_ref())
            .await
    }

    /// Fetch data and send it downstream. Returns `false` if the channel is closed.
    async fn fetch_and_send(&self, sender: &MessageSender) -> bool {
        let mut batch = Vec::with_capacity(self.endpoints.len());
        for endpoint in &self.endpoints {
            match self.fetch(endpoint).await {
                Ok(payload) => batch.push((
                    endpoint.name.clone(),
                    endpoint.url.as_str().to_string(),
                    request::redact_url(&endpoint.url),
                    payload,
                )),
                Err(e) => {
                    let redacted_url = request::redact_url(&endpoint.url);
                    tracing::warn!(
                        source_id = %self.id,
                        url = %redacted_url,
                        name = %endpoint.name,
                        error = %e,
                        "HTTP fetch failed, will retry on next interval"
                    );
                    sender.report_error(&e.to_string());
                }
            }
        }

        let interval_tag = if self.schedule.is_some() {
            "".to_string()
        } else {
            humantime::format_duration(self.config.interval).to_string()
        };
        let schedule_tag = self
            .schedule
            .as_ref()
            .map(|s| s.to_string())
            .unwrap_or_default();

        for (name, url, redacted_url, payload) in batch {
            let message: SharedMessage = Arc::new(
                Message::new(&self.id, payload)
                    .with_tag("name", name.clone())
                    .with_tag("url", url.clone())
                    .with_tag("interval", interval_tag.clone())
                    .with_tag("schedule", schedule_tag.clone()),
            );
            if sender.send(message).is_err() {
                // `MessageSender::send` fails when there are no downstream targets.
                // In this engine, that typically means the pipeline has no sinks wired
                // (or all sinks have exited), so the safe default is to stop the source
                // to avoid useless polling.
                tracing::debug!(source_id = %self.id, "No active subscribers, stopping source");
                return false;
            }
            tracing::debug!(
                source_id = %self.id,
                url = %redacted_url,
                name = %name,
                "Fetched and sent message"
            );
        }
        true
    }
}

#[async_trait]
impl Source for HttpClientSource {
    fn id(&self) -> &str {
        &self.id
    }

    async fn run(
        &self,
        sender: MessageSender,
        mut shutdown: broadcast::Receiver<()>,
    ) -> Result<()> {
        // Warn if both schedule and interval are configured
        if self.schedule.is_some() {
            if self.endpoints.len() == 1 {
                tracing::info!(
                    source_id = %self.id,
                    url = %self.endpoints[0].url,
                    name = %self.endpoints[0].name,
                    schedule = ?self.config.schedule,
                    "HTTP client source started with schedule"
                );
            } else {
                tracing::info!(
                    source_id = %self.id,
                    url_count = self.endpoints.len(),
                    schedule = ?self.config.schedule,
                    "HTTP client source started with schedule"
                );
            }

            // interval is always present (has default), so we only warn if user explicitly
            // set a non-default interval alongside schedule
            if self.config.interval != Duration::from_secs(60) {
                tracing::warn!(
                    source_id = %self.id,
                    interval = ?self.config.interval,
                    "Both 'schedule' and 'interval' configured; 'interval' will be ignored, using 'schedule'"
                );
            }
        } else if self.endpoints.len() == 1 {
            tracing::info!(
                source_id = %self.id,
                url = %self.endpoints[0].url,
                name = %self.endpoints[0].name,
                interval = ?self.config.interval,
                "HTTP client source started with interval"
            );
        } else {
            tracing::info!(
                source_id = %self.id,
                url_count = self.endpoints.len(),
                interval = ?self.config.interval,
                "HTTP client source started with interval"
            );
        }

        if let Some(ref schedule) = self.schedule {
            loop {
                let (next, delay) = next_schedule_delay(schedule)?;

                tracing::debug!(
                    source_id = %self.id,
                    next_run = %next,
                    delay = ?delay,
                    "HTTP client source scheduled run"
                );

                tokio::select! {
                    biased;

                    _ = shutdown.recv() => {
                        tracing::info!(source_id = %self.id, "HTTP client source shutting down");
                        break;
                    }

                    _ = tokio::time::sleep(delay) => {
                        if !self.fetch_and_send(&sender).await {
                            break;
                        }
                    }
                }
            }

            return Ok(());
        }

        // Perform immediate first fetch before entering the interval loop
        if !self.fetch_and_send(&sender).await {
            return Ok(());
        }

        // Set up interval for subsequent fetches
        let mut interval = tokio::time::interval(self.config.interval);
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
                    if !self.fetch_and_send(&sender).await {
                        break;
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
    use crate::common::http::AuthConfig;
    use crate::common::message::SharedMessage;
    use crate::source::{TargetKind, TargetSender};
    use futures::FutureExt;
    use std::collections::HashMap;
    use std::time::Instant;
    use tokio::sync::mpsc;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn test_sender(capacity: usize) -> (MessageSender, mpsc::Receiver<SharedMessage>) {
        let (tx, rx) = mpsc::channel(capacity);
        let sender = MessageSender::new(
            vec![TargetSender {
                id: "out".to_string(),
                kind: TargetKind::Sink,
                sender: tx,
            }],
            None,
        );
        (sender, rx)
    }

    async fn start_mock_server() -> Option<MockServer> {
        let result = std::panic::AssertUnwindSafe(MockServer::start())
            .catch_unwind()
            .await;
        match result {
            Ok(server) => Some(server),
            Err(_) => {
                eprintln!("Skipping HTTP client test: mock server failed to bind");
                None
            }
        }
    }

    fn endpoint(name: &str, url: impl Into<String>) -> HttpClientEndpointConfig {
        HttpClientEndpointConfig {
            name: name.to_string(),
            url: url.into(),
        }
    }

    fn single_endpoint(url: impl Into<String>) -> Vec<HttpClientEndpointConfig> {
        vec![endpoint("default", url)]
    }

    #[test]
    fn test_config_default() {
        let cfg = HttpClientConfig::default();
        assert_eq!(cfg.interval, Duration::from_secs(60));
        assert!(cfg.schedule.is_none());
        assert!(cfg.urls.is_empty());
        assert_eq!(cfg.method, "GET");
        assert!(cfg.headers.is_empty());
        assert_eq!(cfg.error_body_limit, 2048);
    }

    #[test]
    fn test_new_requires_urls() {
        let cfg = HttpClientConfig::default();
        let result = HttpClientSource::new("test", cfg);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("urls"));
    }

    #[test]
    fn test_new_accepts_urls() {
        let cfg = HttpClientConfig {
            urls: single_endpoint("https://example.com".to_string()),
            ..Default::default()
        };
        let result = HttpClientSource::new("test", cfg);
        assert!(result.is_ok());
    }

    #[test]
    fn test_new_rejects_empty_urls() {
        let cfg = HttpClientConfig {
            urls: vec![],
            ..Default::default()
        };
        let result = HttpClientSource::new("test", cfg);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("urls"));
    }

    #[test]
    fn test_new_with_valid_urls() {
        let cfg = HttpClientConfig {
            urls: single_endpoint("https://example.com".to_string()),
            ..Default::default()
        };
        let result = HttpClientSource::new("test", cfg);
        assert!(result.is_ok());
    }

    #[test]
    fn test_new_normalizes_method() {
        let cfg = HttpClientConfig {
            urls: single_endpoint("https://example.com".to_string()),
            method: "post".to_string(),
            ..Default::default()
        };
        let source = HttpClientSource::new("test", cfg).unwrap();
        assert_eq!(source.config.method, "POST");
    }

    #[test]
    fn test_new_rejects_interval_zero() {
        let cfg = HttpClientConfig {
            urls: single_endpoint("https://example.com".to_string()),
            interval: Duration::ZERO,
            ..Default::default()
        };
        let result = HttpClientSource::new("test", cfg);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("interval"));
    }

    #[test]
    fn test_new_rejects_invalid_url() {
        let cfg = HttpClientConfig {
            urls: single_endpoint("http://".to_string()),
            ..Default::default()
        };
        let result = HttpClientSource::new("test", cfg);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("invalid"));
    }

    #[test]
    fn test_new_rejects_invalid_schedule() {
        let cfg = HttpClientConfig {
            urls: single_endpoint("https://example.com".to_string()),
            schedule: Some("not-a-cron".to_string()),
            ..Default::default()
        };
        let result = HttpClientSource::new("test", cfg);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("schedule"));
    }

    #[test]
    fn test_new_accepts_schedule() {
        let cfg = HttpClientConfig {
            urls: single_endpoint("https://example.com".to_string()),
            schedule: Some("0 0 * * *".to_string()),
            ..Default::default()
        };
        let result = HttpClientSource::new("test", cfg);
        assert!(result.is_ok());
    }

    #[test]
    fn test_new_rejects_unsupported_method() {
        let cfg = HttpClientConfig {
            urls: single_endpoint("https://example.com".to_string()),
            method: "PATCH".to_string(),
            ..Default::default()
        };
        let result = HttpClientSource::new("test", cfg);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("unsupported"));
    }

    #[test]
    fn test_new_rejects_empty_method() {
        let cfg = HttpClientConfig {
            urls: single_endpoint("https://example.com".to_string()),
            method: "".to_string(),
            ..Default::default()
        };
        let result = HttpClientSource::new("test", cfg);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("non-empty"));
    }

    #[test]
    fn test_new_rejects_whitespace_method() {
        let cfg = HttpClientConfig {
            urls: single_endpoint("https://example.com".to_string()),
            method: "   ".to_string(),
            ..Default::default()
        };
        let result = HttpClientSource::new("test", cfg);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("non-empty"));
    }

    #[test]
    fn test_new_rejects_invalid_header_name() {
        let mut headers = HashMap::new();
        headers.insert("Bad Header".to_string(), "x".to_string());
        let cfg = HttpClientConfig {
            urls: single_endpoint("https://example.com".to_string()),
            headers,
            ..Default::default()
        };
        let result = HttpClientSource::new("test", cfg);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("header name"));
    }

    #[test]
    fn test_new_rejects_invalid_header_value() {
        let mut headers = HashMap::new();
        headers.insert("X-Test".to_string(), "a\nb".to_string());
        let cfg = HttpClientConfig {
            urls: single_endpoint("https://example.com".to_string()),
            headers,
            ..Default::default()
        };
        let result = HttpClientSource::new("test", cfg);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("header value"));
    }

    #[test]
    fn test_new_rejects_error_body_limit_zero() {
        let cfg = HttpClientConfig {
            urls: single_endpoint("https://example.com".to_string()),
            error_body_limit: 0,
            ..Default::default()
        };
        let result = HttpClientSource::new("test", cfg);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("error_body_limit"));
    }

    #[test]
    fn test_config_deserialize_with_defaults() {
        let yaml = r#"
            urls:
              - name: "default"
                url: "https://api.example.com"
        "#;
        let cfg: HttpClientConfig = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(cfg.urls.len(), 1);
        assert_eq!(cfg.urls[0].name, "default");
        assert_eq!(cfg.urls[0].url, "https://api.example.com");
        assert_eq!(cfg.interval, Duration::from_secs(60));
        assert!(cfg.schedule.is_none());
        assert_eq!(cfg.method, "GET");
        assert!(cfg.headers.is_empty());
        assert_eq!(cfg.error_body_limit, 2048);
    }

    #[test]
    fn test_config_deserialize_urls_list() {
        let yaml = r#"
            urls:
              - name: "a"
                url: "https://api.example.com/a"
              - name: "b"
                url: "https://api.example.com/b"
        "#;
        let cfg: HttpClientConfig = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(cfg.urls.len(), 2);
        assert_eq!(cfg.urls[0].name, "a");
        assert_eq!(cfg.urls[0].url, "https://api.example.com/a");
        assert_eq!(cfg.urls[1].name, "b");
        assert_eq!(cfg.urls[1].url, "https://api.example.com/b");
    }

    #[test]
    fn test_config_deserialize_all_fields() {
        let yaml = r#"
            urls:
              - name: "default"
                url: "https://api.example.com"
            interval: "10s"
            schedule: "0 0 * * *"
            method: "POST"
            error_body_limit: 512
            headers:
              Authorization: "Bearer token"
              X-Custom: "value"
        "#;
        let cfg: HttpClientConfig = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(cfg.urls.len(), 1);
        assert_eq!(cfg.urls[0].name, "default");
        assert_eq!(cfg.urls[0].url, "https://api.example.com");
        assert_eq!(cfg.interval, Duration::from_secs(10));
        assert_eq!(cfg.schedule.as_deref(), Some("0 0 * * *"));
        assert_eq!(cfg.method, "POST");
        assert_eq!(cfg.error_body_limit, 512);
        assert_eq!(cfg.headers.get("Authorization").unwrap(), "Bearer token");
        assert_eq!(cfg.headers.get("X-Custom").unwrap(), "value");
    }

    #[test]
    fn test_config_deserialize_interval_duration_string() {
        let yaml = r#"
            urls:
              - name: "default"
                url: "https://api.example.com"
            interval: "5m"
        "#;
        let cfg: HttpClientConfig = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(cfg.interval, Duration::from_secs(5 * 60));
    }

    #[test]
    fn test_config_deserialize_interval_duration_string_seconds() {
        let yaml = r#"
            urls:
              - name: "default"
                url: "https://api.example.com"
            interval: "10s"
        "#;
        let cfg: HttpClientConfig = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(cfg.interval, Duration::from_secs(10));
    }

    #[test]
    fn test_config_deserialize_complex_duration() {
        let yaml = r#"
            urls:
              - name: "default"
                url: "https://api.example.com"
            interval: "1h 30m"
        "#;
        let cfg: HttpClientConfig = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(cfg.interval, Duration::from_secs(90 * 60));
    }

    #[tokio::test]
    async fn test_fetch_success() {
        let Some(mock_server) = start_mock_server().await else {
            return;
        };

        Mock::given(method("GET"))
            .and(path("/data"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "status": "ok",
                "value": 42
            })))
            .mount(&mock_server)
            .await;

        let config = HttpClientConfig {
            urls: single_endpoint(format!("{}/data", mock_server.uri())),
            ..Default::default()
        };

        let source = HttpClientSource::new("test", config).unwrap();
        let result = source.fetch(&source.endpoints[0]).await.unwrap();
        assert_eq!(result["status"], "ok");
        assert_eq!(result["value"], 42);
    }

    #[tokio::test]
    async fn test_fetch_multiple_urls() {
        let Some(mock_server) = start_mock_server().await else {
            return;
        };

        Mock::given(method("GET"))
            .and(path("/a"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "value": 1
            })))
            .mount(&mock_server)
            .await;

        Mock::given(method("GET"))
            .and(path("/b"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "value": 2
            })))
            .mount(&mock_server)
            .await;

        let config = HttpClientConfig {
            urls: vec![
                endpoint("a", format!("{}/a", mock_server.uri())),
                endpoint("b", format!("{}/b", mock_server.uri())),
            ],
            ..Default::default()
        };

        let source = HttpClientSource::new("test_multi", config).unwrap();
        let (sender, mut rx) = test_sender(2);

        source.fetch_and_send(&sender).await;

        let msg1 = rx.recv().await.unwrap();
        let msg2 = rx.recv().await.unwrap();
        let values = [
            msg1.payload["value"].as_i64().unwrap(),
            msg2.payload["value"].as_i64().unwrap(),
        ];
        let names = [
            msg1.meta.tags.get("name").cloned().unwrap_or_default(),
            msg2.meta.tags.get("name").cloned().unwrap_or_default(),
        ];
        assert!(values.contains(&1));
        assert!(values.contains(&2));
        assert!(msg1.meta.tags.contains_key("url"));
        assert!(msg2.meta.tags.contains_key("url"));
        assert!(msg1.meta.tags.contains_key("name"));
        assert!(msg2.meta.tags.contains_key("name"));
        assert!(names.iter().any(|name| name == "a"));
        assert!(names.iter().any(|name| name == "b"));
    }

    #[tokio::test]
    async fn test_fetch_error_status() {
        let Some(mock_server) = start_mock_server().await else {
            return;
        };

        Mock::given(method("GET"))
            .and(path("/error"))
            .respond_with(ResponseTemplate::new(500).set_body_string("Internal Server Error"))
            .mount(&mock_server)
            .await;

        let config = HttpClientConfig {
            urls: single_endpoint(format!("{}/error", mock_server.uri())),
            ..Default::default()
        };

        let source = HttpClientSource::new("test_source", config).unwrap();
        let result = source.fetch(&source.endpoints[0]).await;

        assert!(result.is_err());
        let error_msg = result.unwrap_err().to_string();
        assert!(error_msg.contains("returned status 500"));
        assert!(error_msg.contains("Internal Server Error"));
    }

    #[tokio::test]
    async fn test_fetch_invalid_json() {
        let Some(mock_server) = start_mock_server().await else {
            return;
        };

        Mock::given(method("GET"))
            .and(path("/invalid"))
            .respond_with(ResponseTemplate::new(200).set_body_string("not json"))
            .mount(&mock_server)
            .await;

        let config = HttpClientConfig {
            urls: single_endpoint(format!("{}/invalid", mock_server.uri())),
            ..Default::default()
        };

        let source = HttpClientSource::new("test_source", config).unwrap();
        let result = source.fetch(&source.endpoints[0]).await;

        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("Failed to parse response")
        );
    }

    #[tokio::test]
    async fn test_fetch_post_method() {
        let Some(mock_server) = start_mock_server().await else {
            return;
        };

        Mock::given(method("POST"))
            .and(path("/api"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "created": true
            })))
            .mount(&mock_server)
            .await;

        let config = HttpClientConfig {
            urls: single_endpoint(format!("{}/api", mock_server.uri())),
            method: "POST".to_string(),
            ..Default::default()
        };

        let source = HttpClientSource::new("test", config).unwrap();
        let result = source.fetch(&source.endpoints[0]).await.unwrap();
        assert_eq!(result["created"], true);
    }

    #[tokio::test]
    async fn test_fetch_put_method() {
        let Some(mock_server) = start_mock_server().await else {
            return;
        };

        Mock::given(method("PUT"))
            .and(path("/resource"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "updated": true
            })))
            .mount(&mock_server)
            .await;

        let config = HttpClientConfig {
            urls: single_endpoint(format!("{}/resource", mock_server.uri())),
            method: "PUT".to_string(),
            ..Default::default()
        };

        let source = HttpClientSource::new("test", config).unwrap();
        let result = source.fetch(&source.endpoints[0]).await.unwrap();
        assert_eq!(result["updated"], true);
    }

    #[tokio::test]
    async fn test_fetch_delete_method() {
        let Some(mock_server) = start_mock_server().await else {
            return;
        };

        Mock::given(method("DELETE"))
            .and(path("/resource/123"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "deleted": true
            })))
            .mount(&mock_server)
            .await;

        let config = HttpClientConfig {
            urls: single_endpoint(format!("{}/resource/123", mock_server.uri())),
            method: "DELETE".to_string(),
            ..Default::default()
        };

        let source = HttpClientSource::new("test", config).unwrap();
        let result = source.fetch(&source.endpoints[0]).await.unwrap();
        assert_eq!(result["deleted"], true);
    }

    #[tokio::test]
    async fn test_fetch_with_headers() {
        use wiremock::matchers::header;

        let Some(mock_server) = start_mock_server().await else {
            return;
        };

        Mock::given(method("GET"))
            .and(path("/auth"))
            .and(header("Authorization", "Bearer secret-token"))
            .and(header("X-Custom-Header", "custom-value"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "authenticated": true
            })))
            .mount(&mock_server)
            .await;

        let mut headers = HashMap::new();
        headers.insert(
            "Authorization".to_string(),
            "Bearer secret-token".to_string(),
        );
        headers.insert("X-Custom-Header".to_string(), "custom-value".to_string());

        let config = HttpClientConfig {
            urls: single_endpoint(format!("{}/auth", mock_server.uri())),
            headers,
            ..Default::default()
        };

        let source = HttpClientSource::new("test", config).unwrap();
        let result = source.fetch(&source.endpoints[0]).await.unwrap();
        assert_eq!(result["authenticated"], true);
    }

    #[tokio::test]
    async fn test_fetch_error_body_truncation() {
        let Some(mock_server) = start_mock_server().await else {
            return;
        };

        // Create a response body longer than error_body_limit
        let long_body = "x".repeat(3000);

        Mock::given(method("GET"))
            .and(path("/long-error"))
            .respond_with(ResponseTemplate::new(500).set_body_string(&long_body))
            .mount(&mock_server)
            .await;

        let config = HttpClientConfig {
            urls: single_endpoint(format!("{}/long-error", mock_server.uri())),
            error_body_limit: 64,
            ..Default::default()
        };

        let source = HttpClientSource::new("test", config).unwrap();
        let result = source.fetch(&source.endpoints[0]).await;

        assert!(result.is_err());
        let error_msg = result.unwrap_err().to_string();
        assert!(error_msg.contains("...(truncated)"));
        // Ensure we don't include the full 3000 chars
        assert!(error_msg.len() < 200);
    }

    #[tokio::test]
    async fn test_run_lifecycle() {
        let Some(mock_server) = start_mock_server().await else {
            return;
        };

        // Mock two successful responses
        Mock::given(method("GET"))
            .and(path("/stream"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({"tick": "tock"})),
            )
            .mount(&mock_server)
            .await;

        // Use a short interval for testing
        let config = HttpClientConfig {
            urls: single_endpoint(format!("{}/stream", mock_server.uri())),
            interval: Duration::from_millis(100),
            ..Default::default()
        };

        let source = HttpClientSource::new("test_stream", config).unwrap();
        let (tx, mut rx) = test_sender(10);
        let (shutdown_tx, shutdown_rx) = broadcast::channel(1);

        // Spawn the source task
        let source_handle = tokio::spawn(async move { source.run(tx, shutdown_rx).await });

        // Verify initial fetch message
        let msg = rx.recv().await.expect("Should receive initial message");
        assert_eq!(msg.payload["tick"], "tock");

        // Wait a bit to ensure we can receive another tick (optional, but good for robust testing)
        // With 100ms interval, we should get another one quickly.
        let msg2 = rx.recv().await.expect("Should receive second message");
        assert_eq!(msg2.payload["tick"], "tock");

        // Signal shutdown
        shutdown_tx.send(()).unwrap();

        // Ensure task finishes
        let _ = tokio::time::timeout(Duration::from_secs(1), source_handle)
            .await
            .expect("Source should shut down gracefully")
            .expect("Source task should succeed");
    }

    #[tokio::test]
    async fn test_interval_scheduling() {
        let Some(mock_server) = start_mock_server().await else {
            return;
        };

        Mock::given(method("GET"))
            .and(path("/data"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "status": "ok"
            })))
            .mount(&mock_server)
            .await;

        let config = HttpClientConfig {
            urls: single_endpoint(format!("{}/data", mock_server.uri())),
            interval: Duration::from_millis(200),
            ..Default::default()
        };

        let source = HttpClientSource::new("test_interval", config).unwrap();
        let (tx, mut rx) = test_sender(100);
        let (shutdown_tx, _) = broadcast::channel(1);
        let shutdown_rx = shutdown_tx.subscribe();

        let source_handle = tokio::spawn(async move { source.run(tx, shutdown_rx).await });

        let mut timestamps = Vec::new();

        // Collect 4 messages (approx 0s, 0.2s, 0.4s, 0.6s)
        // First message is immediate
        for _ in 0..4 {
            if let Ok(Some(_)) = tokio::time::timeout(Duration::from_secs(2), rx.recv()).await {
                timestamps.push(Instant::now());
            } else {
                break;
            }
        }

        let _ = shutdown_tx.send(());
        let _ = source_handle.await;

        assert_eq!(timestamps.len(), 4, "Should receive 4 messages");

        for i in 0..timestamps.len() - 1 {
            let diff = timestamps[i + 1].duration_since(timestamps[i]);
            assert!(
                diff >= Duration::from_millis(150),
                "Interval too short: {:?}",
                diff
            );
            assert!(
                diff <= Duration::from_millis(400),
                "Interval too long: {:?}",
                diff
            );
        }
    }

    #[tokio::test]
    async fn test_cron_scheduling() {
        let Some(mock_server) = start_mock_server().await else {
            return;
        };

        Mock::given(method("GET"))
            .and(path("/cron"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "status": "ok"
            })))
            .mount(&mock_server)
            .await;

        let config = HttpClientConfig {
            urls: single_endpoint(format!("{}/cron", mock_server.uri())),
            schedule: Some("* * * * * *".to_string()),
            ..Default::default()
        };

        let source = HttpClientSource::new("test_cron", config).unwrap();
        let (tx, mut rx) = test_sender(100);
        let (shutdown_tx, _) = broadcast::channel(1);
        let shutdown_rx = shutdown_tx.subscribe();

        let source_handle = tokio::spawn(async move { source.run(tx, shutdown_rx).await });

        let mut timestamps = Vec::new();

        // Collect 3 messages
        for _ in 0..3 {
            if let Ok(Some(_)) = tokio::time::timeout(Duration::from_secs(2), rx.recv()).await {
                timestamps.push(Instant::now());
            }
        }

        let _ = shutdown_tx.send(());
        let _ = source_handle.await;

        assert_eq!(timestamps.len(), 3, "Should receive 3 messages from cron");

        for i in 0..timestamps.len() - 1 {
            let diff = timestamps[i + 1].duration_since(timestamps[i]);
            assert!(
                diff >= Duration::from_millis(800),
                "Cron interval too short: {:?}",
                diff
            );
            assert!(
                diff <= Duration::from_millis(1500),
                "Cron interval too long: {:?}",
                diff
            );
        }
    }

    #[tokio::test]
    async fn test_fetch_with_auth() {
        use wiremock::matchers::header;

        let Some(mock_server) = start_mock_server().await else {
            return;
        };

        Mock::given(method("GET"))
            .and(path("/secure"))
            .and(header("Authorization", "Basic dXNlcjpwYXNz")) // user:pass
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "secure_data": true
            })))
            .mount(&mock_server)
            .await;

        let config = HttpClientConfig {
            urls: single_endpoint(format!("{}/secure", mock_server.uri())),
            auth: Some(AuthConfig::Basic {
                username: "user".to_string(),
                password: "pass".to_string(),
            }),
            ..Default::default()
        };

        let source = HttpClientSource::new("test", config).unwrap();
        let result = source.fetch(&source.endpoints[0]).await.unwrap();
        assert_eq!(result["secure_data"], true);
    }

    #[test]
    fn test_expect_status_validation() {
        // Empty list is rejected
        let cfg = HttpClientConfig {
            urls: single_endpoint("https://example.com".to_string()),
            expect_status: Some(vec![]),
            ..Default::default()
        };
        let result = HttpClientSource::new("test", cfg);
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("must not be empty")
        );

        // Invalid status code is rejected
        let cfg = HttpClientConfig {
            urls: single_endpoint("https://example.com".to_string()),
            expect_status: Some(vec![200, 1000]),
            ..Default::default()
        };
        let result = HttpClientSource::new("test", cfg);
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("invalid HTTP status code")
        );

        // Valid status codes are accepted
        let cfg = HttpClientConfig {
            urls: single_endpoint("https://example.com".to_string()),
            expect_status: Some(vec![200, 201, 204]),
            ..Default::default()
        };
        let result = HttpClientSource::new("test", cfg);
        assert!(result.is_ok());
    }

    #[test]
    fn test_expect_body_validation() {
        // path without eq/ne is rejected
        let cfg = HttpClientConfig {
            urls: single_endpoint("https://example.com".to_string()),
            expect_body: Some(ExpectBodyConfig {
                path: Some("$.status".to_string()),
                eq: None,
                ne: None,
                contains: None,
                not_contains: None,
            }),
            ..Default::default()
        };
        let result = HttpClientSource::new("test", cfg);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("'eq' or 'ne'"));

        // eq without path is rejected
        let cfg = HttpClientConfig {
            urls: single_endpoint("https://example.com".to_string()),
            expect_body: Some(ExpectBodyConfig {
                path: None,
                eq: Some(serde_json::json!(true)),
                ne: None,
                contains: None,
                not_contains: None,
            }),
            ..Default::default()
        };
        let result = HttpClientSource::new("test", cfg);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("'path'"));

        // contains alone is accepted
        let cfg = HttpClientConfig {
            urls: single_endpoint("https://example.com".to_string()),
            expect_body: Some(ExpectBodyConfig {
                path: None,
                eq: None,
                ne: None,
                contains: Some("success".to_string()),
                not_contains: None,
            }),
            ..Default::default()
        };
        let result = HttpClientSource::new("test", cfg);
        assert!(result.is_ok());

        // path + eq is accepted
        let cfg = HttpClientConfig {
            urls: single_endpoint("https://example.com".to_string()),
            expect_body: Some(ExpectBodyConfig {
                path: Some("$.status".to_string()),
                eq: Some(serde_json::json!("ok")),
                ne: None,
                contains: None,
                not_contains: None,
            }),
            ..Default::default()
        };
        let result = HttpClientSource::new("test", cfg);
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_fetch_with_custom_expect_status() {
        let Some(mock_server) = start_mock_server().await else {
            return;
        };

        Mock::given(method("GET"))
            .and(path("/custom"))
            .respond_with(ResponseTemplate::new(201).set_body_json(serde_json::json!({
                "created": true
            })))
            .mount(&mock_server)
            .await;

        // Default behavior: 201 is successful (2xx)
        let config = HttpClientConfig {
            urls: single_endpoint(format!("{}/custom", mock_server.uri())),
            ..Default::default()
        };
        let source = HttpClientSource::new("test", config).unwrap();
        let result = source.fetch(&source.endpoints[0]).await;
        assert!(result.is_ok());

        // Custom expect_status: only 200 is allowed
        let config = HttpClientConfig {
            urls: single_endpoint(format!("{}/custom", mock_server.uri())),
            expect_status: Some(vec![200]),
            ..Default::default()
        };
        let source = HttpClientSource::new("test", config).unwrap();
        let result = source.fetch(&source.endpoints[0]).await;
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("status 201"));

        // Custom expect_status: 201 is allowed
        let config = HttpClientConfig {
            urls: single_endpoint(format!("{}/custom", mock_server.uri())),
            expect_status: Some(vec![200, 201]),
            ..Default::default()
        };
        let source = HttpClientSource::new("test", config).unwrap();
        let result = source.fetch(&source.endpoints[0]).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_fetch_with_body_keyword_validation() {
        let Some(mock_server) = start_mock_server().await else {
            return;
        };

        Mock::given(method("GET"))
            .and(path("/keyword"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "status": "success",
                "data": "value"
            })))
            .mount(&mock_server)
            .await;

        // contains: "success" - should pass
        let config = HttpClientConfig {
            urls: single_endpoint(format!("{}/keyword", mock_server.uri())),
            expect_body: Some(ExpectBodyConfig {
                path: None,
                eq: None,
                ne: None,
                contains: Some("success".to_string()),
                not_contains: None,
            }),
            ..Default::default()
        };
        let source = HttpClientSource::new("test", config).unwrap();
        assert!(source.fetch(&source.endpoints[0]).await.is_ok());

        // contains: "error" - should fail
        let config = HttpClientConfig {
            urls: single_endpoint(format!("{}/keyword", mock_server.uri())),
            expect_body: Some(ExpectBodyConfig {
                path: None,
                eq: None,
                ne: None,
                contains: Some("error".to_string()),
                not_contains: None,
            }),
            ..Default::default()
        };
        let source = HttpClientSource::new("test", config).unwrap();
        let result = source.fetch(&source.endpoints[0]).await;
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("does not contain"));

        // not_contains: "error" - should pass
        let config = HttpClientConfig {
            urls: single_endpoint(format!("{}/keyword", mock_server.uri())),
            expect_body: Some(ExpectBodyConfig {
                path: None,
                eq: None,
                ne: None,
                contains: None,
                not_contains: Some("error".to_string()),
            }),
            ..Default::default()
        };
        let source = HttpClientSource::new("test", config).unwrap();
        assert!(source.fetch(&source.endpoints[0]).await.is_ok());
    }

    #[tokio::test]
    async fn test_fetch_with_body_jsonpath_validation() {
        let Some(mock_server) = start_mock_server().await else {
            return;
        };

        Mock::given(method("GET"))
            .and(path("/jsonpath"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "status": "ok",
                "error": null
            })))
            .mount(&mock_server)
            .await;

        // eq: $.status == "ok" - should pass
        let config = HttpClientConfig {
            urls: single_endpoint(format!("{}/jsonpath", mock_server.uri())),
            expect_body: Some(ExpectBodyConfig {
                path: Some("$.status".to_string()),
                eq: Some(serde_json::json!("ok")),
                ne: None,
                contains: None,
                not_contains: None,
            }),
            ..Default::default()
        };
        let source = HttpClientSource::new("test", config).unwrap();
        assert!(source.fetch(&source.endpoints[0]).await.is_ok());

        // eq: $.error == null - should pass
        let config = HttpClientConfig {
            urls: single_endpoint(format!("{}/jsonpath", mock_server.uri())),
            expect_body: Some(ExpectBodyConfig {
                path: Some("$.error".to_string()),
                eq: Some(serde_json::Value::Null),
                ne: None,
                contains: None,
                not_contains: None,
            }),
            ..Default::default()
        };
        let source = HttpClientSource::new("test", config).unwrap();
        assert!(source.fetch(&source.endpoints[0]).await.is_ok());

        // ne: $.status != "error" - should pass
        let config = HttpClientConfig {
            urls: single_endpoint(format!("{}/jsonpath", mock_server.uri())),
            expect_body: Some(ExpectBodyConfig {
                path: Some("$.status".to_string()),
                eq: None,
                ne: Some(serde_json::json!("error")),
                contains: None,
                not_contains: None,
            }),
            ..Default::default()
        };
        let source = HttpClientSource::new("test", config).unwrap();
        assert!(source.fetch(&source.endpoints[0]).await.is_ok());

        // eq: $.status == "error" - should fail
        let config = HttpClientConfig {
            urls: single_endpoint(format!("{}/jsonpath", mock_server.uri())),
            expect_body: Some(ExpectBodyConfig {
                path: Some("$.status".to_string()),
                eq: Some(serde_json::json!("error")),
                ne: None,
                contains: None,
                not_contains: None,
            }),
            ..Default::default()
        };
        let source = HttpClientSource::new("test", config).unwrap();
        let result = source.fetch(&source.endpoints[0]).await;
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("validation failed")
        );
    }

    #[test]
    fn test_default_accept_header() {
        let cfg = HttpClientConfig {
            urls: single_endpoint("https://example.com".to_string()),
            ..Default::default()
        };
        let source = HttpClientSource::new("test", cfg).unwrap();
        // Default Accept header should be application/json
        assert!(
            source
                .requestor
                .headers()
                .contains_key(reqwest::header::ACCEPT)
        );
        assert_eq!(
            source
                .requestor
                .headers()
                .get(reqwest::header::ACCEPT)
                .unwrap(),
            "application/json"
        );
    }

    #[test]
    fn test_accept_header_override() {
        let mut headers = HashMap::new();
        headers.insert("Accept".to_string(), "text/html".to_string());
        let cfg = HttpClientConfig {
            urls: single_endpoint("https://example.com".to_string()),
            headers,
            ..Default::default()
        };
        let source = HttpClientSource::new("test", cfg).unwrap();
        // User-provided Accept header should override default
        assert_eq!(
            source
                .requestor
                .headers()
                .get(reqwest::header::ACCEPT)
                .unwrap(),
            "text/html"
        );
    }

    #[test]
    fn test_accept_header_case_insensitive_override() {
        let mut headers = HashMap::new();
        headers.insert("accept".to_string(), "application/xml".to_string());
        let cfg = HttpClientConfig {
            urls: single_endpoint("https://example.com".to_string()),
            headers,
            ..Default::default()
        };
        let source = HttpClientSource::new("test", cfg).unwrap();
        // Case-insensitive match should still override
        assert_eq!(
            source
                .requestor
                .headers()
                .get(reqwest::header::ACCEPT)
                .unwrap(),
            "application/xml"
        );
    }
    #[tokio::test]
    async fn test_schedule_interval_tag() {
        let Some(mock_server) = start_mock_server().await else {
            return;
        };

        Mock::given(method("GET"))
            .and(path("/data"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "value": 1
            })))
            .mount(&mock_server)
            .await;

        // Case 1: With schedule (interval tag should be empty)
        let config_scheduled = HttpClientConfig {
            urls: single_endpoint(format!("{}/data", mock_server.uri())),
            schedule: Some("0 0 * * *".to_string()),
            ..Default::default()
        };
        let source_scheduled = HttpClientSource::new("test_scheduled", config_scheduled).unwrap();
        let (sender, mut rx) = test_sender(1);

        // Force a fetch
        source_scheduled.fetch_and_send(&sender).await;
        let msg = rx.recv().await.unwrap();
        assert_eq!(msg.meta.tags.get("interval").map(|s| s.as_str()), Some(""));
        assert!(!msg.meta.tags.get("schedule").unwrap().is_empty());

        // Case 2: Without schedule (interval tag should be populated)
        let config_interval = HttpClientConfig {
            urls: single_endpoint(format!("{}/data", mock_server.uri())),
            interval: Duration::from_secs(60),
            ..Default::default()
        };
        let source_interval = HttpClientSource::new("test_interval", config_interval).unwrap();
        let (sender2, mut rx2) = test_sender(1);

        // Force a fetch
        source_interval.fetch_and_send(&sender2).await;
        let msg2 = rx2.recv().await.unwrap();
        assert_eq!(
            msg2.meta.tags.get("interval").map(|s| s.as_str()),
            Some("1m")
        );
        assert_eq!(msg2.meta.tags.get("schedule").map(|s| s.as_str()), Some(""));
    }

    // ========== RetryConfig Tests ==========

    #[test]
    fn test_retry_config_default() {
        let cfg = RetryConfig::default();
        assert_eq!(cfg.max_retries, 3);
        assert_eq!(cfg.initial_delay, Duration::from_secs(1));
        assert_eq!(cfg.max_delay, Duration::from_secs(30));
        assert!((cfg.backoff_factor - 2.0).abs() < f64::EPSILON);
    }

    #[test]
    fn test_retry_config_validate_success() {
        let cfg = RetryConfig::default();
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn test_retry_config_validate_zero_initial_delay() {
        let cfg = RetryConfig {
            initial_delay: Duration::ZERO,
            ..Default::default()
        };
        let result = cfg.validate();
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("initial_delay"));
    }

    #[test]
    fn test_retry_config_validate_zero_max_delay() {
        let cfg = RetryConfig {
            max_delay: Duration::ZERO,
            ..Default::default()
        };
        let result = cfg.validate();
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("max_delay"));
    }

    #[test]
    fn test_retry_config_validate_max_less_than_initial() {
        let cfg = RetryConfig {
            initial_delay: Duration::from_secs(10),
            max_delay: Duration::from_secs(5),
            ..Default::default()
        };
        let result = cfg.validate();
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("max_delay"));
    }

    #[test]
    fn test_retry_config_validate_backoff_less_than_one() {
        let cfg = RetryConfig {
            backoff_factor: 0.5,
            ..Default::default()
        };
        let result = cfg.validate();
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("backoff_factor"));
    }

    #[test]
    fn test_retry_config_delay_for_attempt() {
        let cfg = RetryConfig {
            initial_delay: Duration::from_secs(1),
            max_delay: Duration::from_secs(30),
            backoff_factor: 2.0,
            ..Default::default()
        };

        // attempt 0: 1s * 2^0 = 1s
        assert_eq!(cfg.delay_for_attempt(0), Duration::from_secs(1));
        // attempt 1: 1s * 2^1 = 2s
        assert_eq!(cfg.delay_for_attempt(1), Duration::from_secs(2));
        // attempt 2: 1s * 2^2 = 4s
        assert_eq!(cfg.delay_for_attempt(2), Duration::from_secs(4));
        // attempt 3: 1s * 2^3 = 8s
        assert_eq!(cfg.delay_for_attempt(3), Duration::from_secs(8));
        // attempt 4: 1s * 2^4 = 16s
        assert_eq!(cfg.delay_for_attempt(4), Duration::from_secs(16));
        // attempt 5: 1s * 2^5 = 32s, capped at 30s
        assert_eq!(cfg.delay_for_attempt(5), Duration::from_secs(30));
    }

    #[test]
    fn test_retry_config_delay_capped_at_max() {
        let cfg = RetryConfig {
            initial_delay: Duration::from_secs(10),
            max_delay: Duration::from_secs(15),
            backoff_factor: 2.0,
            ..Default::default()
        };

        // attempt 0: 10s
        assert_eq!(cfg.delay_for_attempt(0), Duration::from_secs(10));
        // attempt 1: 20s, capped at 15s
        assert_eq!(cfg.delay_for_attempt(1), Duration::from_secs(15));
    }

    #[test]
    fn test_retry_config_deserialize_defaults() {
        let yaml = "{}";
        let cfg: RetryConfig = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(cfg.max_retries, 3);
        assert_eq!(cfg.initial_delay, Duration::from_secs(1));
        assert_eq!(cfg.max_delay, Duration::from_secs(30));
        assert!((cfg.backoff_factor - 2.0).abs() < f64::EPSILON);
    }

    #[test]
    fn test_retry_config_deserialize_custom() {
        let yaml = r#"
            max_retries: 5
            initial_delay: "500ms"
            max_delay: "1m"
            backoff_factor: 1.5
        "#;
        let cfg: RetryConfig = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(cfg.max_retries, 5);
        assert_eq!(cfg.initial_delay, Duration::from_millis(500));
        assert_eq!(cfg.max_delay, Duration::from_secs(60));
        assert!((cfg.backoff_factor - 1.5).abs() < f64::EPSILON);
    }

    #[test]
    fn test_http_client_config_with_retry() {
        let yaml = r#"
            urls:
              - name: "default"
                url: "https://api.example.com"
            retry:
              max_retries: 5
              initial_delay: "2s"
        "#;
        let cfg: HttpClientConfig = serde_yaml::from_str(yaml).unwrap();
        assert!(cfg.retry.is_some());
        let retry = cfg.retry.unwrap();
        assert_eq!(retry.max_retries, 5);
        assert_eq!(retry.initial_delay, Duration::from_secs(2));
    }

    #[test]
    fn test_http_client_config_inherits_system_retry() {
        let system_retry = RetryConfig {
            max_retries: 4,
            initial_delay: Duration::from_secs(2),
            max_delay: Duration::from_secs(10),
            backoff_factor: 2.5,
        };
        let mut cfg = HttpClientConfig::default();
        cfg.apply_system_retry(Some(&system_retry));

        let retry = cfg.retry.as_ref().unwrap();
        assert_eq!(retry.max_retries, 4);
        assert_eq!(retry.initial_delay, Duration::from_secs(2));
        assert_eq!(retry.max_delay, Duration::from_secs(10));
        assert!((retry.backoff_factor - 2.5).abs() < f64::EPSILON);
    }

    #[test]
    fn test_http_client_config_keeps_local_retry() {
        let system_retry = RetryConfig {
            max_retries: 5,
            initial_delay: Duration::from_secs(1),
            max_delay: Duration::from_secs(10),
            backoff_factor: 2.0,
        };
        let mut cfg = HttpClientConfig {
            retry: Some(RetryConfig {
                max_retries: 1,
                initial_delay: Duration::from_secs(5),
                max_delay: Duration::from_secs(5),
                backoff_factor: 2.0,
            }),
            ..Default::default()
        };
        cfg.apply_system_retry(Some(&system_retry));

        let retry = cfg.retry.as_ref().unwrap();
        assert_eq!(retry.max_retries, 1);
        assert_eq!(retry.initial_delay, Duration::from_secs(5));
        assert_eq!(retry.max_delay, Duration::from_secs(5));
    }

    #[test]
    fn test_http_client_source_with_retry() {
        let cfg = HttpClientConfig {
            urls: single_endpoint("https://example.com".to_string()),
            retry: Some(RetryConfig::default()),
            ..Default::default()
        };
        let result = HttpClientSource::new("test", cfg);
        assert!(result.is_ok());
    }

    #[test]
    fn test_http_client_source_with_invalid_retry() {
        let cfg = HttpClientConfig {
            urls: single_endpoint("https://example.com".to_string()),
            retry: Some(RetryConfig {
                initial_delay: Duration::ZERO,
                ..Default::default()
            }),
            ..Default::default()
        };
        let result = HttpClientSource::new("test", cfg);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("initial_delay"));
    }

    #[tokio::test]
    async fn test_fetch_with_retry_on_5xx() {
        let Some(mock_server) = start_mock_server().await else {
            return;
        };

        // First two requests return 500, third succeeds
        Mock::given(method("GET"))
            .and(path("/retry"))
            .respond_with(ResponseTemplate::new(500).set_body_string("Server Error"))
            .up_to_n_times(2)
            .mount(&mock_server)
            .await;

        Mock::given(method("GET"))
            .and(path("/retry"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "success": true
            })))
            .mount(&mock_server)
            .await;

        let config = HttpClientConfig {
            urls: single_endpoint(format!("{}/retry", mock_server.uri())),
            retry: Some(RetryConfig {
                max_retries: 3,
                initial_delay: Duration::from_millis(10),
                max_delay: Duration::from_millis(100),
                backoff_factor: 2.0,
            }),
            ..Default::default()
        };

        let source = HttpClientSource::new("test_retry", config).unwrap();
        let result = source.fetch(&source.endpoints[0]).await;
        assert!(result.is_ok());
        assert_eq!(result.unwrap()["success"], true);
    }

    #[tokio::test]
    async fn test_fetch_no_retry_on_4xx() {
        let Some(mock_server) = start_mock_server().await else {
            return;
        };

        // 404 should not be retried
        Mock::given(method("GET"))
            .and(path("/not-found"))
            .respond_with(ResponseTemplate::new(404).set_body_string("Not Found"))
            .expect(1) // Should only be called once
            .mount(&mock_server)
            .await;

        let config = HttpClientConfig {
            urls: single_endpoint(format!("{}/not-found", mock_server.uri())),
            retry: Some(RetryConfig {
                max_retries: 3,
                initial_delay: Duration::from_millis(10),
                ..Default::default()
            }),
            ..Default::default()
        };

        let source = HttpClientSource::new("test", config).unwrap();
        let result = source.fetch(&source.endpoints[0]).await;
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("404"));
    }

    #[tokio::test]
    async fn test_fetch_retry_exhausted() {
        let Some(mock_server) = start_mock_server().await else {
            return;
        };

        // All requests return 503
        Mock::given(method("GET"))
            .and(path("/always-fail"))
            .respond_with(ResponseTemplate::new(503).set_body_string("Service Unavailable"))
            .expect(3) // Should be called max_retries + 1 times
            .mount(&mock_server)
            .await;

        let config = HttpClientConfig {
            urls: single_endpoint(format!("{}/always-fail", mock_server.uri())),
            retry: Some(RetryConfig {
                max_retries: 2,
                initial_delay: Duration::from_millis(10),
                max_delay: Duration::from_millis(50),
                backoff_factor: 2.0,
            }),
            ..Default::default()
        };

        let source = HttpClientSource::new("test", config).unwrap();
        let result = source.fetch(&source.endpoints[0]).await;
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("503"));
    }

    #[tokio::test]
    async fn test_fetch_retry_on_429() {
        let Some(mock_server) = start_mock_server().await else {
            return;
        };

        // First request returns 429 (rate limit), second succeeds
        Mock::given(method("GET"))
            .and(path("/rate-limit"))
            .respond_with(ResponseTemplate::new(429).set_body_string("Too Many Requests"))
            .up_to_n_times(1)
            .mount(&mock_server)
            .await;

        Mock::given(method("GET"))
            .and(path("/rate-limit"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "data": "ok"
            })))
            .mount(&mock_server)
            .await;

        let config = HttpClientConfig {
            urls: single_endpoint(format!("{}/rate-limit", mock_server.uri())),
            retry: Some(RetryConfig {
                max_retries: 2,
                initial_delay: Duration::from_millis(10),
                ..Default::default()
            }),
            ..Default::default()
        };

        let source = HttpClientSource::new("test", config).unwrap();
        let result = source.fetch(&source.endpoints[0]).await;
        assert!(result.is_ok());
        assert_eq!(result.unwrap()["data"], "ok");
    }
}

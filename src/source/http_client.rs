//! HTTP client source for polling APIs
//!
//! Periodically fetches data from an HTTP endpoint and emits it as messages.

use std::collections::HashMap;
use std::net::IpAddr;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::Local;
use cron::Schedule;
use reqwest::Client;
use reqwest::Url;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use tokio::sync::broadcast;

use crate::common::http::AuthConfig;
use crate::common::message::{Message, SharedMessage};
use crate::error::{Error, Result};
use crate::source::{MessageSender, Source};
use crate::transform::json_path::CompiledPath;

/// Response body validation configuration
///
/// Supports JSONPath-based value checks and keyword search.
/// At least one validation method must be specified.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ExpectBodyConfig {
    /// JSONPath to extract value for comparison
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    /// Expected value (requires `path`). Use `null` to check for null/missing values.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_explicit_null"
    )]
    pub eq: Option<serde_json::Value>,
    /// Value that must NOT match (requires `path`). Use `null` to check for non-null values.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_explicit_null"
    )]
    pub ne: Option<serde_json::Value>,
    /// Keyword that must exist in response body
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contains: Option<String>,
    /// Keyword that must NOT exist in response body
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub not_contains: Option<String>,
}

/// Custom deserializer that treats explicit `null` as `Some(Value::Null)` instead of `None`.
/// This allows distinguishing between "field absent" and "field set to null".
fn deserialize_explicit_null<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<serde_json::Value>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::de::Deserialize;
    // Deserialize as Value first, which will capture null as Value::Null
    let value = serde_json::Value::deserialize(deserializer)?;
    // Wrap it in Some, so explicit null becomes Some(Null)
    Ok(Some(value))
}

impl ExpectBodyConfig {
    fn validate(&self) -> Result<()> {
        let has_path = self.path.is_some();
        let has_eq_ne = self.eq.is_some() || self.ne.is_some();
        let has_keyword = self.contains.is_some() || self.not_contains.is_some();

        if !has_path && has_eq_ne {
            return Err(Error::config(
                "http_client expect_body requires 'path' when 'eq' or 'ne' is specified",
            ));
        }

        if !has_path && !has_keyword {
            return Err(Error::config(
                "http_client expect_body requires at least 'path', 'contains', or 'not_contains'",
            ));
        }

        if has_path && !has_eq_ne {
            return Err(Error::config(
                "http_client expect_body requires 'eq' or 'ne' when 'path' is specified",
            ));
        }

        Ok(())
    }
}

/// Compiled expect_body for runtime validation
#[derive(Debug)]
struct CompiledExpectBody {
    path: Option<CompiledPath>,
    eq: Option<serde_json::Value>,
    ne: Option<serde_json::Value>,
    contains: Option<String>,
    not_contains: Option<String>,
}

impl CompiledExpectBody {
    fn compile(config: &ExpectBodyConfig) -> Result<Self> {
        config.validate()?;
        let path = config
            .path
            .as_deref()
            .map(CompiledPath::compile)
            .transpose()?;
        Ok(Self {
            path,
            eq: config.eq.clone(),
            ne: config.ne.clone(),
            contains: config.contains.clone(),
            not_contains: config.not_contains.clone(),
        })
    }

    fn validate(&self, body_text: &str, payload: &serde_json::Value) -> Result<()> {
        // Keyword validation
        if let Some(ref kw) = self.contains
            && !body_text.contains(kw)
        {
            return Err(Error::source(format!(
                "Response body does not contain expected keyword: {}",
                kw
            )));
        }
        if let Some(ref kw) = self.not_contains
            && body_text.contains(kw)
        {
            return Err(Error::source(format!(
                "Response body contains unexpected keyword: {}",
                kw
            )));
        }

        // JSONPath validation
        if let Some(ref path) = self.path {
            let actual = path
                .extract(payload)
                .cloned()
                .unwrap_or(serde_json::Value::Null);

            if let Some(ref expected) = self.eq
                && &actual != expected
            {
                return Err(Error::source(format!(
                    "Response body validation failed: {} expected {:?}, got {:?}",
                    path, expected, actual
                )));
            }
            if let Some(ref not_expected) = self.ne
                && &actual == not_expected
            {
                return Err(Error::source(format!(
                    "Response body validation failed: {} should not equal {:?}",
                    path, not_expected
                )));
            }
        }

        Ok(())
    }
}

/// Configuration for the HTTP client source
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct HttpClientEndpointConfig {
    /// Endpoint name (used for tagging)
    pub name: String,
    /// Target URL to poll
    pub url: String,
}

/// Configuration for the HTTP client source
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct HttpClientConfig {
    /// Target URLs to poll
    #[serde(default)]
    pub urls: Vec<HttpClientEndpointConfig>,
    /// Polling interval (e.g., "30s", "5m", "1h")
    #[serde(default = "default_interval", with = "humantime_serde")]
    pub interval: Duration,
    /// Cron schedule for timed runs (e.g., "0 0 * * *" for daily midnight)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule: Option<String>,
    /// HTTP method (GET, POST, etc.)
    #[serde(default = "default_method")]
    pub method: String,
    /// Optional request headers
    #[serde(default)]
    pub headers: HashMap<String, String>,
    /// Max error response body length to include in errors
    #[serde(default = "default_error_body_limit")]
    pub error_body_limit: usize,
    /// Optional authentication configuration
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth: Option<AuthConfig>,
    /// Expected success status codes (default: accept all 2xx)
    /// Example: [200, 201] to only accept those specific codes
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect_status: Option<Vec<u16>>,
    /// Response body validation via JSONPath or keyword search
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect_body: Option<ExpectBodyConfig>,
}

fn default_interval() -> Duration {
    Duration::from_secs(60)
}

fn default_method() -> String {
    "GET".to_string()
}

fn default_error_body_limit() -> usize {
    2048
}

impl Default for HttpClientConfig {
    fn default() -> Self {
        Self {
            urls: Vec::new(),
            interval: Duration::from_secs(60),
            schedule: None,
            method: "GET".to_string(),
            headers: HashMap::new(),
            error_body_limit: default_error_body_limit(),
            auth: None,
            expect_status: None,
            expect_body: None,
        }
    }
}

impl HttpClientConfig {
    fn validate_and_normalize(&mut self) -> Result<Vec<(String, Url)>> {
        if self.urls.is_empty() {
            return Err(Error::config(
                "http_client source requires non-empty 'urls' in config",
            ));
        }

        if self.interval.is_zero() {
            return Err(Error::config(
                "http_client source requires 'interval' to be > 0",
            ));
        }

        self.method = self.method.trim().to_uppercase();
        if self.method.is_empty() {
            return Err(Error::config(
                "http_client source requires non-empty 'method'",
            ));
        }

        const SUPPORTED_METHODS: &[&str] = &["GET", "POST", "PUT", "DELETE"];
        if !SUPPORTED_METHODS.contains(&self.method.as_str()) {
            return Err(Error::config(format!(
                "http_client source has unsupported 'method': {}",
                self.method
            )));
        }

        if self.error_body_limit == 0 {
            return Err(Error::config(
                "http_client source requires 'error_body_limit' to be > 0",
            ));
        }

        // Validate expect_status codes are in valid range
        if let Some(ref codes) = self.expect_status {
            if codes.is_empty() {
                return Err(Error::config(
                    "http_client expect_status must not be empty if specified",
                ));
            }
            for code in codes {
                if !(100..=599).contains(code) {
                    return Err(Error::config(format!(
                        "http_client expect_status has invalid HTTP status code: {}",
                        code
                    )));
                }
            }
        }

        let mut parsed_urls = Vec::with_capacity(self.urls.len());
        for (idx, entry) in self.urls.iter_mut().enumerate() {
            let name = entry.name.trim();
            if name.is_empty() {
                return Err(Error::config(format!(
                    "http_client source has empty 'name' in 'urls' at index {}",
                    idx
                )));
            }
            let url = entry.url.trim();
            if url.is_empty() {
                return Err(Error::config(format!(
                    "http_client source has empty entry in 'urls' at index {}",
                    idx
                )));
            }
            let parsed = Url::parse(url).map_err(|e| {
                Error::config(format!(
                    "http_client source has invalid 'urls' entry: {}",
                    e
                ))
            })?;
            entry.name = name.to_string();
            entry.url = url.to_string();
            parsed_urls.push((entry.name.clone(), parsed));
        }

        Ok(parsed_urls)
    }

    fn parse_schedule(&self) -> Result<Option<Schedule>> {
        let Some(ref schedule) = self.schedule else {
            return Ok(None);
        };
        let normalized = normalize_schedule(schedule);
        Schedule::from_str(&normalized)
            .map(Some)
            .map_err(|e| Error::config(format!("http_client source has invalid 'schedule': {}", e)))
    }

    fn build_headers(&self) -> Result<HeaderMap> {
        let mut headers = HeaderMap::new();

        // Default Accept: application/json (can be overridden by user headers)
        let has_accept = self
            .headers
            .keys()
            .any(|k| k.eq_ignore_ascii_case("accept"));
        if !has_accept {
            headers.insert(
                reqwest::header::ACCEPT,
                HeaderValue::from_static("application/json"),
            );
        }

        for (key, value) in &self.headers {
            let name = HeaderName::from_bytes(key.as_bytes()).map_err(|e| {
                Error::config(format!(
                    "http_client source has invalid header name '{}': {}",
                    key, e
                ))
            })?;
            let val = HeaderValue::from_str(value).map_err(|e| {
                // Intentionally do not include the header value to avoid leaking secrets.
                Error::config(format!(
                    "http_client source has invalid header value for '{}': {}",
                    key, e
                ))
            })?;
            headers.insert(name, val);
        }

        // Apply authentication if configured
        if let Some(ref auth) = self.auth {
            auth.apply_to_headers(&mut headers)?;
        }

        Ok(headers)
    }
}

fn normalize_schedule(schedule: &str) -> String {
    if schedule.split_whitespace().count() == 5 {
        format!("0 {}", schedule)
    } else {
        schedule.to_string()
    }
}

/// Per-URL endpoint configuration for HTTP client source
#[derive(Debug)]
struct HttpClientEndpoint {
    name: String,
    url: Url,
    client: Client,
}
/// HTTP client source that polls an API endpoint
#[derive(Debug)]
pub struct HttpClientSource {
    id: String,
    config: HttpClientConfig,
    endpoints: Vec<HttpClientEndpoint>,
    headers: HeaderMap,
    schedule: Option<Schedule>,
    expect_status: Option<Vec<u16>>,
    expect_body: Option<CompiledExpectBody>,
}

/// Check if a host refers to loopback (localhost or 127.0.0.1/::1).
fn is_loopback_host(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost")
        || host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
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
            // NOTE: reqwest honors HTTP(S)_PROXY env vars by default. In some developer/CI
            // environments, that can accidentally route loopback (127.0.0.1/localhost)
            // requests through a proxy and break local integration tests.
            //
            // We only bypass proxies for loopback destinations; non-loopback URLs keep
            // default proxy behavior.
            let bypass_proxy = parsed_url.host_str().is_some_and(is_loopback_host);

            let mut builder = Client::builder().timeout(Duration::from_secs(30));
            if cfg!(test) || bypass_proxy {
                builder = builder.no_proxy();
            }

            let client = builder
                .build()
                .map_err(|e| Error::source(format!("Failed to create HTTP client: {}", e)))?;

            endpoints.push(HttpClientEndpoint {
                name,
                url: parsed_url,
                client,
            });
        }

        // Compile expect_body if configured
        let expect_body = config
            .expect_body
            .as_ref()
            .map(CompiledExpectBody::compile)
            .transpose()?;

        Ok(Self {
            id: id.into(),
            expect_status: config.expect_status.clone(),
            expect_body,
            config,
            endpoints,
            headers,
            schedule,
        })
    }

    /// Execute an HTTP request and return the response as JSON
    async fn fetch(&self, endpoint: &HttpClientEndpoint) -> Result<serde_json::Value> {
        fn truncate_for_error(s: &str, max_chars: usize) -> String {
            match s.char_indices().nth(max_chars) {
                Some((idx, _)) => format!("{}...(truncated)", &s[..idx]),
                None => s.to_string(),
            }
        }

        tracing::debug!(
            source_id = %self.id,
            method = %self.config.method,
            url = %endpoint.url,
            name = %endpoint.name,
            "Sending HTTP request"
        );

        let mut request = match self.config.method.as_str() {
            "GET" => endpoint.client.get(endpoint.url.clone()),
            "POST" => endpoint.client.post(endpoint.url.clone()),
            "PUT" => endpoint.client.put(endpoint.url.clone()),
            "DELETE" => endpoint.client.delete(endpoint.url.clone()),
            other => unreachable!(
                "Method '{}' should have been validated at construction",
                other
            ),
        };

        if !self.headers.is_empty() {
            request = request.headers(self.headers.clone());
        }

        let response = request.send().await.map_err(|e| {
            tracing::debug!(
                source_id = %self.id,
                method = %self.config.method,
                url = %endpoint.url,
                name = %endpoint.name,
                error = %e,
                result = "failed",
                "HTTP request failed to send"
            );
            Error::source(format!("HTTP request to {} failed: {}", endpoint.url, e))
        })?;

        let status = response.status();

        // Status code validation
        let is_status_ok = match &self.expect_status {
            Some(codes) => codes.contains(&status.as_u16()),
            None => status.is_success(),
        };

        // Get body as text (needed for keyword validation and error messages)
        let body_text = response
            .text()
            .await
            .unwrap_or_else(|e| format!("<failed to read response body: {}>", e));

        if !is_status_ok {
            let body = truncate_for_error(&body_text, self.config.error_body_limit);

            tracing::debug!(
                source_id = %self.id,
                method = %self.config.method,
                url = %endpoint.url,
                name = %endpoint.name,
                status = %status,
                result = "failed",
                "HTTP request returned unexpected status"
            );

            return Err(Error::source(format!(
                "HTTP request to {} returned status {}: {}",
                endpoint.url, status, body
            )));
        }

        tracing::debug!(
            source_id = %self.id,
            method = %self.config.method,
            url = %endpoint.url,
            name = %endpoint.name,
            status = %status,
            result = "success",
            "HTTP request succeeded"
        );

        // Parse JSON
        let payload: serde_json::Value = serde_json::from_str(&body_text).map_err(|e| {
            tracing::debug!(
                source_id = %self.id,
                url = %endpoint.url,
                name = %endpoint.name,
                error = %e,
                "Failed to parse response as JSON"
            );
            Error::source(format!(
                "Failed to parse response from {} as JSON: {}",
                endpoint.url, e
            ))
        })?;

        // Body validation
        if let Some(ref expect) = self.expect_body {
            expect.validate(&body_text, &payload)?;
        }

        Ok(payload)
    }

    /// Fetch data and send it downstream. Returns `false` if the channel is closed.
    async fn fetch_and_send(&self, sender: &MessageSender) -> bool {
        let mut batch = Vec::with_capacity(self.endpoints.len());
        for endpoint in &self.endpoints {
            match self.fetch(endpoint).await {
                Ok(payload) => batch.push((
                    endpoint.name.clone(),
                    endpoint.url.as_str().to_string(),
                    payload,
                )),
                Err(e) => {
                    tracing::warn!(
                        source_id = %self.id,
                        url = %endpoint.url,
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

        for (name, url, payload) in batch {
            let message: SharedMessage = Arc::new(
                Message::new(&self.id, payload)
                    .with_tag("name", name.clone())
                    .with_tag("url", url.clone())
                    .with_tag("interval", interval_tag.clone())
                    .with_tag("schedule", schedule_tag.clone()),
            );
            if sender.send(message).is_err() {
                // `broadcast::Sender::send` fails when there are no active receivers.
                // In this engine, that typically means the pipeline has no sinks wired
                // (or all sinks have exited), so the safe default is to stop the source
                // to avoid useless polling.
                tracing::debug!(source_id = %self.id, "No active subscribers, stopping source");
                return false;
            }
            tracing::debug!(
                source_id = %self.id,
                url = %url,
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
                let now = Local::now();
                let next = schedule.upcoming(Local).next().ok_or_else(|| {
                    Error::source("HTTP client schedule produced no future dates")
                })?;
                let delay = (next - now).to_std().map_err(|e| {
                    Error::source(format!("HTTP client schedule delay error: {}", e))
                })?;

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
    use futures::FutureExt;
    use std::time::Instant;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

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
        let (tx, mut rx) = broadcast::channel(2);
        let sender = MessageSender::new(tx, None);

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
        let (tx, mut rx) = broadcast::channel(10);
        let tx = MessageSender::new(tx, None);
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
        let (tx, mut rx) = broadcast::channel(100);
        let (shutdown_tx, _) = broadcast::channel(1);
        let shutdown_rx = shutdown_tx.subscribe();

        let source_handle = tokio::spawn(async move {
            let sender = MessageSender::new(tx, None);
            source.run(sender, shutdown_rx).await
        });

        let mut timestamps = Vec::new();

        // Collect 4 messages (approx 0s, 0.2s, 0.4s, 0.6s)
        // First message is immediate
        for _ in 0..4 {
            if tokio::time::timeout(Duration::from_secs(2), rx.recv())
                .await
                .is_ok()
            {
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
        let (tx, mut rx) = broadcast::channel(100);
        let (shutdown_tx, _) = broadcast::channel(1);
        let shutdown_rx = shutdown_tx.subscribe();

        let source_handle = tokio::spawn(async move {
            let sender = MessageSender::new(tx, None);
            source.run(sender, shutdown_rx).await
        });

        let mut timestamps = Vec::new();

        // Collect 3 messages
        for _ in 0..3 {
            if tokio::time::timeout(Duration::from_secs(2), rx.recv())
                .await
                .is_ok()
            {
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
        assert!(source.headers.contains_key(reqwest::header::ACCEPT));
        assert_eq!(
            source.headers.get(reqwest::header::ACCEPT).unwrap(),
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
            source.headers.get(reqwest::header::ACCEPT).unwrap(),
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
            source.headers.get(reqwest::header::ACCEPT).unwrap(),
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
        let (tx, mut rx) = broadcast::channel(1);
        let sender = MessageSender::new(tx, None);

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
        let (tx2, mut rx2) = broadcast::channel(1);
        let sender2 = MessageSender::new(tx2, None);

        // Force a fetch
        source_interval.fetch_and_send(&sender2).await;
        let msg2 = rx2.recv().await.unwrap();
        assert_eq!(
            msg2.meta.tags.get("interval").map(|s| s.as_str()),
            Some("1m")
        );
        assert_eq!(msg2.meta.tags.get("schedule").map(|s| s.as_str()), Some(""));
    }
}

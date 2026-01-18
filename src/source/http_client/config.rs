use std::collections::HashMap;
use std::time::Duration;

use cron::Schedule;
use reqwest::Url;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use serde::{Deserialize, Serialize};

use crate::common::http::AuthConfig;
use crate::error::{Error, Result};
use crate::transform::json_path::CompiledPath;

use super::scheduler;

// Retry configuration defaults
fn default_max_retries() -> u32 {
    3
}
fn default_initial_delay() -> Duration {
    Duration::from_secs(1)
}
fn default_max_delay() -> Duration {
    Duration::from_secs(30)
}
fn default_backoff_factor() -> f64 {
    2.0
}

/// Configuration for HTTP request retry behavior with exponential backoff
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RetryConfig {
    /// Maximum number of retry attempts (default: 3)
    #[serde(default = "default_max_retries")]
    pub max_retries: u32,
    /// Initial delay before first retry (default: 1s)
    #[serde(default = "default_initial_delay", with = "humantime_serde")]
    pub initial_delay: Duration,
    /// Maximum delay between retries (default: 30s)
    #[serde(default = "default_max_delay", with = "humantime_serde")]
    pub max_delay: Duration,
    /// Backoff multiplier for exponential growth (default: 2.0)
    #[serde(default = "default_backoff_factor")]
    pub backoff_factor: f64,
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            max_retries: default_max_retries(),
            initial_delay: default_initial_delay(),
            max_delay: default_max_delay(),
            backoff_factor: default_backoff_factor(),
        }
    }
}

impl RetryConfig {
    /// Validate retry configuration parameters
    pub fn validate(&self) -> Result<()> {
        if self.initial_delay.is_zero() {
            return Err(Error::config("retry initial_delay must be greater than 0"));
        }
        if self.max_delay.is_zero() {
            return Err(Error::config("retry max_delay must be greater than 0"));
        }
        if self.max_delay < self.initial_delay {
            return Err(Error::config("retry max_delay must be >= initial_delay"));
        }
        if self.backoff_factor < 1.0 {
            return Err(Error::config("retry backoff_factor must be >= 1.0"));
        }
        Ok(())
    }

    /// Calculate delay for a given retry attempt (0-indexed)
    ///
    /// Formula: min(initial_delay × backoff_factor^attempt, max_delay)
    pub fn delay_for_attempt(&self, attempt: u32) -> Duration {
        let multiplier = self.backoff_factor.powi(attempt as i32);
        let delay_secs = self.initial_delay.as_secs_f64() * multiplier;
        let max_secs = self.max_delay.as_secs_f64();
        Duration::from_secs_f64(delay_secs.min(max_secs))
    }
}

/// Response body validation configuration
///
/// Supports JSONPath-based value checks and keyword search.
/// At least one validation method must be specified.
#[derive(Debug, Clone, Serialize, Deserialize)]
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
pub(crate) struct CompiledExpectBody {
    pub(crate) path: Option<CompiledPath>,
    pub(crate) eq: Option<serde_json::Value>,
    pub(crate) ne: Option<serde_json::Value>,
    pub(crate) contains: Option<String>,
    pub(crate) not_contains: Option<String>,
}

impl CompiledExpectBody {
    pub(crate) fn compile(config: &ExpectBodyConfig) -> Result<Self> {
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

    pub(crate) fn validate(&self, body_text: &str, payload: &serde_json::Value) -> Result<()> {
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
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HttpClientEndpointConfig {
    /// Endpoint name (used for tagging)
    pub name: String,
    /// Target URL to poll
    pub url: String,
}

/// Configuration for the HTTP client source
#[derive(Debug, Clone, Serialize, Deserialize)]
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
    /// Retry configuration for failed requests
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry: Option<RetryConfig>,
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
            retry: None,
        }
    }
}

impl HttpClientConfig {
    pub(crate) fn validate_and_normalize(&mut self) -> Result<Vec<(String, Url)>> {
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

        // Validate retry configuration if present
        if let Some(ref retry) = self.retry {
            retry.validate()?;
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

    pub(crate) fn parse_schedule(&self) -> Result<Option<Schedule>> {
        scheduler::parse_schedule(self.schedule.as_deref())
    }

    pub(crate) fn build_headers(&self) -> Result<HeaderMap> {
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

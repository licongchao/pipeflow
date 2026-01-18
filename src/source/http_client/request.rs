use std::net::IpAddr;
use std::time::Duration;

use reqwest::header::HeaderMap;
use reqwest::{Client, StatusCode, Url};

use crate::error::{Error, Result};

use super::config::{CompiledExpectBody, RetryConfig};

/// Per-URL endpoint configuration for HTTP client source
#[derive(Debug)]
pub(crate) struct HttpClientEndpoint {
    pub(crate) name: String,
    pub(crate) url: Url,
    client: Client,
}

#[derive(Debug)]
pub(crate) struct HttpRequestor {
    source_id: String,
    method: String,
    headers: HeaderMap,
    expect_status: Option<Vec<u16>>,
    expect_body: Option<CompiledExpectBody>,
    error_body_limit: usize,
}

impl HttpClientEndpoint {
    pub(crate) fn new(name: String, url: Url) -> Result<Self> {
        const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

        // NOTE: reqwest honors HTTP(S)_PROXY env vars by default. In some developer/CI
        // environments, that can accidentally route loopback (127.0.0.1/localhost)
        // requests through a proxy and break local integration tests.
        //
        // We only bypass proxies for loopback destinations; non-loopback URLs keep
        // default proxy behavior.
        let bypass_proxy = url.host_str().is_some_and(is_loopback_host);

        let mut builder = Client::builder().timeout(DEFAULT_TIMEOUT);
        if cfg!(test) || bypass_proxy {
            builder = builder.no_proxy();
        }

        let client = builder
            .build()
            .map_err(|e| Error::source(format!("Failed to create HTTP client: {}", e)))?;

        Ok(Self { name, url, client })
    }
}

impl HttpRequestor {
    pub(crate) fn new(
        source_id: impl Into<String>,
        method: String,
        headers: HeaderMap,
        expect_status: Option<Vec<u16>>,
        expect_body: Option<CompiledExpectBody>,
        error_body_limit: usize,
    ) -> Self {
        Self {
            source_id: source_id.into(),
            method,
            headers,
            expect_status,
            expect_body,
            error_body_limit,
        }
    }

    #[cfg(test)]
    pub(crate) fn headers(&self) -> &HeaderMap {
        &self.headers
    }

    pub(crate) async fn fetch(
        &self,
        endpoint: &HttpClientEndpoint,
        retry_config: Option<&RetryConfig>,
    ) -> Result<serde_json::Value> {
        let max_attempts = retry_config.map(|r| r.max_retries + 1).unwrap_or(1);
        let mut last_error = None;
        let redacted_url = redact_url(&endpoint.url);

        for attempt in 0..max_attempts {
            if attempt > 0
                && let Some(retry) = retry_config
            {
                let delay = retry.delay_for_attempt(attempt - 1);
                tracing::debug!(
                    source_id = %self.source_id,
                    url = %redacted_url,
                    name = %endpoint.name,
                    attempt = attempt + 1,
                    max_attempts = max_attempts,
                    delay_ms = delay.as_millis(),
                    "Retrying HTTP request after delay"
                );
                tokio::time::sleep(delay).await;
            }

            match self.fetch_once(endpoint).await {
                Ok(payload) => return Ok(payload),
                Err((error, retryable)) => {
                    if !retryable || attempt + 1 >= max_attempts {
                        return Err(error);
                    }
                    tracing::debug!(
                        source_id = %self.source_id,
                        url = %redacted_url,
                        name = %endpoint.name,
                        attempt = attempt + 1,
                        max_attempts = max_attempts,
                        error = %error,
                        "HTTP request failed, will retry"
                    );
                    last_error = Some(error);
                }
            }
        }

        Err(last_error.unwrap_or_else(|| Error::source("HTTP request failed after retries")))
    }

    /// Execute a single HTTP request attempt, returning (Error, is_retryable) on failure
    async fn fetch_once(
        &self,
        endpoint: &HttpClientEndpoint,
    ) -> std::result::Result<serde_json::Value, (Error, bool)> {
        fn truncate_for_error(s: &str, max_chars: usize) -> String {
            match s.char_indices().nth(max_chars) {
                Some((idx, _)) => format!("{}...(truncated)", &s[..idx]),
                None => s.to_string(),
            }
        }

        let redacted_url = redact_url(&endpoint.url);
        tracing::debug!(
            source_id = %self.source_id,
            method = %self.method,
            url = %redacted_url,
            name = %endpoint.name,
            "Sending HTTP request"
        );

        let mut request = match self.method.as_str() {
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

        let response = match request.send().await {
            Ok(resp) => resp,
            Err(e) => {
                let retryable = is_retryable_error(&e);
                tracing::debug!(
                    source_id = %self.source_id,
                    method = %self.method,
                    url = %redacted_url,
                    name = %endpoint.name,
                    error = %e,
                    retryable = retryable,
                    result = "failed",
                    "HTTP request failed to send"
                );
                return Err((
                    Error::source(format!("HTTP request to {} failed: {}", redacted_url, e)),
                    retryable,
                ));
            }
        };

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
            let body = truncate_for_error(&body_text, self.error_body_limit);
            let retryable = is_retryable_status(status);

            tracing::debug!(
                source_id = %self.source_id,
                method = %self.method,
                url = %redacted_url,
                name = %endpoint.name,
                status = %status,
                retryable = retryable,
                result = "failed",
                "HTTP request returned unexpected status"
            );

            return Err((
                Error::source(format!(
                    "HTTP request to {} returned status {}: {}",
                    redacted_url, status, body
                )),
                retryable,
            ));
        }

        tracing::debug!(
            source_id = %self.source_id,
            method = %self.method,
            url = %redacted_url,
            name = %endpoint.name,
            status = %status,
            result = "success",
            "HTTP request succeeded"
        );

        // Parse JSON - not retryable (response format issue)
        let payload: serde_json::Value = serde_json::from_str(&body_text).map_err(|e| {
            tracing::debug!(
                source_id = %self.source_id,
                url = %redacted_url,
                name = %endpoint.name,
                error = %e,
                "Failed to parse response as JSON"
            );
            (
                Error::source(format!(
                    "Failed to parse response from {} as JSON: {}",
                    redacted_url, e
                )),
                false,
            )
        })?;

        // Body validation - not retryable (response content issue)
        if let Some(ref expect) = self.expect_body {
            expect
                .validate(&body_text, &payload)
                .map_err(|e| (e, false))?;
        }

        Ok(payload)
    }
}

pub(crate) fn redact_url(url: &Url) -> String {
    let mut redacted = String::new();
    if !url.scheme().is_empty() {
        redacted.push_str(url.scheme());
        redacted.push_str("://");
    }

    if let Some(host) = url.host_str() {
        redacted.push_str(host);
    }
    if let Some(port) = url.port() {
        redacted.push(':');
        redacted.push_str(&port.to_string());
    }

    redacted.push_str(url.path());
    redacted
}

/// Check if a host refers to loopback (localhost or 127.0.0.1/::1).
fn is_loopback_host(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost")
        || host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

/// Check if an HTTP error is retryable (network/timeout errors)
fn is_retryable_error(error: &reqwest::Error) -> bool {
    error.is_connect() || error.is_timeout() || error.is_request()
}

/// Check if an HTTP status code is retryable (5xx server errors and 429 rate limit)
fn is_retryable_status(status: StatusCode) -> bool {
    status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS
}

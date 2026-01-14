//! HTTP server source for receiving webhook events.
//!
//! Binds an HTTP endpoint and emits JSON payloads as messages.

use std::net::SocketAddr;
use std::sync::Arc;

use async_trait::async_trait;
use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::post;
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use reqwest::header::HeaderName;
use tokio::sync::broadcast;

use crate::common::http::AuthConfig;
use crate::common::message::{Message, SharedMessage};
use crate::error::{Error, Result};
use crate::source::{MessageSender, Source};

/// Configuration for the HTTP server source.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct HttpServerConfig {
    /// Address to bind (e.g., "0.0.0.0:8080")
    pub bind: String,
    /// Path to receive requests (default: "/")
    #[serde(default = "default_path")]
    pub path: String,
    /// Optional authentication configuration
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth: Option<AuthConfig>,
}

fn default_path() -> String {
    "/".to_string()
}

impl HttpServerConfig {
    fn validate_and_normalize(&mut self) -> Result<SocketAddr> {
        if self.bind.trim().is_empty() {
            return Err(Error::config(
                "http_server source requires non-empty 'bind'",
            ));
        }

        let bind_addr = self.bind.parse::<SocketAddr>().map_err(|e| {
            Error::config(format!(
                "http_server source has invalid 'bind' address '{}': {}",
                self.bind, e
            ))
        })?;

        self.path = self.path.trim().to_string();
        if self.path.is_empty() {
            return Err(Error::config(
                "http_server source requires non-empty 'path'",
            ));
        }
        if !self.path.starts_with('/') {
            return Err(Error::config(
                "http_server source 'path' must start with '/'",
            ));
        }

        if let Some(ref auth) = self.auth {
            if let AuthConfig::ApiKey { header, .. } = auth {
                HeaderName::from_bytes(header.as_bytes()).map_err(|e| {
                    Error::config(format!(
                        "http_server source has invalid auth header name '{}': {}",
                        header, e
                    ))
                })?;
            }
            if let AuthConfig::Header { name, .. } = auth {
                HeaderName::from_bytes(name.as_bytes()).map_err(|e| {
                    Error::config(format!(
                        "http_server source has invalid auth header name '{}': {}",
                        name, e
                    ))
                })?;
            }
        }

        Ok(bind_addr)
    }
}

/// HTTP server source that accepts webhook events.
#[derive(Debug)]
pub struct HttpServerSource {
    id: String,
    config: HttpServerConfig,
    bind_addr: SocketAddr,
}

impl HttpServerSource {
    /// Create a new HTTP server source.
    pub fn new(id: impl Into<String>, config: HttpServerConfig) -> Result<Self> {
        let mut config = config;
        let bind_addr = config.validate_and_normalize()?;
        Ok(Self {
            id: id.into(),
            config,
            bind_addr,
        })
    }
}

#[derive(Clone)]
struct HttpServerState {
    id: String,
    sender: MessageSender,
    auth: Option<AuthConfig>,
}

fn auth_is_valid(headers: &HeaderMap, auth: &AuthConfig) -> bool {
    match auth {
        AuthConfig::Basic { username, password } => {
            let credentials = format!("{}:{}", username, password);
            let expected = format!("Basic {}", BASE64.encode(credentials.as_bytes()));
            headers
                .get("authorization")
                .and_then(|value| value.to_str().ok())
                .is_some_and(|value| value == expected)
        }
        AuthConfig::Bearer { token } => {
            let expected = format!("Bearer {}", token);
            headers
                .get("authorization")
                .and_then(|value| value.to_str().ok())
                .is_some_and(|value| value == expected)
        }
        AuthConfig::ApiKey { header, key } => headers
            .get(header.as_str())
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value == key),
        AuthConfig::Header { name, value } => headers
            .get(name.as_str())
            .and_then(|value| value.to_str().ok())
            .is_some_and(|header_value| header_value == value),
    }
}

async fn handle_request(
    State(state): State<Arc<HttpServerState>>,
    headers: HeaderMap,
    body: Bytes,
) -> impl IntoResponse {
    if let Some(ref auth) = state.auth
        && !auth_is_valid(&headers, auth)
    {
        tracing::warn!(source_id = %state.id, "Unauthorized HTTP request");
        return (StatusCode::UNAUTHORIZED, "unauthorized");
    }

    let payload = if body.is_empty() {
        serde_json::Value::Null
    } else {
        match serde_json::from_slice::<serde_json::Value>(&body) {
            Ok(value) => value,
            Err(err) => {
                tracing::warn!(
                    source_id = %state.id,
                    error = %err,
                    "Invalid JSON payload"
                );
                return (StatusCode::BAD_REQUEST, "invalid json");
            }
        }
    };

    let message: SharedMessage = Arc::new(Message::new(&state.id, payload));
    if state.sender.send(message).is_err() {
        tracing::warn!(source_id = %state.id, "No active subscribers for HTTP server source");
        return (StatusCode::SERVICE_UNAVAILABLE, "no subscribers");
    }

    tracing::debug!(source_id = %state.id, "HTTP request accepted");
    (StatusCode::OK, "ok")
}

#[async_trait]
impl Source for HttpServerSource {
    fn id(&self) -> &str {
        &self.id
    }

    async fn run(
        &self,
        sender: MessageSender,
        mut shutdown: broadcast::Receiver<()>,
    ) -> Result<()> {
        let state = Arc::new(HttpServerState {
            id: self.id.clone(),
            sender,
            auth: self.config.auth.clone(),
        });

        let router = Router::new()
            .route(self.config.path.as_str(), post(handle_request))
            .with_state(state);

        let listener = tokio::net::TcpListener::bind(self.bind_addr)
            .await
            .map_err(|e| {
                Error::source(format!(
                    "http_server source failed to bind to {}: {}",
                    self.bind_addr, e
                ))
            })?;

        tracing::info!(
            source_id = %self.id,
            bind = %self.bind_addr,
            path = %self.config.path,
            "HTTP server source started"
        );

        axum::serve(listener, router)
            .with_graceful_shutdown(async move {
                let _ = shutdown.recv().await;
            })
            .await
            .map_err(|e| Error::source(format!("http_server source error: {}", e)))?;

        tracing::info!(source_id = %self.id, "HTTP server source shut down");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_path() {
        let cfg = HttpServerConfig {
            bind: "127.0.0.1:8080".to_string(),
            path: default_path(),
            auth: None,
        };
        assert_eq!(cfg.path, "/");
    }

    #[test]
    fn test_new_requires_bind() {
        let cfg = HttpServerConfig {
            bind: "".to_string(),
            path: "/".to_string(),
            auth: None,
        };
        let result = HttpServerSource::new("test", cfg);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("bind"));
    }

    #[test]
    fn test_new_rejects_invalid_bind() {
        let cfg = HttpServerConfig {
            bind: "invalid".to_string(),
            path: "/".to_string(),
            auth: None,
        };
        let result = HttpServerSource::new("test", cfg);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("invalid"));
    }

    #[test]
    fn test_new_rejects_invalid_path() {
        let cfg = HttpServerConfig {
            bind: "127.0.0.1:8080".to_string(),
            path: "no-slash".to_string(),
            auth: None,
        };
        let result = HttpServerSource::new("test", cfg);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("path"));
    }
}

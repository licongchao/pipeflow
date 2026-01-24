//! HTTP server sink for serving the latest message over HTTP.

use std::net::SocketAddr;
use std::sync::Arc;

use async_trait::async_trait;
use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::get;
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use reqwest::header::HeaderName;
use tokio::sync::RwLock;
use tokio::task::JoinHandle;

use crate::common::http::AuthConfig;
use crate::common::message::SharedMessage;
use crate::error::{Error, Result};
use crate::sink::{Sink, SinkDecision};

/// Configuration for the HTTP server sink.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct HttpServerSinkConfig {
    /// Address to bind (e.g., "0.0.0.0:8081")
    pub bind: String,
    /// Path to serve requests (default: "/")
    #[serde(default = "default_path")]
    pub path: String,
    /// Optional authentication configuration
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth: Option<AuthConfig>,
}

fn default_path() -> String {
    "/".to_string()
}

impl HttpServerSinkConfig {
    fn validate_and_normalize(&mut self) -> Result<SocketAddr> {
        if self.bind.trim().is_empty() {
            return Err(Error::config("http_server sink requires non-empty 'bind'"));
        }

        let bind_addr = self.bind.parse::<SocketAddr>().map_err(|e| {
            Error::config(format!(
                "http_server sink has invalid 'bind' address '{}': {}",
                self.bind, e
            ))
        })?;

        self.path = self.path.trim().to_string();
        if self.path.is_empty() {
            return Err(Error::config("http_server sink requires non-empty 'path'"));
        }
        if !self.path.starts_with('/') {
            return Err(Error::config("http_server sink 'path' must start with '/'"));
        }

        if let Some(ref auth) = self.auth {
            if let AuthConfig::ApiKey { header, .. } = auth {
                HeaderName::from_bytes(header.as_bytes()).map_err(|e| {
                    Error::config(format!(
                        "http_server sink has invalid auth header name '{}': {}",
                        header, e
                    ))
                })?;
            }
            if let AuthConfig::Header { name, .. } = auth {
                HeaderName::from_bytes(name.as_bytes()).map_err(|e| {
                    Error::config(format!(
                        "http_server sink has invalid auth header name '{}': {}",
                        name, e
                    ))
                })?;
            }
        }

        Ok(bind_addr)
    }
}

struct HttpServerState {
    id: String,
    latest: RwLock<Option<SharedMessage>>,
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

async fn handle_latest(
    State(state): State<Arc<HttpServerState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if let Some(ref auth) = state.auth
        && !auth_is_valid(&headers, auth)
    {
        tracing::warn!(sink_id = %state.id, "Unauthorized HTTP request");
        return (StatusCode::UNAUTHORIZED, "unauthorized").into_response();
    }

    let latest = state.latest.read().await.clone();
    let Some(msg) = latest else {
        return StatusCode::NO_CONTENT.into_response();
    };

    let payload = serde_json::to_value(msg.as_ref()).unwrap_or_else(
        |e| serde_json::json!({"error": "serialize_failed", "details": e.to_string()}),
    );
    (StatusCode::OK, axum::Json(payload)).into_response()
}

/// HTTP server sink that exposes the latest message over HTTP.
pub struct HttpServerSink {
    id: String,
    state: Arc<HttpServerState>,
    task: JoinHandle<()>,
}

impl HttpServerSink {
    /// Create a new HTTP server sink.
    pub async fn new(id: impl Into<String>, config: HttpServerSinkConfig) -> Result<Self> {
        let mut config = config;
        let bind_addr = config.validate_and_normalize()?;
        let id = id.into();

        let state = Arc::new(HttpServerState {
            id: id.clone(),
            latest: RwLock::new(None),
            auth: config.auth.clone(),
        });

        let router = Router::new()
            .route(config.path.as_str(), get(handle_latest))
            .with_state(Arc::clone(&state));

        let listener = tokio::net::TcpListener::bind(bind_addr)
            .await
            .map_err(|e| {
                Error::sink(format!(
                    "http_server sink failed to bind to {}: {}",
                    bind_addr, e
                ))
            })?;

        tracing::info!(
            sink_id = %id,
            bind = %bind_addr,
            path = %config.path,
            "HTTP server sink started"
        );

        let log_id = id.clone();
        let task = tokio::spawn(async move {
            if let Err(e) = axum::serve(listener, router).await {
                tracing::error!(sink_id = %log_id, error = %e, "HTTP server sink failed");
            }
        });

        Ok(Self { id, state, task })
    }
}

impl Drop for HttpServerSink {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[async_trait]
impl Sink for HttpServerSink {
    fn id(&self) -> &str {
        &self.id
    }

    async fn process(&self, msg: SharedMessage) -> Result<SinkDecision> {
        let mut latest = self.state.latest.write().await;
        *latest = Some(msg);
        Ok(SinkDecision::default())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_path() {
        let cfg = HttpServerSinkConfig {
            bind: "127.0.0.1:8081".to_string(),
            path: default_path(),
            auth: None,
        };
        assert_eq!(cfg.path, "/");
    }

    #[test]
    fn test_new_requires_bind() {
        let cfg = HttpServerSinkConfig {
            bind: "".to_string(),
            path: "/".to_string(),
            auth: None,
        };
        let result = futures::executor::block_on(HttpServerSink::new("test", cfg));
        let err = match result {
            Ok(_) => panic!("expected bind error"),
            Err(err) => err,
        };
        assert!(err.to_string().contains("bind"));
    }
}

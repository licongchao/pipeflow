//! Internal API server for health checks and metrics.
//!
//! # Security Model
//!
//! This API server is designed for **internal use only** and binds to localhost
//! (`127.0.0.1`) by default. It provides unauthenticated access to health and
//! metrics endpoints for local monitoring tools and sidecar containers.
//!
//! **Important:** If you need to expose these endpoints externally, use a reverse
//! proxy (e.g., nginx, envoy) with appropriate authentication and access controls.

use std::net::SocketAddr;
use std::sync::Arc;

use axum::{
    Json, Router,
    extract::{ConnectInfo, State},
    http::StatusCode,
    routing::get,
};
use serde_json::Value;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use crate::config::Config;
use crate::engine::PipelineMetrics;

/// Shared application state.
#[derive(Clone)]
struct AppState {
    metrics: Arc<PipelineMetrics>,
    config: Config,
}

/// Result of API server startup attempt.
pub struct ApiServerHandle {
    /// Background task handle for the server.
    pub task: JoinHandle<()>,
    /// Receiver for startup status (Ok = bound successfully, Err = failed to bind).
    pub startup_rx: oneshot::Receiver<Result<SocketAddr, String>>,
}

/// Start the API server in a background task.
///
/// The server binds to the configured address (default: `127.0.0.1:8000`) and
/// exposes endpoints for health, metrics, config, and graph.
///
/// Returns a handle containing both the task and a channel to check startup status.
pub fn start(config: Config, metrics: Arc<PipelineMetrics>) -> ApiServerHandle {
    let (startup_tx, startup_rx) = oneshot::channel();
    let api_config = config.system.api.clone();

    let state = AppState { metrics, config };

    let task = tokio::spawn(async move {
        let port = api_config.port();
        let bind_addr = api_config.bind();

        // Parse bind address
        let addr: SocketAddr = match format!("{}:{}", bind_addr, port).parse() {
            Ok(addr) => addr,
            Err(e) => {
                let err_msg = format!("Invalid bind address '{}:{}': {}", bind_addr, port, e);
                tracing::error!("{}", err_msg);
                let _ = startup_tx.send(Err(err_msg));
                return;
            }
        };

        let app = Router::new()
            .route("/health", get(health_handler))
            .route("/metrics", get(metrics_handler))
            .route("/config", get(config_handler))
            .route("/config/graph", get(graph_handler))
            .with_state(state);

        match tokio::net::TcpListener::bind(addr).await {
            Ok(listener) => {
                tracing::info!(bind = %addr, "API server started (internal only)");
                let _ = startup_tx.send(Ok(addr));
                if let Err(e) = axum::serve(
                    listener,
                    app.into_make_service_with_connect_info::<SocketAddr>(),
                )
                .await
                {
                    tracing::error!(error = %e, "API server failed");
                }
            }
            Err(e) => {
                let err_msg = format!("Failed to bind API server to {}: {}", addr, e);
                tracing::error!("{}", err_msg);
                let _ = startup_tx.send(Err(err_msg));
            }
        }
    });

    ApiServerHandle { task, startup_rx }
}

async fn health_handler() -> Json<Value> {
    Json(serde_json::json!({
        "status": "ok"
    }))
}

async fn config_handler(
    State(state): State<AppState>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
) -> Result<Json<Value>, StatusCode> {
    // Restrict access to localhost only
    if !addr.ip().is_loopback() {
        return Err(StatusCode::FORBIDDEN);
    }

    match serde_json::to_value(&state.config) {
        Ok(mut v) => {
            redact_val(&mut v);
            Ok(Json(v))
        }
        Err(e) => Ok(Json(serde_json::json!({
            "error": "failed to serialize config",
            "details": e.to_string()
        }))),
    }
}

/// Recursively redact sensitive values in JSON
fn redact_val(v: &mut Value) {
    match v {
        Value::Object(map) => {
            for (k, v) in map.iter_mut() {
                // Check if key contains sensitive keywords
                let k_lower = k.to_lowercase();
                if k_lower.contains("token")
                    || k_lower.contains("password")
                    || k_lower.contains("secret")
                    || k_lower.contains("key")
                    || k_lower.contains("connection_string")
                    || k_lower.contains("dsn")
                {
                    *v = Value::String("***".to_string());
                } else {
                    redact_val(v);
                }
            }
        }
        Value::Array(arr) => {
            for v in arr {
                redact_val(v);
            }
        }
        _ => {}
    }
}

async fn graph_handler(State(state): State<AppState>) -> Json<Value> {
    let config = &state.config;
    let mut nodes = Vec::new();
    let mut edges = Vec::new();

    // Collect sources
    for source in &config.pipeline.sources {
        nodes.push(serde_json::json!({
            "id": source.id,
            "type": "source",
            "kind": source.source_type,
        }));
    }

    // Collect transforms
    for transform in &config.pipeline.transforms {
        nodes.push(serde_json::json!({
            "id": transform.id,
            "type": "transform",
            "steps": transform.steps.len(),
        }));
    }

    // Collect sinks
    for sink in &config.pipeline.sinks {
        nodes.push(serde_json::json!({
            "id": sink.id,
            "type": "sink",
            "kind": sink.sink_type,
        }));
    }

    // Collect edges
    for (from, to) in config.input_edges() {
        edges.push(serde_json::json!({
            "from": from,
            "to": to,
        }));
    }

    Json(serde_json::json!({
        "nodes": nodes,
        "edges": edges,
    }))
}

/// Prometheus metric definition.
struct Metric {
    name: &'static str,
    help: &'static str,
    value: u64,
}

impl Metric {
    /// Format as Prometheus text exposition format.
    fn to_prometheus(&self) -> String {
        format!(
            "# HELP {} {}\n# TYPE {} counter\n{} {}\n",
            self.name, self.help, self.name, self.name, self.value
        )
    }
}

async fn metrics_handler(State(state): State<AppState>) -> String {
    let snapshot = state.metrics.snapshot();

    let metrics = [
        Metric {
            name: "pipeflow_messages_sent_total",
            help: "Total messages sent by sources",
            value: snapshot.messages_sent,
        },
        Metric {
            name: "pipeflow_messages_received_total",
            help: "Total messages received by sinks",
            value: snapshot.messages_received,
        },
        Metric {
            name: "pipeflow_messages_dropped_total",
            help: "Total messages dropped due to buffer overflow",
            value: snapshot.messages_dropped,
        },
        Metric {
            name: "pipeflow_errors_total",
            help: "Total processing errors",
            value: snapshot.errors,
        },
        Metric {
            name: "pipeflow_dlq_sent_total",
            help: "Total messages sent to DLQ",
            value: snapshot.dlq_sent,
        },
        Metric {
            name: "pipeflow_audit_dropped_total",
            help: "Total audit records dropped",
            value: snapshot.audit_dropped,
        },
    ];

    metrics.iter().map(Metric::to_prometheus).collect()
}

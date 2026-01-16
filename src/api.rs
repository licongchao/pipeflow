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

use axum::{Json, Router, extract::State, routing::get};
use serde_json::Value;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use crate::config::SystemApiConfig;
use crate::engine::PipelineMetrics;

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
/// exposes `/health` and `/metrics` endpoints without authentication.
///
/// Returns a handle containing both the task and a channel to check startup status.
pub fn start(config: SystemApiConfig, metrics: Arc<PipelineMetrics>) -> ApiServerHandle {
    let (startup_tx, startup_rx) = oneshot::channel();

    let task = tokio::spawn(async move {
        let port = config.port();
        let bind_addr = config.bind();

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
            .with_state(metrics);

        match tokio::net::TcpListener::bind(addr).await {
            Ok(listener) => {
                tracing::info!(bind = %addr, "API server started (internal only)");
                let _ = startup_tx.send(Ok(addr));
                if let Err(e) = axum::serve(listener, app).await {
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

async fn metrics_handler(State(metrics): State<Arc<PipelineMetrics>>) -> String {
    let snapshot = metrics.snapshot();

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

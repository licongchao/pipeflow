//! API server for health checks and metrics

use std::net::SocketAddr;
use std::sync::Arc;

use axum::{Json, Router, extract::State, routing::get};
use serde_json::Value;
use tokio::task::JoinHandle;

use crate::config::SystemApiConfig;
use crate::engine::PipelineMetrics;

struct AppState {
    metrics: Arc<PipelineMetrics>,
}

/// Start the API server in a background task
pub fn start(config: SystemApiConfig, metrics: Arc<PipelineMetrics>) -> JoinHandle<()> {
    tokio::spawn(async move {
        let port = config.port();
        let addr = SocketAddr::from(([0, 0, 0, 0], port));

        let state = Arc::new(AppState { metrics });

        let app = Router::new()
            .route("/health", get(health_handler))
            .route("/metrics", get(metrics_handler))
            .with_state(state);

        tracing::info!(port = port, "Starting API server");

        let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
        axum::serve(listener, app).await.unwrap();
    })
}

async fn health_handler() -> Json<Value> {
    Json(serde_json::json!({
        "status": "ok"
    }))
}

async fn metrics_handler(State(state): State<Arc<AppState>>) -> Json<Value> {
    let snapshot = state.metrics.snapshot();
    Json(serde_json::to_value(snapshot).unwrap())
}

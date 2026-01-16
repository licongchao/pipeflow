//! E2E tests for System API.
//!
//! Tests:
//! - /health endpoint
//! - /metrics endpoint
//! - /config endpoint
//! - /config/graph endpoint

#![cfg(all(feature = "api", feature = "http-server"))]

mod common;

use common::{TestHarness, allocate_local_port, default_test_timeout};
use serde_json::Value;
use std::time::Duration;

/// GET JSON with retry
async fn get_json_with_retry(url: &str) -> Value {
    let client = reqwest::Client::new();
    let mut last_err = None;
    for _ in 0..20 {
        match client.get(url).send().await {
            Ok(res) => {
                if res.status().is_success() {
                    return res.json().await.expect("Failed to parse JSON");
                } else {
                    last_err = Some(format!("Status: {}", res.status()));
                }
            }
            Err(err) => last_err = Some(err.to_string()),
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("Failed to GET {} after retries: {:?}", url, last_err);
}

#[tokio::test]
async fn test_system_api_endpoints() {
    if common::skip_if_no_network() {
        return;
    }

    let harness = TestHarness::new().await;
    let port = allocate_local_port();
    let bind = format!("127.0.0.1:{}", port);
    let base_url = format!("http://{}", bind);

    let config = format!(
        r#"
global:
  api:
    enabled: true
    bind: "127.0.0.1"
    port: {port}

pipeline:
  sources:
    - id: tick
      type: file
      config:
        path: "/dev/null"
        token: "my-secret-token"
  transforms:
    - id: t1
      inputs: [tick]
      outputs: [out]
  sinks:
    - id: out
      type: console
      config: {{}}
"#,
        port = port
    );

    let (shutdown_tx, handle) = harness.run_pipeline(&config).await;

    // Test /health
    let health = get_json_with_retry(&format!("{}/health", base_url)).await;
    assert_eq!(health["status"], "ok");

    // Test /metrics
    // Metrics returns text, not JSON, so we use reqwest directly
    let metrics = reqwest::get(&format!("{}/metrics", base_url))
        .await
        .expect("Failed to get metrics")
        .text()
        .await
        .expect("Failed to read metrics text");
    assert!(metrics.contains("pipeflow_messages_sent_total"));

    // Test /config
    let config_json = get_json_with_retry(&format!("{}/config", base_url)).await;
    assert_eq!(config_json["system"]["api"]["port"], port);
    assert_eq!(config_json["pipeline"]["sources"][0]["id"], "tick");
    assert_eq!(
        config_json["pipeline"]["sources"][0]["config"]["token"],
        "***"
    );

    // Test /config/graph
    let graph = get_json_with_retry(&format!("{}/config/graph", base_url)).await;
    let nodes = graph["nodes"].as_array().expect("nodes should be array");
    let edges = graph["edges"].as_array().expect("edges should be array");

    // Check nodes (tick, t1, out)
    assert!(
        nodes
            .iter()
            .any(|n| n["id"] == "tick" && n["type"] == "source")
    );
    assert!(
        nodes
            .iter()
            .any(|n| n["id"] == "t1" && n["type"] == "transform")
    );
    assert!(
        nodes
            .iter()
            .any(|n| n["id"] == "out" && n["type"] == "sink")
    );

    // Check edges (tick->t1, t1->out)
    assert!(edges.iter().any(|e| e["from"] == "tick" && e["to"] == "t1"));
    assert!(edges.iter().any(|e| e["from"] == "t1" && e["to"] == "out"));

    // Check internal edges (t1 -> out is constructed from output config, and t1 input is implicit in config normalization or explicit)
    // Actually config normalization makes t1 input [tick] explicit if not already?
    // In our config we wrote: inputs: [tick], outputs: [out].
    // So edges should be exactly tick->t1 and t1->out.

    let _ = shutdown_tx.send(());
    let _ = tokio::time::timeout(default_test_timeout(), handle).await;
}

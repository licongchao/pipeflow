//! E2E tests for Split Transform Step
//!
//! These tests verify split transform behavior:
//! - Array iteration: 1 input -> N outputs based on array content
//! - Static outputs: 1 input -> N outputs based on fixed config

#![cfg(all(feature = "http-client", feature = "file"))]

use std::time::Duration;

use wiremock::matchers::{method, path};
use wiremock::{Mock, ResponseTemplate};

mod common;

/// Scenario: Split Array Iteration
///
/// Verifies that a message containing an array is split into multiple messages,
/// one for each element in the array.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_split_array_iteration() {
    if common::skip_if_no_network() {
        return;
    }

    let harness = common::TestHarness::new().await;
    let output_path = harness.output_path("output.jsonl");

    // Mock server returns a JSON with an array
    Mock::given(method("GET"))
        .and(path("/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "items": [
                {"name": "Item A", "sku": "A100"},
                {"name": "Item B", "sku": "B200"},
                {"name": "Item C", "sku": "C300"}
            ]
        })))
        .expect(1..)
        .mount(&harness.mock_server)
        .await;

    let yaml = format!(
        r#"
pipeline:
  sources:
    - id: source
      type: http_client
      config:
        urls:
          - name: "default"
            url: "{}"
        interval: "200ms"
  transforms:
    - id: split
      inputs: [source]
      outputs: [sink]
      steps:
        - type: split
          config:
            source: "$.items"
            fields:
              product_name: "$.name"
              product_sku: "$.sku"
  sinks:
    - id: sink
      type: file
      config:
        path: "{}"
"#,
        harness.mock_server.uri(),
        output_path.display()
    );

    let (shutdown_tx, engine_handle) = harness.run_pipeline(&yaml).await;

    // Wait for content
    let content = common::wait_for_file_content(&output_path, Duration::from_secs(5)).await;

    let _ = shutdown_tx.send(());
    let result = engine_handle.await.expect("Engine task panicked");
    assert!(result.is_ok());

    let lines: Vec<&str> = content.lines().collect();

    // Should have 3 messages
    assert_eq!(lines.len(), 3, "Should split into 3 messages");

    // Verify content of first message
    let msg1: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
    assert_eq!(msg1["payload"]["product_name"], "Item A");
    assert_eq!(msg1["payload"]["product_sku"], "A100");

    // Verify content of second message
    let msg2: serde_json::Value = serde_json::from_str(lines[1]).unwrap();
    assert_eq!(msg2["payload"]["product_name"], "Item B");
    assert_eq!(msg2["payload"]["product_sku"], "B200");
}

/// Scenario: Split Static Outputs
///
/// Verifies that a message is split into fixed static outputs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_split_static_outputs() {
    if common::skip_if_no_network() {
        return;
    }

    let harness = common::TestHarness::new().await;
    let output_path = harness.output_path("output.jsonl");

    // Mock server returns a simple object
    Mock::given(method("GET"))
        .and(path("/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "metrics": {
                "cpu": 80,
                "memory": 60
            },
            "host": "server-01"
        })))
        .expect(1..)
        .mount(&harness.mock_server)
        .await;

    let yaml = format!(
        r#"
pipeline:
  sources:
    - id: source
      type: http_client
      config:
        urls:
          - name: "default"
            url: "{}"
        interval: "200ms"
  transforms:
    - id: split
      inputs: [source]
      outputs: [sink]
      steps:
        - type: split
          config:
            outputs:
              - metric_name: "cpu_usage"
                value: "$.metrics.cpu"
                host: "$.host"
              - metric_name: "memory_usage"
                value: "$.metrics.memory"
                host: "$.host"
  sinks:
    - id: sink
      type: file
      config:
        path: "{}"
"#,
        harness.mock_server.uri(),
        output_path.display()
    );

    let (shutdown_tx, engine_handle) = harness.run_pipeline(&yaml).await;

    // Wait for content
    let content = common::wait_for_file_content(&output_path, Duration::from_secs(5)).await;

    let _ = shutdown_tx.send(());
    let result = engine_handle.await.expect("Engine task panicked");
    assert!(result.is_ok());

    let lines: Vec<&str> = content.lines().collect();

    // Should have 2 messages
    assert_eq!(lines.len(), 2, "Should split into 2 messages");

    // Verify content
    let msg1: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
    assert_eq!(msg1["payload"]["metric_name"], "cpu_usage");
    assert_eq!(msg1["payload"]["value"], 80);
    assert_eq!(msg1["payload"]["host"], "server-01");

    let msg2: serde_json::Value = serde_json::from_str(lines[1]).unwrap();
    assert_eq!(msg2["payload"]["metric_name"], "memory_usage");
    assert_eq!(msg2["payload"]["value"], 60);
    assert_eq!(msg2["payload"]["host"], "server-01");
}

/// Scenario: Split Defaults
///
/// Verifies that defaults are merged into each output and can be overridden.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_split_defaults() {
    let temp_dir = tempfile::tempdir().expect("Failed to create temp dir");
    let input_path = temp_dir.path().join("input.json");
    let output_path = temp_dir.path().join("output.jsonl");

    let input_payload = serde_json::json!({
        "timestamp": 1234567890,
        "metrics": {
            "a": 100,
            "b": 99.9
        }
    });
    std::fs::write(&input_path, serde_json::to_string(&input_payload).unwrap())
        .expect("Failed to write input file");

    let yaml = format!(
        r#"
pipeline:
  sources:
    - id: input
      type: file
      config:
        path: "{input_path}"
        format: json
        mode: oneshot
  transforms:
    - id: split_defaults
      inputs: [input]
      outputs: [out]
      steps:
        - type: split
          config:
            defaults:
              unit: "count"
              source: "test_data"
              timestamp: "$.timestamp"
            outputs:
              - name: "metric_a"
                value: "$.metrics.a"
              - name: "metric_b"
                value: "$.metrics.b"
                unit: "percent"
  sinks:
    - id: out
      type: file
      config:
        path: "{output_path}"
"#,
        input_path = input_path.display(),
        output_path = output_path.display()
    );

    let (shutdown_tx, engine_handle) = common::run_engine(&yaml).await;
    let lines = common::wait_for_lines(&output_path, 2, Duration::from_secs(5)).await;

    let _ = shutdown_tx.send(());
    let _ = engine_handle.await;

    let mut metrics = Vec::new();
    for line in lines {
        if let Ok(val) = serde_json::from_str::<serde_json::Value>(&line) {
            metrics.push(val);
        }
    }
    assert_eq!(metrics.len(), 2, "Should have 2 output metrics");

    let find_metric = |name: &str| {
        metrics
            .iter()
            .find(|v| v["payload"]["name"] == name)
            .cloned()
    };

    let m_a = find_metric("metric_a").expect("metric_a not found");
    assert_eq!(m_a["payload"]["value"], 100);
    assert_eq!(m_a["payload"]["unit"], "count");
    assert_eq!(m_a["payload"]["source"], "test_data");
    assert_eq!(m_a["payload"]["timestamp"], 1234567890);

    let m_b = find_metric("metric_b").expect("metric_b not found");
    assert_eq!(m_b["payload"]["value"], 99.9);
    assert_eq!(m_b["payload"]["unit"], "percent");
    assert_eq!(m_b["payload"]["source"], "test_data");
    assert_eq!(m_b["payload"]["timestamp"], 1234567890);
}

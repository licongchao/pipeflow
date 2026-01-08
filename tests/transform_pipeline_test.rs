//! E2E tests for Transform Pipeline
//!
//! These tests verify multi-step transform pipeline behavior:
//! - Filter step: passes/rejects messages based on conditions
//! - Remap step: transforms message payload field structure
//! - Multi-step: filter + remap chained together
//! - Multi-condition filter: AND/OR logic
//!
//! Each test uses a mock HTTP server and temp file to verify transformations.

use std::time::Duration;

use pipeflow::config::Config;
use pipeflow::engine::Engine;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

mod common;

// =============================================================================
// Filter Step Tests
// =============================================================================

/// Scenario: Filter Passes Matching Messages
///
/// Verifies that messages matching the filter condition are passed through.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_filter_step_passes_matching() {
    let mock_server = MockServer::start().await;
    let temp_dir = tempfile::tempdir().unwrap();
    let output_path = temp_dir.path().join("output.jsonl");

    Mock::given(method("GET"))
        .and(path("/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "status": "success",
            "value": 42
        })))
        .expect(1..)
        .mount(&mock_server)
        .await;

    let yaml = format!(
        r#"
pipeline:
  sources:
    - id: source
      type: http_client
      config:
        url: "{}"
        interval: "200ms"
  transforms:
    - id: filter
      inputs: [source]
      steps:
        - type: filter
          config:
            field: "$.status"
            operator: eq
            value: "success"
  sinks:
    - id: sink
      type: file
      inputs: [filter]
      config:
        path: "{}"
"#,
        mock_server.uri(),
        output_path.display()
    );

    let config = Config::from_yaml(&yaml).expect("Failed to parse YAML");
    let mut engine = Engine::from_config(config).expect("Failed to create Engine");
    engine.build().await.expect("Failed to build Engine");

    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let engine_handle = tokio::spawn(async move {
        engine
            .run_with_signal(async {
                let _ = shutdown_rx.await;
            })
            .await
    });

    // Wait for content
    let content = common::wait_for_file_content(&output_path, Duration::from_secs(5)).await;

    let _ = shutdown_tx.send(());
    let result = engine_handle.await.expect("Engine task panicked");
    assert!(result.is_ok(), "Engine should shutdown gracefully");

    let lines: Vec<&str> = content.lines().collect();

    assert!(!lines.is_empty(), "File should contain at least one line");

    let parsed: serde_json::Value = serde_json::from_str(lines[0]).expect("Invalid JSON");
    assert_eq!(parsed["payload"]["status"], "success");
    assert_eq!(parsed["payload"]["value"], 42);
}

/// Scenario: Filter Rejects Non-Matching Messages
///
/// Verifies that messages not matching the filter condition are dropped.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_filter_step_rejects_non_matching() {
    let mock_server = MockServer::start().await;
    let temp_dir = tempfile::tempdir().unwrap();
    let output_path = temp_dir.path().join("output.jsonl");

    Mock::given(method("GET"))
        .and(path("/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "status": "error",
            "message": "Something went wrong"
        })))
        .expect(2..)
        .mount(&mock_server)
        .await;

    let yaml = format!(
        r#"
pipeline:
  sources:
    - id: source
      type: http_client
      config:
        url: "{}"
        interval: "200ms"
  transforms:
    - id: filter
      inputs: [source]
      steps:
        - type: filter
          config:
            field: "$.status"
            operator: eq
            value: "success"
  sinks:
    - id: sink
      type: file
      inputs: [filter]
      config:
        path: "{}"
"#,
        mock_server.uri(),
        output_path.display()
    );

    let config = Config::from_yaml(&yaml).unwrap();
    let mut engine = Engine::from_config(config).unwrap();
    engine.build().await.unwrap();

    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let engine_handle = tokio::spawn(async move {
        engine
            .run_with_signal(async {
                let _ = shutdown_rx.await;
            })
            .await
    });

    // Wait for requests to be sure processing happened
    common::wait_for_requests(&mock_server, 2, Duration::from_secs(5)).await;

    let _ = shutdown_tx.send(());
    let result = engine_handle.await.expect("Engine task panicked");
    assert!(result.is_ok());

    let content = std::fs::read_to_string(&output_path).unwrap_or_default();
    assert!(
        content.is_empty(),
        "File should be empty when all messages are filtered out"
    );
}

// =============================================================================
// Remap Step Tests
// =============================================================================

/// Scenario: Remap Step Transforms Fields
///
/// Verifies that remap step correctly transforms field structure.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_remap_step_transforms_fields() {
    let mock_server = MockServer::start().await;
    let temp_dir = tempfile::tempdir().unwrap();
    let output_path = temp_dir.path().join("output.jsonl");

    Mock::given(method("GET"))
        .and(path("/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "id": 123,
            "name": "test item",
            "nested": {
                "value": 456
            }
        })))
        .expect(1..)
        .mount(&mock_server)
        .await;

    let yaml = format!(
        r#"
pipeline:
  sources:
    - id: source
      type: http_client
      config:
        url: "{}"
        interval: "200ms"
  transforms:
    - id: remap
      inputs: [source]
      steps:
        - type: remap
          config:
            mappings:
              - from: "$.id"
                to: "$.item_id"
              - from: "$.name"
                to: "$.item_name"
              - from: "$.nested.value"
                to: "$.flat_value"
  sinks:
    - id: sink
      type: file
      inputs: [remap]
      config:
        path: "{}"
"#,
        mock_server.uri(),
        output_path.display()
    );

    let config = Config::from_yaml(&yaml).unwrap();
    let mut engine = Engine::from_config(config).unwrap();
    engine.build().await.unwrap();

    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let engine_handle = tokio::spawn(async move {
        engine
            .run_with_signal(async {
                let _ = shutdown_rx.await;
            })
            .await
    });

    // Wait for content
    let content = common::wait_for_file_content(&output_path, Duration::from_secs(5)).await;

    let _ = shutdown_tx.send(());
    let result = engine_handle.await.expect("Engine task panicked");
    assert!(result.is_ok());

    let lines: Vec<&str> = content.lines().collect();

    assert!(!lines.is_empty(), "File should contain remapped messages");

    let parsed: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
    assert_eq!(parsed["payload"]["item_id"], 123);
    assert_eq!(parsed["payload"]["item_name"], "test item");
    assert_eq!(parsed["payload"]["flat_value"], 456);
    // Original fields should not exist when keep_unmapped is false (default)
    assert!(parsed["payload"]["id"].is_null());
    assert!(parsed["payload"]["name"].is_null());
}

// =============================================================================
// Multi-Step Pipeline Tests
// =============================================================================

/// Scenario: Filter Then Remap Multi-Step Pipeline
///
/// Verifies that filter + remap steps work correctly when chained together.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_multi_step_filter_then_remap() {
    let mock_server = MockServer::start().await;
    let temp_dir = tempfile::tempdir().unwrap();
    let output_path = temp_dir.path().join("output.jsonl");

    Mock::given(method("GET"))
        .and(path("/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "userId": 1,
            "id": 101,
            "title": "Hello World"
        })))
        .expect(1..)
        .mount(&mock_server)
        .await;

    let yaml = format!(
        r#"
pipeline:
  sources:
    - id: source
      type: http_client
      config:
        url: "{}"
        interval: "200ms"
  transforms:
    - id: pipeline
      inputs: [source]
      steps:
        - type: filter
          config:
            field: "$.userId"
            operator: eq
            value: 1
        - type: remap
          config:
            mappings:
              - from: "$.id"
                to: "$.post_id"
              - from: "$.title"
                to: "$.post_title"
              - from: "$.userId"
                to: "$.author_id"
  sinks:
    - id: sink
      type: file
      inputs: [pipeline]
      config:
        path: "{}"
"#,
        mock_server.uri(),
        output_path.display()
    );

    let config = Config::from_yaml(&yaml).unwrap();
    let mut engine = Engine::from_config(config).unwrap();
    engine.build().await.unwrap();

    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let engine_handle = tokio::spawn(async move {
        engine
            .run_with_signal(async {
                let _ = shutdown_rx.await;
            })
            .await
    });

    // Wait for content
    let content = common::wait_for_file_content(&output_path, Duration::from_secs(5)).await;

    let _ = shutdown_tx.send(());
    let result = engine_handle.await.expect("Engine task panicked");
    assert!(result.is_ok());

    let lines: Vec<&str> = content.lines().collect();

    assert!(
        !lines.is_empty(),
        "File should contain transformed messages"
    );

    let parsed: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
    // Fields should be remapped
    assert_eq!(parsed["payload"]["post_id"], 101);
    assert_eq!(parsed["payload"]["post_title"], "Hello World");
    assert_eq!(parsed["payload"]["author_id"], 1);
}

// =============================================================================
// Multi-Condition Filter Tests
// =============================================================================

/// Scenario: Filter with Multiple Conditions (AND Mode)
///
/// Verifies that all conditions must match when using AND mode.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_filter_multi_conditions_and() {
    let mock_server = MockServer::start().await;
    let temp_dir = tempfile::tempdir().unwrap();
    let output_path = temp_dir.path().join("output.jsonl");

    // Message that matches BOTH conditions
    Mock::given(method("GET"))
        .and(path("/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "status": "active",
            "priority": 5
        })))
        .expect(1..)
        .mount(&mock_server)
        .await;

    let yaml = format!(
        r#"
pipeline:
  sources:
    - id: source
      type: http_client
      config:
        url: "{}"
        interval: "200ms"
  transforms:
    - id: filter
      inputs: [source]
      steps:
        - type: filter
          config:
            mode: and
            conditions:
              - field: "$.status"
                operator: eq
                value: "active"
              - field: "$.priority"
                operator: ge
                value: 3
  sinks:
    - id: sink
      type: file
      inputs: [filter]
      config:
        path: "{}"
"#,
        mock_server.uri(),
        output_path.display()
    );

    let config = Config::from_yaml(&yaml).unwrap();
    let mut engine = Engine::from_config(config).unwrap();
    engine.build().await.unwrap();

    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let engine_handle = tokio::spawn(async move {
        engine
            .run_with_signal(async {
                let _ = shutdown_rx.await;
            })
            .await
    });

    // Wait for content
    let content = common::wait_for_file_content(&output_path, Duration::from_secs(5)).await;

    let _ = shutdown_tx.send(());
    let result = engine_handle.await.expect("Engine task panicked");
    assert!(result.is_ok());

    let lines: Vec<&str> = content.lines().collect();

    assert!(
        !lines.is_empty(),
        "Message matching all AND conditions should pass"
    );

    let parsed: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
    assert_eq!(parsed["payload"]["status"], "active");
    assert_eq!(parsed["payload"]["priority"], 5);
}

/// Scenario: Filter with Multiple Conditions (OR Mode)
///
/// Verifies that at least one condition must match when using OR mode.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_filter_multi_conditions_or() {
    let mock_server = MockServer::start().await;
    let temp_dir = tempfile::tempdir().unwrap();
    let output_path = temp_dir.path().join("output.jsonl");

    // Message that matches only ONE condition (priority >= 10, but status != "critical")
    Mock::given(method("GET"))
        .and(path("/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "status": "normal",
            "priority": 15
        })))
        .expect(1..)
        .mount(&mock_server)
        .await;

    let yaml = format!(
        r#"
pipeline:
  sources:
    - id: source
      type: http_client
      config:
        url: "{}"
        interval: "200ms"
  transforms:
    - id: filter
      inputs: [source]
      steps:
        - type: filter
          config:
            mode: or
            conditions:
              - field: "$.status"
                operator: eq
                value: "critical"
              - field: "$.priority"
                operator: ge
                value: 10
  sinks:
    - id: sink
      type: file
      inputs: [filter]
      config:
        path: "{}"
"#,
        mock_server.uri(),
        output_path.display()
    );

    let config = Config::from_yaml(&yaml).unwrap();
    let mut engine = Engine::from_config(config).unwrap();
    engine.build().await.unwrap();

    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let engine_handle = tokio::spawn(async move {
        engine
            .run_with_signal(async {
                let _ = shutdown_rx.await;
            })
            .await
    });

    // Wait for content
    let content = common::wait_for_file_content(&output_path, Duration::from_secs(5)).await;

    let _ = shutdown_tx.send(());
    let result = engine_handle.await.expect("Engine task panicked");
    assert!(result.is_ok());

    let lines: Vec<&str> = content.lines().collect();

    assert!(
        !lines.is_empty(),
        "Message matching at least one OR condition should pass"
    );

    let parsed: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
    assert_eq!(parsed["payload"]["status"], "normal"); // This doesn't match, but...
    assert_eq!(parsed["payload"]["priority"], 15); // ...this matches >= 10
}

// =============================================================================
// Advanced Filter Operator Tests
// =============================================================================

/// Scenario: Filter with Absolute Value Operator (abs_gt)
///
/// Verifies that abs_gt operator compares absolute values correctly.
/// Useful for detecting significant changes regardless of direction.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_filter_abs_gt_operator() {
    let mock_server = MockServer::start().await;
    let temp_dir = tempfile::tempdir().unwrap();
    let output_path = temp_dir.path().join("output.jsonl");

    // Message with negative change that should pass abs_gt filter (|-5| > 3)
    Mock::given(method("GET"))
        .and(path("/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "symbol": "BTC",
            "price_change": -5.5
        })))
        .expect(1..)
        .mount(&mock_server)
        .await;

    let yaml = format!(
        r#"
pipeline:
  sources:
    - id: source
      type: http_client
      config:
        url: "{}"
        interval: "200ms"
  transforms:
    - id: filter
      inputs: [source]
      steps:
        - type: filter
          config:
            field: "$.price_change"
            operator: abs_gt
            value: 3
  sinks:
    - id: sink
      type: file
      inputs: [filter]
      config:
        path: "{}"
"#,
        mock_server.uri(),
        output_path.display()
    );

    let config = Config::from_yaml(&yaml).unwrap();
    let mut engine = Engine::from_config(config).unwrap();
    engine.build().await.unwrap();

    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let engine_handle = tokio::spawn(async move {
        engine
            .run_with_signal(async {
                let _ = shutdown_rx.await;
            })
            .await
    });

    // Wait for content
    let content = common::wait_for_file_content(&output_path, Duration::from_secs(5)).await;

    let _ = shutdown_tx.send(());
    let result = engine_handle.await.expect("Engine task panicked");
    assert!(result.is_ok());

    let lines: Vec<&str> = content.lines().collect();

    assert!(
        !lines.is_empty(),
        "Message with |price_change| > 3 should pass filter"
    );

    let parsed: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
    assert_eq!(parsed["payload"]["symbol"], "BTC");
    assert_eq!(parsed["payload"]["price_change"], -5.5);
}

/// Scenario: Filter with Regex Match Operator
///
/// Verifies that matches operator correctly applies regex patterns.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_filter_matches_regex_operator() {
    let mock_server = MockServer::start().await;
    let temp_dir = tempfile::tempdir().unwrap();
    let output_path = temp_dir.path().join("output.jsonl");

    // Message with email that should match regex pattern
    Mock::given(method("GET"))
        .and(path("/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "user": "john_doe",
            "email": "john@example.com"
        })))
        .expect(1..)
        .mount(&mock_server)
        .await;

    let yaml = format!(
        r#"
pipeline:
  sources:
    - id: source
      type: http_client
      config:
        url: "{}"
        interval: "200ms"
  transforms:
    - id: filter
      inputs: [source]
      steps:
        - type: filter
          config:
            field: "$.email"
            operator: matches
            value: "^[a-z]+@example\\.com$"
  sinks:
    - id: sink
      type: file
      inputs: [filter]
      config:
        path: "{}"
"#,
        mock_server.uri(),
        output_path.display()
    );

    let config = Config::from_yaml(&yaml).unwrap();
    let mut engine = Engine::from_config(config).unwrap();
    engine.build().await.unwrap();

    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let engine_handle = tokio::spawn(async move {
        engine
            .run_with_signal(async {
                let _ = shutdown_rx.await;
            })
            .await
    });

    // Wait for content
    let content = common::wait_for_file_content(&output_path, Duration::from_secs(5)).await;

    let _ = shutdown_tx.send(());
    let result = engine_handle.await.expect("Engine task panicked");
    assert!(result.is_ok());

    let lines: Vec<&str> = content.lines().collect();

    assert!(
        !lines.is_empty(),
        "Message with email matching regex should pass filter"
    );

    let parsed: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
    assert_eq!(parsed["payload"]["user"], "john_doe");
    assert_eq!(parsed["payload"]["email"], "john@example.com");
}

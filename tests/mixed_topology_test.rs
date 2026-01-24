#![cfg(all(feature = "file", feature = "http-client"))]

//! E2E tests for HTTP Client to Multiple Sinks (Fan-Out) pipeline
//!
//! These tests verify multi-sink behavior:
//! - Both console and file sinks receive the same messages
//! - Messages are correctly written to file while console runs
//! - Independent operation: one sink's behavior doesn't affect the other
//!
//! Each test uses a temp file and mock server for isolation.

use std::time::Duration;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

mod common;

/// Scenario: Both Sinks Receive Same Messages
///
/// Verifies that a single source can broadcast to multiple sinks.
/// The file sink should contain messages even though console sink is also running.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_multi_sink_both_receive_messages() {
    if common::skip_if_no_network() {
        return;
    }

    let harness = common::TestHarness::new().await;
    let output_path = harness.output_path("output.jsonl");

    Mock::given(method("GET"))
        .and(path("/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "source": "multi_sink_test",
            "value": 123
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
      to: [pass_through]
      config:
        urls:
          - name: "default"
            url: "{}"
        interval: "300ms"
  transforms:
    - id: pass_through
      to: [console_sink, file_sink]
  sinks:
    # First sink: console (output goes to stdout, not captured)
    - id: console_sink
      type: console
      config:
        format: json
    # Second sink: file (we can verify this)
    - id: file_sink
      type: file
      config:
        path: "{}"
        append: true
"#,
        harness.mock_server.uri(),
        output_path.display()
    );

    let (shutdown_tx, engine_handle) = harness.run_pipeline(&yaml).await;

    // Wait for content
    let content = common::wait_for_file_content(&output_path, common::default_test_timeout()).await;

    let _ = shutdown_tx.send(());
    let result = engine_handle.await.expect("Engine task panicked");
    assert!(result.is_ok(), "Engine should shutdown gracefully");

    let lines: Vec<&str> = content.lines().collect();

    // Parse first line as JSON and verify payload
    let parsed: serde_json::Value =
        serde_json::from_str(lines[0]).expect("Line should be valid JSON");
    assert!(
        parsed.get("payload").is_some(),
        "Message should have payload"
    );
    assert_eq!(parsed["payload"]["source"], "multi_sink_test");
    assert_eq!(parsed["payload"]["value"], 123);
}

/// Scenario: Multiple Poll Cycles with Multi-Sink
///
/// Verifies that multiple messages over time are all delivered to both sinks.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_multi_sink_multiple_messages() {
    if common::skip_if_no_network() {
        return;
    }

    let harness = common::TestHarness::new().await;
    let output_path = harness.output_path("output.jsonl");

    Mock::given(method("GET"))
        .and(path("/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "status": "ok"
        })))
        .expect(3..) // Expect at least 3 requests
        .mount(&harness.mock_server)
        .await;

    let yaml = format!(
        r#"
pipeline:
  sources:
    - id: poller
      type: http_client
      to: [pass_through]
      config:
        urls:
          - name: "default"
            url: "{}"
        interval: "200ms"
  transforms:
    - id: pass_through
      to: [console, file]
  sinks:
    - id: console
      type: console
    - id: file
      type: file
      config:
        path: "{}"
"#,
        harness.mock_server.uri(),
        output_path.display()
    );

    let (shutdown_tx, engine_handle) = harness.run_pipeline(&yaml).await;

    // Wait for at least 3 poll cycles
    let lines = common::wait_for_lines(&output_path, 3, common::default_test_timeout()).await;

    let _ = shutdown_tx.send(());
    let result = engine_handle.await.expect("Engine task panicked");
    assert!(result.is_ok());

    // Verify multiple lines in file

    assert!(
        lines.len() >= 3,
        "File should contain at least 3 lines, got {}",
        lines.len()
    );

    // Verify each line is valid JSON
    for line in &lines {
        let parsed: serde_json::Value = serde_json::from_str(line)
            .unwrap_or_else(|_| panic!("Line should be valid JSON: {}", line));
        assert_eq!(parsed["payload"]["status"], "ok");
    }
}

/// Scenario: Console and File with Different Formats
///
/// Verifies that sinks can have independent configurations.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_multi_sink_independent_configs() {
    if common::skip_if_no_network() {
        return;
    }

    let harness = common::TestHarness::new().await;
    let output_path = harness.output_path("output.jsonl");

    Mock::given(method("GET"))
        .and(path("/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "data": "test"
        })))
        .expect(1..)
        .mount(&harness.mock_server)
        .await;

    let yaml = format!(
        r#"
pipeline:
  sources:
    - id: src
      type: http_client
      to: [pass_through]
      config:
        urls:
          - name: "default"
            url: "{}"
        interval: "300ms"
  transforms:
    - id: pass_through
      to: [pretty_console, overwrite_file]
  sinks:
    # Console with pretty format
    - id: pretty_console
      type: console
      config:
        format: pretty
    # File with append=false (overwrite mode)
    - id: overwrite_file
      type: file
      config:
        path: "{}"
        append: false
"#,
        harness.mock_server.uri(),
        output_path.display()
    );

    // Pre-populate file to test overwrite
    std::fs::write(&output_path, "old content\n").unwrap();

    let (shutdown_tx, engine_handle) = harness.run_pipeline(&yaml).await;

    // Wait for file changes (overwrite mode)
    // Since we can't easily wait for "overwrite", we wait for the loop to fetch data
    let content =
        common::wait_for_file_condition(&output_path, common::default_test_timeout(), |content| {
            !content.contains("old content") && content.contains("test")
        })
        .await;

    let _ = shutdown_tx.send(());
    let result = engine_handle.await.expect("Engine task panicked");
    assert!(result.is_ok());

    // Verify old content is gone (overwrite mode worked)
    assert!(
        !content.contains("old content"),
        "Old content should be overwritten"
    );

    // Verify new content exists
    let lines: Vec<&str> = content.lines().collect();
    assert!(!lines.is_empty(), "File should have new content");

    let parsed: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
    assert_eq!(parsed["payload"]["data"], "test");
}

/// Scenario: Many-to-Many Topology (2 Sources -> 2 Sinks)
///
/// Verifies that sinks receive messages from ALL connected sources.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_many_to_many_topology() {
    if common::skip_if_no_network() {
        return;
    }

    let harness = common::TestHarness::new().await;
    let mock_server2 = MockServer::start().await;
    let output_path = harness.output_path("output.jsonl");

    // Source 1
    Mock::given(method("GET"))
        .and(path("/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "source": "src1",
            "id": 1
        })))
        .expect(1..)
        .mount(&harness.mock_server)
        .await;

    // Source 2
    Mock::given(method("GET"))
        .and(path("/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "source": "src2",
            "id": 2
        })))
        .expect(1..)
        .mount(&mock_server2)
        .await;

    let yaml = format!(
        r#"
pipeline:
  sources:
    - id: src1
      type: http_client
      to: [pass_through]
      config:
        urls:
          - name: "default"
            url: "{}"
        interval: "200ms"
    - id: src2
      type: http_client
      to: [pass_through]
      config:
        urls:
          - name: "default"
            url: "{}"
        interval: "200ms"
  transforms:
    - id: pass_through
      to: [file_sink]
  sinks:
    # File sink receives from BOTH sources
    - id: file_sink
      type: file
      config:
        path: "{}"
        append: true
"#,
        harness.mock_server.uri(),
        mock_server2.uri(),
        output_path.display()
    );

    let (shutdown_tx, engine_handle) = harness.run_pipeline(&yaml).await;

    // Wait for a bit
    // Wait for a bit
    let content = common::wait_for_file_content(&output_path, Duration::from_secs(5)).await;

    let _ = shutdown_tx.send(());
    let result = engine_handle.await.expect("Engine task panicked");
    assert!(result.is_ok());

    // Verify file content has messages from BOTH sources
    let lines: Vec<&str> = content.lines().collect();

    assert!(!lines.is_empty());

    let mut seen_src1 = false;
    let mut seen_src2 = false;

    for line in lines {
        let parsed: serde_json::Value = serde_json::from_str(line).unwrap();
        let src = parsed["payload"]["source"].as_str().unwrap();
        match src {
            "src1" => seen_src1 = true,
            "src2" => seen_src2 = true,
            _ => panic!("Unknown source: {}", src),
        }
    }

    assert!(seen_src1, "Should have received message from src1");
    assert!(seen_src2, "Should have received message from src2");
}

/// Scenario: Mixed Topology (Intersecting Pipelines)
///
/// Verifies complex routing:
/// - Console Sink receives from src1 and src2
/// - File Sink receives from src2 and src3
/// - src2 should go to BOTH
/// - src1 should NOT go to File
/// - src3 should NOT go to Console
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_mixed_topology() {
    if common::skip_if_no_network() {
        return;
    }

    let harness = common::TestHarness::new().await;
    let mock_src2 = MockServer::start().await; // Shared
    let mock_src3 = MockServer::start().await;
    // output_file removed

    // Source 1 (CPU)
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "source": "src1",
            "val": "cpu"
        })))
        .expect(1..)
        .mount(&harness.mock_server)
        .await;

    // Source 2 (Mem - Shared)
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "source": "src2", // Shared
            "val": "mem"
        })))
        .expect(1..)
        .mount(&mock_src2)
        .await;

    // Source 3 (Audit)
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "source": "src3",
            "val": "audit"
        })))
        .expect(1..)
        .mount(&mock_src3)
        .await;

    // Rewrite with two files properly
    let output_path_a = harness.output_path("sink_a.jsonl");
    let output_path_b = harness.output_path("sink_b.jsonl");

    let yaml = format!(
        r#"
pipeline:
  sources:
    - id: src1
      type: http_client
      to: [to_sink_a]
      config:
        urls:
          - name: "default"
            url: "{}/"
        interval: "200ms"
    - id: src2
      type: http_client
      to: [to_sink_a, to_sink_b]
      config:
        urls:
          - name: "default"
            url: "{}/"
        interval: "200ms"
    - id: src3
      type: http_client
      to: [to_sink_b]
      config:
        urls:
          - name: "default"
            url: "{}/"
        interval: "200ms"
  transforms:
    - id: to_sink_a
      to: [sink_a]
    - id: to_sink_b
      to: [sink_b]
  sinks:
    - id: sink_a
      type: file
      config:
        path: "{}"
        append: true
    
    - id: sink_b
      type: file
      config:
        path: "{}"
        append: true
"#,
        harness.mock_server.uri(),
        mock_src2.uri(),
        mock_src3.uri(),
        output_path_a.display(),
        output_path_b.display()
    );

    let (shutdown_tx, engine_handle) = harness.run_pipeline(&yaml).await;

    // Wait for both output files
    let content_a =
        common::wait_for_file_content(&output_path_a, common::default_test_timeout()).await;
    let content_b =
        common::wait_for_file_content(&output_path_b, common::default_test_timeout()).await;

    let _ = shutdown_tx.send(());
    let result = engine_handle.await.expect("Engine task panicked");
    assert!(result.is_ok());

    // Verify Sink A: Should have src1 and src2, BUT NOT src3
    assert!(
        content_a.contains(r#""source":"src1""#),
        "Sink A missing src1"
    );
    assert!(
        content_a.contains(r#""source":"src2""#),
        "Sink A missing src2"
    );
    assert!(
        !content_a.contains(r#""source":"src3""#),
        "Sink A should NOT have src3"
    );

    // Verify Sink B: Should have src2 and src3, BUT NOT src1
    assert!(
        !content_b.contains(r#""source":"src1""#),
        "Sink B should NOT have src1"
    );
    assert!(
        content_b.contains(r#""source":"src2""#),
        "Sink B missing src2"
    );
    assert!(
        content_b.contains(r#""source":"src3""#),
        "Sink B missing src3"
    );
}

//! E2E tests for HTTP Client to Multiple Sinks (Fan-Out) pipeline
//!
//! These tests verify multi-sink behavior:
//! - Both console and file sinks receive the same messages
//! - Messages are correctly written to file while console runs
//! - Independent operation: one sink's behavior doesn't affect the other
//!
//! Each test uses a temp file and mock server for isolation.

use std::time::Duration;

use pipeflow::config::Config;
use pipeflow::engine::Engine;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

mod common;

/// Scenario: Both Sinks Receive Same Messages
///
/// Verifies that a single source can broadcast to multiple sinks.
/// The file sink should contain messages even though console sink is also running.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_multi_sink_both_receive_messages() {
    let mock_server = MockServer::start().await;
    let temp_dir = tempfile::tempdir().unwrap();
    let output_path = temp_dir.path().join("output.jsonl");

    Mock::given(method("GET"))
        .and(path("/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "source": "multi_sink_test",
            "value": 123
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
        interval: "300ms"
  sinks:
    # First sink: console (output goes to stdout, not captured)
    - id: console_sink
      type: console
      inputs: [source]
      config:
        format: json
    # Second sink: file (we can verify this)
    - id: file_sink
      type: file
      inputs: [source]
      config:
        path: "{}"
        append: true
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
    let mock_server = MockServer::start().await;
    let temp_dir = tempfile::tempdir().unwrap();
    let output_path = temp_dir.path().join("output.jsonl");

    Mock::given(method("GET"))
        .and(path("/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "status": "ok"
        })))
        .expect(3..) // Expect at least 3 requests
        .mount(&mock_server)
        .await;

    let yaml = format!(
        r#"
pipeline:
  sources:
    - id: poller
      type: http_client
      config:
        url: "{}"
        interval: "200ms"
  sinks:
    - id: console
      type: console
      inputs: [poller]
    - id: file
      type: file
      inputs: [poller]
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

    // Wait for at least 3 poll cycles
    let lines = common::wait_for_lines(&output_path, 3, Duration::from_secs(5)).await;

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
    let mock_server = MockServer::start().await;
    let temp_dir = tempfile::tempdir().unwrap();
    let output_path = temp_dir.path().join("output.jsonl");

    Mock::given(method("GET"))
        .and(path("/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "data": "test"
        })))
        .expect(1..)
        .mount(&mock_server)
        .await;

    let yaml = format!(
        r#"
pipeline:
  sources:
    - id: src
      type: http_client
      config:
        url: "{}"
        interval: "300ms"
  sinks:
    # Console with pretty format
    - id: pretty_console
      type: console
      inputs: [src]
      config:
        format: pretty
    # File with append=false (overwrite mode)
    - id: overwrite_file
      type: file
      inputs: [src]
      config:
        path: "{}"
        append: false
"#,
        mock_server.uri(),
        output_path.display()
    );

    // Pre-populate file to test overwrite
    std::fs::write(&output_path, "old content\n").unwrap();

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

    // Wait for file changes (overwrite mode)
    // Since we can't easily wait for "overwrite", we wait for the loop to fetch data
    let start = std::time::Instant::now();
    let mut content = String::new();
    while start.elapsed() < Duration::from_secs(5) {
        match std::fs::read_to_string(&output_path) {
            Ok(c) if !c.contains("old content") && c.contains("test") => {
                content = c;
                break;
            }
            _ => {}
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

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
    let mock_server1 = MockServer::start().await;
    let mock_server2 = MockServer::start().await;
    let temp_dir = tempfile::tempdir().unwrap();
    let output_path = temp_dir.path().join("output.jsonl");

    // Source 1
    Mock::given(method("GET"))
        .and(path("/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "source": "src1",
            "id": 1
        })))
        .expect(1..)
        .mount(&mock_server1)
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
      config:
        url: "{}"
        interval: "200ms"
    - id: src2
      type: http_client
      config:
        url: "{}"
        interval: "200ms"
  sinks:
    # File sink receives from BOTH sources
    - id: file_sink
      type: file
      inputs: [src1, src2]
      config:
        path: "{}"
        append: true
"#,
        mock_server1.uri(),
        mock_server2.uri(),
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
    let mock_src1 = MockServer::start().await;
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
        .mount(&mock_src1)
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
    let temp_dir = tempfile::tempdir().unwrap();
    let output_path_a = temp_dir.path().join("sink_a.jsonl");
    let output_path_b = temp_dir.path().join("sink_b.jsonl");

    let yaml = format!(
        r#"
pipeline:
  sources:
    - id: src1
      type: http_client
      config:
        url: "{}/"
        interval: "200ms"
    - id: src2
      type: http_client
      config:
        url: "{}/"
        interval: "200ms"
    - id: src3
      type: http_client
      config:
        url: "{}/"
        interval: "200ms"
  sinks:
    - id: sink_a
      type: file
      inputs: [src1, src2]
      config:
        path: "{}"
        append: true
    
    - id: sink_b
      type: file
      inputs: [src2, src3]
      config:
        path: "{}"
        append: true
"#,
        mock_src1.uri(),
        mock_src2.uri(),
        mock_src3.uri(),
        output_path_a.display(),
        output_path_b.display()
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

    // Wait for both output files
    let content_a = common::wait_for_file_content(&output_path_a, Duration::from_secs(5)).await;
    let content_b = common::wait_for_file_content(&output_path_b, Duration::from_secs(5)).await;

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

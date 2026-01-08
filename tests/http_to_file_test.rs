//! E2E tests for HTTP Client to File pipeline
//!
//! These tests verify file sink behavior:
//! - Messages are written in JSONL format
//! - Append mode works correctly
//! - Multiple poll cycles accumulate in file
//!
//! Each test uses a temp file that is verified after pipeline shutdown.

mod common;

use std::time::Duration;

use pipeflow::config::Config;
use pipeflow::engine::Engine;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

/// Scenario: Basic File Writing
///
/// Verifies that messages are written to the file in JSONL format.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_basic_file_writing() {
    let mock_server = MockServer::start().await;
    let temp_dir = tempfile::tempdir().unwrap();
    let output_path = temp_dir.path().join("output.jsonl");

    Mock::given(method("GET"))
        .and(path("/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "message": "hello",
            "count": 42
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
        interval: "100ms"
  sinks:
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

    // Wait for content to appear instead of sleeping blindly
    let content = common::wait_for_file_content(&output_path, Duration::from_secs(5)).await;

    // Shutdown gracefully
    let _ = shutdown_tx.send(());
    let result = engine_handle.await.expect("Engine task panicked");
    assert!(result.is_ok(), "Engine should shutdown gracefully");

    let lines: Vec<&str> = content.lines().collect();

    assert!(!lines.is_empty(), "File should contain at least one line");

    // Parse first line as JSON
    let parsed: serde_json::Value =
        serde_json::from_str(lines[0]).expect("Line should be valid JSON");
    assert!(
        parsed.get("payload").is_some(),
        "Message should have payload"
    );
    assert_eq!(parsed["payload"]["message"], "hello");
    assert_eq!(parsed["payload"]["count"], 42);
}

/// Scenario: Multiple Messages Accumulate
///
/// Verifies that multiple poll cycles result in multiple lines in the file.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_multiple_messages_accumulate() {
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
        interval: "100ms"
  sinks:
    - id: file_out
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

    // Wait for at least 3 lines
    let lines = common::wait_for_lines(&output_path, 3, Duration::from_secs(5)).await;

    let _ = shutdown_tx.send(());
    let result = engine_handle.await.expect("Engine task panicked");
    assert!(result.is_ok(), "Engine should run without error");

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

/// Scenario: Overwrite Mode
///
/// Verifies that append=false overwrites the file on startup.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_overwrite_mode() {
    let mock_server = MockServer::start().await;
    let temp_dir = tempfile::tempdir().unwrap();
    let output_path = temp_dir.path().join("output.jsonl");

    // Pre-populate the file with existing content
    std::fs::write(&output_path, "existing content\n").unwrap();

    Mock::given(method("GET"))
        .and(path("/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "new": true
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
        interval: "100ms"
  sinks:
    - id: file_out
      type: file
      inputs: [source]
      config:
        path: "{}"
        append: false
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

    // Wait for file content to NOT act like append (check for new content)
    // Here we can just wait for *any* content that matches our expectation,
    // assuming it overwrites quickly. But since overwrite is open-mode, it happens
    // on sink init.

    // We'll loop until we see "new": true
    let start = std::time::Instant::now();
    let mut success = false;
    while start.elapsed() < Duration::from_secs(5) {
        match std::fs::read_to_string(&output_path) {
            Ok(content)
                if content.contains(r#""new":true"#) && !content.contains("existing content") =>
            {
                success = true;
                break;
            }
            _ => {}
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        success,
        "File should contain new content and NO old content"
    );

    let _ = shutdown_tx.send(());
    let result = engine_handle.await.expect("Engine task panicked");
    assert!(result.is_ok());
}

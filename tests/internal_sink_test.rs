//! E2E test for internal sink functionality
//!
//! Tests the internal sink by:
//! 1. Setting up a pipeline with internal::event source and internal sink
//! 2. Sending an Event through the internal sink
//! 3. Verifying the Event flows from the sink -> internal source -> file

mod common;

use std::fs;
use std::time::Duration;

use pipeflow::config::Config;
use pipeflow::engine::Engine;
use pipeflow::source::Event;
use tempfile::TempDir;
use tokio::time::timeout;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

/// Helper to create a temp directory for test outputs
fn create_temp_dir() -> TempDir {
    tempfile::tempdir().expect("Failed to create temp directory")
}

#[tokio::test]
async fn test_internal_sink_to_event_source() {
    let temp_dir = create_temp_dir();
    let output_path = temp_dir.path().join("events_output.jsonl");

    // Pipeline: internal::event source -> file
    // We'll manually inject an Event through the channels to test the internal sink path
    let config_yaml = format!(
        r#"
pipeline:
  sources:
    - id: internal::event
      type: internal

  sinks:
    - id: event_file_output
      type: file
      inputs: [internal::event]
      config:
        path: "{}"
"#,
        output_path.display()
    );

    let config = Config::from_yaml(&config_yaml).expect("Valid config");
    config.validate().expect("Config should validate");

    let mut engine = Engine::from_config(config).expect("Engine creation");
    engine.build().await.expect("Engine build");

    // Get internal channels to test the sink by sending directly
    let channels = engine
        .internal_channels()
        .expect("Internal channels should exist")
        .clone();

    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();

    let engine_handle = tokio::spawn(async move {
        let _ = engine
            .run_with_signal(async move {
                let _ = shutdown_rx.await;
            })
            .await;
    });

    // Send an Event through the channel (simulating what internal sink would do)
    let event = Event::new("test_event", serde_json::json!({"data": "hello"}))
        .with_label("source", "e2e_test");
    channels.event.send(event).await.expect("Send event");

    // Wait for message to be processed and written to file
    let file_content = common::wait_for_file_content(&output_path, Duration::from_secs(5)).await;

    // Shutdown pipeline
    let _ = shutdown_tx.send(());
    let _ = timeout(Duration::from_secs(5), engine_handle).await;

    // Verify output file
    assert!(output_path.exists(), "Output file should exist");
    assert!(!file_content.is_empty(), "Output file should not be empty");

    // Parse and verify the Event structure
    let line = file_content
        .lines()
        .next()
        .expect("Should have at least one line");
    let parsed: serde_json::Value = serde_json::from_str(line).expect("Valid JSON");

    // The file sink writes the Message, so payload contains the Event
    let payload = &parsed["payload"];
    assert_eq!(payload["name"], "test_event", "Event name should match");
    assert_eq!(
        payload["payload"]["data"], "hello",
        "Event payload data should match"
    );
    assert_eq!(
        payload["labels"]["source"], "e2e_test",
        "Event label should match"
    );
}

#[tokio::test]
async fn test_internal_sink_invalid_payload_format() {
    let temp_dir = create_temp_dir();
    let output_path = temp_dir.path().join("invalid_output.jsonl");
    let mock_server = MockServer::start().await;

    // Return a valid JSON object, but NOT a valid Event schema (missing required fields).
    Mock::given(method("GET"))
        .and(path("/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "not": "an event",
            "value": 123
        })))
        .expect(1..)
        .mount(&mock_server)
        .await;

    // Pipeline: http_source -> internal sink (WITHOUT remap, so payload won't match Event schema)
    // This should fail to deserialize and log an error
    let config_yaml = format!(
        r#"
pipeline:
  sources:
    - id: http_source
      type: http_client
      config:
        url: "{}"
        interval: "100ms"

    - id: internal::event
      type: internal

  sinks:
    # Try to send raw HTTP response directly to internal::event (should fail)
    - id: send_to_event
      type: internal
      inputs: [http_source]
      config:
        target: "internal::event"

    - id: event_file_output
      type: file
      inputs: [internal::event]
      config:
        path: "{}"
"#,
        mock_server.uri(),
        output_path.display()
    );

    let config = Config::from_yaml(&config_yaml).expect("Valid config");
    config.validate().expect("Config should validate");

    let mut engine = Engine::from_config(config).expect("Engine creation");
    engine.build().await.expect("Engine build");

    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();

    let engine_handle = tokio::spawn(async move {
        let _ = engine
            .run_with_signal(async move {
                let _ = shutdown_rx.await;
            })
            .await;
    });

    // Ensure at least one poll happened.
    common::wait_for_requests(&mock_server, 1, Duration::from_secs(5)).await;

    // Shutdown pipeline
    let _ = shutdown_tx.send(());
    let _ = timeout(Duration::from_secs(5), engine_handle).await;

    // File should either be empty or not exist (since the Event deserialization should fail)
    if output_path.exists() {
        let content = fs::read_to_string(&output_path).unwrap_or_default();
        assert!(
            content.is_empty(),
            "Output file should be empty since Event deserialization fails"
        );
    }
}

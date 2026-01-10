//! E2E tests for internal sources (DLQ, Event, Alert)

mod common;

use std::fs;
use std::time::Duration;

use pipeflow::message::{DeadLetter, Message, NodeType};
use pipeflow::source::{Alert, AlertSeverity, Event};

#[tokio::test]
async fn test_dlq_source_to_file() {
    let temp_dir = tempfile::tempdir().expect("Failed to create temp dir");
    let output_path = temp_dir.path().join("dlq_output.jsonl");

    let config_yaml = format!(
        r#"
pipeline:
  sources:
    - id: internal::dlq
      type: internal

  sinks:
    - id: dlq_file
      type: file
      inputs: [internal::dlq]
      config:
        path: "{}"
"#,
        output_path.display()
    );

    let harness = common::InternalSourceHarness::new(&config_yaml).await;

    // Send a dead letter
    let original_msg = Message::new("test_source", serde_json::json!({"data": "test"}));
    let dead_letter = DeadLetter::new(original_msg, "Test error", "test_node", NodeType::Transform);

    harness
        .channels
        .dlq
        .send(dead_letter)
        .await
        .expect("Failed to send dead letter");

    // Wait for file content
    let file_content = common::wait_for_file_content(&output_path, Duration::from_secs(5)).await;

    // Shutdown pipeline
    harness.shutdown(Duration::from_secs(5)).await;

    // Verify output file contains the dead letter
    assert!(!file_content.is_empty(), "Output file should not be empty");

    // Parse the JSONL line
    let line = file_content
        .lines()
        .next()
        .expect("Should have at least one line");
    let parsed: serde_json::Value = serde_json::from_str(line).expect("Valid JSON");

    // Verify payload contains dead letter structure
    let payload = &parsed["payload"];
    assert!(
        payload["error"].as_str().is_some(),
        "Should have error field"
    );
    assert!(
        payload["original"].is_object(),
        "Should have original message"
    );
}

#[tokio::test]
async fn test_event_source_processing() {
    let temp_dir = tempfile::tempdir().expect("Failed to create temp dir");
    let output_path = temp_dir.path().join("event_output.jsonl");

    let config_yaml = format!(
        r#"
pipeline:
  sources:
    - id: internal::event
      type: internal

  sinks:
    - id: event_file
      type: file
      inputs: [internal::event]
      config:
        path: "{}"
"#,
        output_path.display()
    );

    let harness = common::InternalSourceHarness::new(&config_yaml).await;

    // Send an event
    let event = Event::new("pipeline_started", serde_json::json!({"version": "1.0.0"}))
        .with_label("env", "test");

    harness
        .channels
        .event
        .send(event)
        .await
        .expect("Failed to send event");

    let file_content = common::wait_for_file_content(&output_path, Duration::from_secs(5)).await;

    harness.shutdown(Duration::from_secs(5)).await;

    // Verify output
    let line = file_content
        .lines()
        .next()
        .expect("Should have at least one line");
    let parsed: serde_json::Value = serde_json::from_str(line).expect("Valid JSON");

    let payload = &parsed["payload"];
    assert_eq!(payload["name"], "pipeline_started");
    assert!(payload["labels"]["env"].as_str().is_some());
}

#[tokio::test]
async fn test_alert_source_processing() {
    let temp_dir = tempfile::tempdir().expect("Failed to create temp dir");
    let output_path = temp_dir.path().join("alert_output.jsonl");

    let config_yaml = format!(
        r#"
pipeline:
  sources:
    - id: internal::alert
      type: internal

  sinks:
    - id: alert_file
      type: file
      inputs: [internal::alert]
      config:
        path: "{}"
"#,
        output_path.display()
    );

    let harness = common::InternalSourceHarness::new(&config_yaml).await;

    // Send an alert
    let alert = Alert::new("high_cpu", AlertSeverity::Warning, "CPU usage exceeds 90%")
        .with_label("host", "server-01");

    harness
        .channels
        .alert
        .send(alert)
        .await
        .expect("Failed to send alert");

    let file_content = common::wait_for_file_content(&output_path, Duration::from_secs(5)).await;

    harness.shutdown(Duration::from_secs(5)).await;

    // Verify output
    let line = file_content
        .lines()
        .next()
        .expect("Should have at least one line");
    let parsed: serde_json::Value = serde_json::from_str(line).expect("Valid JSON");

    let payload = &parsed["payload"];
    assert_eq!(payload["name"], "high_cpu");
    assert_eq!(payload["severity"], "warning");
    assert_eq!(payload["message"], "CPU usage exceeds 90%");
}

#[tokio::test]
async fn test_all_internal_sources_together() {
    let temp_dir = tempfile::tempdir().expect("Failed to create temp dir");
    let dlq_path = temp_dir.path().join("dlq.jsonl");
    let event_path = temp_dir.path().join("events.jsonl");
    let alert_path = temp_dir.path().join("alerts.jsonl");

    let config_yaml = format!(
        r#"
pipeline:
  sources:
    - id: internal::dlq
      type: internal
    - id: internal::event
      type: internal
    - id: internal::alert
      type: internal

  sinks:
    - id: dlq_file
      type: file
      inputs: [internal::dlq]
      config:
        path: "{}"
    - id: event_file
      type: file
      inputs: [internal::event]
      config:
        path: "{}"
    - id: alert_file
      type: file
      inputs: [internal::alert]
      config:
        path: "{}"
"#,
        dlq_path.display(),
        event_path.display(),
        alert_path.display()
    );

    let harness = common::InternalSourceHarness::new(&config_yaml).await;

    // Send one message to each channel
    let dead_letter = DeadLetter::new(
        Message::new("src", serde_json::json!({})),
        "error",
        "node",
        NodeType::Sink,
    );
    let event = Event::new("test", serde_json::json!({}));
    let alert = Alert::new("test", AlertSeverity::Info, "test message");

    harness.channels.dlq.send(dead_letter).await.unwrap();
    harness.channels.event.send(event).await.unwrap();
    harness.channels.alert.send(alert).await.unwrap();

    // Wait for all files to be populated
    common::wait_for_file_content(&dlq_path, Duration::from_secs(5)).await;
    common::wait_for_file_content(&event_path, Duration::from_secs(5)).await;
    common::wait_for_file_content(&alert_path, Duration::from_secs(5)).await;

    harness.shutdown(Duration::from_secs(5)).await;

    // Verify all output files exist and have content
    for (name, path) in [
        ("DLQ", &dlq_path),
        ("Event", &event_path),
        ("Alert", &alert_path),
    ] {
        assert!(path.exists(), "{} output file should exist", name);
        let content = fs::read_to_string(path).unwrap_or_else(|_| panic!("Read {} file", name));
        assert!(!content.is_empty(), "{} file should not be empty", name);
    }
}

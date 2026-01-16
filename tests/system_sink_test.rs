//! E2E tests for system sink defaults.

mod common;

use std::time::Duration;

use pipeflow::common::types::{Audit, Event};
use pipeflow::config::Config;
use pipeflow::engine::Engine;

#[tokio::test]
async fn test_system_event_sink_writes_default_file() {
    let temp_dir = tempfile::tempdir().expect("Failed to create temp dir");
    let output_path = temp_dir.path().join("event").join("system_event.jsonl");

    let config = Config::from_yaml(&format!(
        r#"
system:
  data_dir: "{}"
pipeline: {{}}
"#,
        temp_dir.path().display()
    ))
    .expect("Valid config");
    let mut engine = Engine::from_config(config).expect("Engine creation");
    engine.build().await.expect("Engine build");

    let channels = engine
        .system_channels()
        .expect("System channels should exist")
        .clone();

    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let engine_handle = tokio::spawn(async move {
        let _ = engine
            .run_with_signal(async move {
                let _ = shutdown_rx.await;
            })
            .await;
    });

    let event = Event::new("test_event", serde_json::json!({"data": "hello"}));
    channels.event.send(event).await.expect("Send event");

    let file_content = common::wait_for_file_content(&output_path, Duration::from_secs(5)).await;

    let _ = shutdown_tx.send(());
    let _ = tokio::time::timeout(Duration::from_secs(5), engine_handle).await;

    assert!(!file_content.is_empty(), "Event file should not be empty");
}

#[tokio::test]
async fn test_system_audit_sink_writes_default_file() {
    let temp_dir = tempfile::tempdir().expect("Failed to create temp dir");
    let output_path = temp_dir.path().join("audit").join("system_audit.jsonl");

    let config = Config::from_yaml(&format!(
        r#"
system:
  data_dir: "{}"
pipeline: {{}}
"#,
        temp_dir.path().display()
    ))
    .expect("Valid config");
    let mut engine = Engine::from_config(config).expect("Engine creation");
    engine.build().await.expect("Engine build");

    let channels = engine
        .system_channels()
        .expect("System channels should exist")
        .clone();

    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let engine_handle = tokio::spawn(async move {
        let _ = engine
            .run_with_signal(async move {
                let _ = shutdown_rx.await;
            })
            .await;
    });

    let audit = Audit::new("test_sink", "sink", "write")
        .with_message_id("msg-test")
        .success(50);
    channels.audit.send(audit).await.expect("Send audit");

    let file_content = common::wait_for_file_content(&output_path, Duration::from_secs(5)).await;

    let _ = shutdown_tx.send(());
    let _ = tokio::time::timeout(Duration::from_secs(5), engine_handle).await;

    assert!(!file_content.is_empty(), "Audit file should not be empty");
}

#[tokio::test]
async fn test_system_audit_contains_transform_labels() {
    if common::skip_if_no_network() {
        return;
    }

    let temp_dir = tempfile::tempdir().expect("Failed to create temp dir");
    let output_path = temp_dir.path().join("audit").join("system_audit.jsonl");

    let port = common::allocate_local_port();

    // Enable system audit sink
    // Create a pipeline with a transform
    let config_str = format!(
        r#"
system:
  data_dir: "{}"
pipeline:
  sources:
    - id: source
      type: http_server
      config:
        bind: "127.0.0.1:{port}"
  transforms:
    - id: t1
      inputs: [source]
      outputs: [blackhole]
      steps:
        - type: filter
          config:
            field: "$.data"
            operator: eq
            value: "hello"
  sinks:
    - id: blackhole
      type: blackhole
      config: {{}}
"#,
        temp_dir.path().display()
    );

    let config = Config::from_yaml(&config_str).expect("Valid config");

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

    // Send a message to trigger the transform
    tokio::time::sleep(Duration::from_millis(200)).await;
    let client = reqwest::Client::new();
    let _res = client
        .post(format!("http://127.0.0.1:{}/", port))
        .json(&serde_json::json!({"data": "hello"}))
        .send()
        .await
        .expect("Failed to send request");

    let _ = shutdown_tx.send(());
    let _ = tokio::time::timeout(Duration::from_secs(5), engine_handle).await;

    // Check content
    let parsed_lines =
        common::wait_for_file_condition(&output_path, Duration::from_secs(5), |content| {
            content.contains("\"steps\":\"filter\"")
        })
        .await;

    assert!(
        parsed_lines.contains("\"steps\":\"filter\""),
        "Audit log should contain steps label"
    );

    // Parse to be sure
    for line in parsed_lines.lines() {
        if line.trim().is_empty() {
            continue;
        }
        let audit: serde_json::Value = serde_json::from_str(line).expect("Valid JSON");
        if audit["component"].as_str() == Some("t1") && audit["kind"].as_str() == Some("transform")
        {
            let _labels = &audit["labels"]["steps"];
            // Successfully accessed
        }
    }
}

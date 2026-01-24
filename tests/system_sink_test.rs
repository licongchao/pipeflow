//! E2E tests for system sink defaults.

mod common;

use std::time::Duration;

use pipeflow::common::types::{Audit, Event};
use pipeflow::config::Config;
use pipeflow::engine::Engine;
#[cfg(all(feature = "file", feature = "http-client"))]
use wiremock::matchers::{method, path};
#[cfg(all(feature = "file", feature = "http-client"))]
use wiremock::{Mock, MockServer, ResponseTemplate};

#[tokio::test]
async fn test_system_event_sink_writes_default_file() {
    let temp_dir = tempfile::tempdir().expect("Failed to create temp dir");
    let output_path = temp_dir.path().join("event").join("events.jsonl");

    let config = Config::from_yaml(&format!(
        r#"
pipeline:
  internal:
    event:
      to: [event_sink]
  sinks:
    - id: event_sink
      type: file
      config:
        path: "{}"
"#,
        output_path.display()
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
    channels.send_event(event).await;

    let file_content = common::wait_for_file_content(&output_path, Duration::from_secs(5)).await;

    let _ = shutdown_tx.send(());
    let _ = tokio::time::timeout(Duration::from_secs(5), engine_handle).await;

    assert!(!file_content.is_empty(), "Event file should not be empty");
}

#[tokio::test]
async fn test_system_audit_sink_writes_default_file() {
    let temp_dir = tempfile::tempdir().expect("Failed to create temp dir");
    let output_path = temp_dir.path().join("audit").join("audits.jsonl");

    let config = Config::from_yaml(&format!(
        r#"
pipeline:
  internal:
    audit:
      to: [audit_sink]
  sinks:
    - id: audit_sink
      type: file
      config:
        path: "{}"
"#,
        output_path.display()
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
    channels.send_audit(audit).await;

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
pipeline:
  internal:
    audit:
      to: [audit_sink]
  sources:
    - id: source
      type: http_server
      to: [t1]
      config:
        bind: "127.0.0.1:{port}"
  transforms:
    - id: t1
      to: [blackhole]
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
    - id: audit_sink
      type: file
      config:
        path: "{}"
"#,
        output_path.display()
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

#[tokio::test]
async fn test_system_sink_size_rotation() {
    let temp_dir = tempfile::tempdir().expect("Failed to create temp dir");
    let event_dir = temp_dir.path().join("event");
    let event_path = event_dir.join("events.jsonl");

    let config = Config::from_yaml(&format!(
        r#"
pipeline:
  internal:
    event:
      to: [event_sink]
  sinks:
    - id: event_sink
      type: file
      config:
        path: "{path}"
        rotation:
          max_size_bytes: 100
"#,
        path = event_path.display(),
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

    for i in 0..5 {
        let event = Event::new("test", serde_json::json!({"data": format!("msg-{}", i)}));
        channels.send_event(event).await;
    }

    tokio::time::sleep(Duration::from_millis(500)).await;

    let _ = shutdown_tx.send(());
    let _ = tokio::time::timeout(Duration::from_secs(5), engine_handle).await;

    let mut entries = tokio::fs::read_dir(&event_dir).await.expect("Read dir");
    let mut file_count = 0;
    while let Some(entry) = entries.next_entry().await.expect("Next entry") {
        let name = entry.file_name().to_string_lossy().to_string();
        if name.starts_with("events.jsonl") {
            file_count += 1;
        }
    }

    assert!(
        file_count >= 2,
        "Should have at least 2 files (active + rotated), found {}",
        file_count
    );
}

#[tokio::test]
async fn test_system_sink_age_rotation() {
    let temp_dir = tempfile::tempdir().expect("Failed to create temp dir");
    let event_dir = temp_dir.path().join("event");
    let event_path = event_dir.join("events.jsonl");

    let config = Config::from_yaml(&format!(
        r#"
pipeline:
  internal:
    event:
      to: [event_sink]
  sinks:
    - id: event_sink
      type: file
      config:
        path: "{path}"
        rotation:
          max_age_seconds: 1
"#,
        path = event_path.display(),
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

    channels
        .send_event(Event::new("test", serde_json::json!({"data": "msg-1"})))
        .await;

    tokio::time::sleep(Duration::from_millis(1500)).await;

    channels
        .send_event(Event::new("test", serde_json::json!({"data": "msg-2"})))
        .await;

    tokio::time::sleep(Duration::from_millis(500)).await;

    let _ = shutdown_tx.send(());
    let _ = tokio::time::timeout(Duration::from_secs(5), engine_handle).await;

    let mut entries = tokio::fs::read_dir(&event_dir).await.expect("Read dir");
    let mut file_count = 0;
    while let Some(entry) = entries.next_entry().await.expect("Next entry") {
        let name = entry.file_name().to_string_lossy().to_string();
        if name.starts_with("events.jsonl") {
            file_count += 1;
        }
    }

    assert!(
        file_count >= 2,
        "Should have at least 2 files (active + rotated), found {}",
        file_count
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[cfg(all(feature = "file", feature = "http-client"))]
async fn test_sink_failure_routes_to_dlq() {
    if common::skip_if_no_network() {
        return;
    }

    let source_server = MockServer::start().await;
    let sink_server = MockServer::start().await;
    let temp_dir = tempfile::tempdir().expect("Failed to create temp dir");
    let dlq_path = temp_dir.path().join("dlq").join("dlq.jsonl");

    Mock::given(method("GET"))
        .and(path("/data"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "status": "bad_sink",
            "value": 7
        })))
        .expect(1..)
        .mount(&source_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/webhook"))
        .respond_with(ResponseTemplate::new(500).set_body_string("Sink error"))
        .expect(1..)
        .mount(&sink_server)
        .await;

    let yaml = format!(
        r#"
pipeline:
  internal:
    dlq:
      to: [dlq_sink]
  sources:
    - id: src
      type: http_client
      to: [pass]
      config:
        urls:
          - name: "default"
            url: "{source_url}/data"
        interval: "100ms"
  transforms:
    - id: pass
      to: [sink]
  sinks:
    - id: sink
      type: http_client
      config:
        url: "{sink_url}/webhook"
        method: POST
    - id: dlq_sink
      type: file
      config:
        path: "{dlq_path}"
"#,
        source_url = source_server.uri(),
        sink_url = sink_server.uri(),
        dlq_path = dlq_path.display()
    );

    let (shutdown_tx, engine_handle) = common::run_engine(&yaml).await;

    let content = common::wait_for_file_content(&dlq_path, common::default_test_timeout()).await;

    let _ = shutdown_tx.send(());
    let result = engine_handle.await.expect("Engine task panicked");
    assert!(result.is_ok(), "Engine should run despite sink failures");

    let line = content.lines().next().expect("Expected a DLQ line");
    let parsed: serde_json::Value = serde_json::from_str(line).expect("Valid DLQ JSON");
    let original_payload = &parsed["payload"]["payload"];
    assert_eq!(original_payload["status"], "bad_sink");
    assert_eq!(original_payload["value"], 7);
}

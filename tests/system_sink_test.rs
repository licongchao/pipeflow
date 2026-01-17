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

#[tokio::test]
async fn test_system_sink_size_rotation() {
    let temp_dir = tempfile::tempdir().expect("Failed to create temp dir");
    let event_dir = temp_dir.path().join("event");

    let config = Config::from_yaml(&format!(
        r#"
system:
  data_dir: "{dir}"
  sinks:
    event:
      rotation:
        max_size_bytes: 100
pipeline: {{}}
"#,
        dir = temp_dir.path().display(),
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
        channels.event.send(event).await.expect("Send event");
    }

    tokio::time::sleep(Duration::from_millis(500)).await;

    let _ = shutdown_tx.send(());
    let _ = tokio::time::timeout(Duration::from_secs(5), engine_handle).await;

    let mut entries = tokio::fs::read_dir(&event_dir).await.expect("Read dir");
    let mut file_count = 0;
    while let Some(entry) = entries.next_entry().await.expect("Next entry") {
        let name = entry.file_name().to_string_lossy().to_string();
        if name.starts_with("system_event.jsonl") {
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

    let config = Config::from_yaml(&format!(
        r#"
system:
  data_dir: "{dir}"
  sinks:
    event:
      rotation:
        max_age_seconds: 1
pipeline: {{}}
"#,
        dir = temp_dir.path().display(),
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
        .event
        .send(Event::new("test", serde_json::json!({"data": "msg-1"})))
        .await
        .expect("Send event 1");

    tokio::time::sleep(Duration::from_millis(1500)).await;

    channels
        .event
        .send(Event::new("test", serde_json::json!({"data": "msg-2"})))
        .await
        .expect("Send event 2");

    tokio::time::sleep(Duration::from_millis(500)).await;

    let _ = shutdown_tx.send(());
    let _ = tokio::time::timeout(Duration::from_secs(5), engine_handle).await;

    let mut entries = tokio::fs::read_dir(&event_dir).await.expect("Read dir");
    let mut file_count = 0;
    while let Some(entry) = entries.next_entry().await.expect("Next entry") {
        let name = entry.file_name().to_string_lossy().to_string();
        if name.starts_with("system_event.jsonl") {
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
    let dlq_path = temp_dir.path().join("dlq").join("system_dlq.jsonl");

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

    let system = format!(r#"data_dir: "{}""#, temp_dir.path().display());
    let sources = format!(
        r#"- id: src
  type: http_client
  config:
    urls:
      - name: "default"
        url: "{}/data"
    interval: "100ms""#,
        source_server.uri()
    );
    let transforms = r#"- id: pass
  inputs: [src]
  outputs: [sink]"#;
    let sinks = format!(
        r#"- id: sink
  type: http_client
  config:
    url: "{}/webhook"
    method: POST"#,
        sink_server.uri()
    );
    let yaml = common::pipeline_yaml_with_system(Some(&system), &sources, transforms, &sinks);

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

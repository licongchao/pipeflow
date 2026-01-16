//! E2E tests for system sink rotation.

mod common;

use std::time::Duration;

use pipeflow::common::types::Event;
use pipeflow::config::Config;
use pipeflow::engine::Engine;

#[tokio::test]
async fn test_system_sink_size_rotation() {
    let temp_dir = tempfile::tempdir().expect("Failed to create temp dir");
    // Expected output path: {temp_dir}/event/system_event.jsonl
    let event_dir = temp_dir.path().join("event");

    // Configure system event sink with small max size (100 bytes)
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

    // Send events to exceed 100 bytes
    for i in 0..5 {
        let event = Event::new("test", serde_json::json!({"data": format!("msg-{}", i)}));
        channels.event.send(event).await.expect("Send event");
    }

    // Give it a moment to process and rotate
    tokio::time::sleep(Duration::from_millis(500)).await;

    let _ = shutdown_tx.send(());
    let _ = tokio::time::timeout(Duration::from_secs(5), engine_handle).await;

    // Check that rotation happened in the 'event' subdirectory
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
    // Expected output path: {temp_dir}/event/system_event.jsonl
    let event_dir = temp_dir.path().join("event");

    // Configure system event sink with short max age (1 second)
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

    // Send first event
    channels
        .event
        .send(Event::new("test", serde_json::json!({"data": "msg-1"})))
        .await
        .expect("Send event 1");

    // Wait for > 1 second
    tokio::time::sleep(Duration::from_millis(1500)).await;

    // Send second event to trigger rotation check
    channels
        .event
        .send(Event::new("test", serde_json::json!({"data": "msg-2"})))
        .await
        .expect("Send event 2");

    // Give it a moment to process
    tokio::time::sleep(Duration::from_millis(500)).await;

    let _ = shutdown_tx.send(());
    let _ = tokio::time::timeout(Duration::from_secs(5), engine_handle).await;

    // Check that rotation happened in the 'event' subdirectory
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

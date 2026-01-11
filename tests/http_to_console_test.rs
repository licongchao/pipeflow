//! E2E tests for HTTP Client to Console pipeline
//!
//! These tests verify real-world scenarios:
//! - API monitoring with data validation
//! - Error recovery after server failures
//! - Multi-cycle polling stability
//!
//! Note: Since console output cannot be captured, these tests verify
//! the data flow by checking that the HTTP source successfully fetches
//! data from the mock server. The wiremock expectations serve as proof
//! that the pipeline is operating correctly.

mod common;

use std::time::Duration;

use pipeflow::config::Config;
use pipeflow::engine::Engine;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

/// Scenario: API Monitoring
///
/// Simulates a typical API polling scenario where we fetch JSON data
/// from a REST endpoint. The wiremock server verifies that the pipeline
/// correctly triggers HTTP requests.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_api_monitoring_pipeline() {
    let mock_server = MockServer::start().await;

    // Simulate a real API response with nested data
    let api_response = serde_json::json!({
        "status": "healthy",
        "metrics": {
            "cpu_usage": 45.2,
            "memory_mb": 1024,
            "requests_per_sec": 150
        },
        "timestamp": "2026-01-07T12:00:00Z"
    });

    Mock::given(method("GET"))
        .and(path("/api/health"))
        .respond_with(ResponseTemplate::new(200).set_body_json(&api_response))
        .expect(1..) // Must receive at least 1 request
        .mount(&mock_server)
        .await;

    let yaml = format!(
        r#"
pipeline:
  sources:
    - id: health_monitor
      type: http_client
      config:
        url: "{}/api/health"
        interval: "100ms"
  transforms:
    - id: pass_through
      inputs: [health_monitor]
      outputs: [console_out]
  sinks:
    - id: console_out
      type: console
"#,
        mock_server.uri()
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

    // Wait for at least one poll cycle
    common::wait_for_requests(&mock_server, 1, Duration::from_secs(5)).await;

    // Shutdown gracefully
    let _ = shutdown_tx.send(());
    let result = engine_handle.await.expect("Engine task panicked");

    assert!(result.is_ok(), "Engine should shutdown gracefully");
    // wiremock will verify at least 1 request was received on drop
}

/// Scenario: Error Recovery
///
/// Verifies that the pipeline continues operating after the upstream
/// server returns errors and then recovers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_error_recovery_continues_after_failure() {
    let mock_server = MockServer::start().await;

    // First requests return 500, subsequent requests return 200
    Mock::given(method("GET"))
        .and(path("/api/data"))
        .respond_with(ResponseTemplate::new(500).set_body_string("Internal Server Error"))
        .up_to_n_times(2)
        .mount(&mock_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/api/data"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(serde_json::json!({"recovered": true})),
        )
        .expect(1..) // Must receive at least 1 successful request
        .mount(&mock_server)
        .await;

    let yaml = format!(
        r#"
pipeline:
  sources:
    - id: resilient_source
      type: http_client
      config:
        url: "{}/api/data"
        interval: "100ms"
  transforms:
    - id: pass_through
      inputs: [resilient_source]
      outputs: [console_out]
  sinks:
    - id: console_out
      type: console
"#,
        mock_server.uri()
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

    // Wait long enough for error + recovery cycles (2 fails + 1 success = 3 total)
    common::wait_for_requests(&mock_server, 3, Duration::from_secs(5)).await;

    let _ = shutdown_tx.send(());
    let result = engine_handle.await.expect("Engine task panicked");

    assert!(
        result.is_ok(),
        "Pipeline should complete without fatal errors"
    );
    // wiremock verifies recovery happened (at least 1 successful request after errors)
}

/// Scenario: Multi-Cycle Polling Stability
///
/// Verifies that the pipeline remains stable over multiple polling cycles.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_multi_cycle_polling_stability() {
    let mock_server = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path("/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"poll": "ok"})))
        .expect(3..) // Must receive at least 3 requests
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
  transforms:
    - id: pass_through
      inputs: [poller]
      outputs: [console_out]
  sinks:
    - id: console_out
      type: console
"#,
        mock_server.uri()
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
    common::wait_for_requests(&mock_server, 3, Duration::from_secs(5)).await;

    let _ = shutdown_tx.send(());
    let result = engine_handle.await.expect("Engine task panicked");

    assert!(
        result.is_ok(),
        "Engine should remain stable over multiple cycles"
    );
    // wiremock verifies at least 3 requests were made
}

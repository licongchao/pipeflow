//! E2E tests for HTTP Client Source
//!
//! These tests verify the behavior of the HTTP client source in various scenarios:
//! - Multiple sources converging to a single sink
//! - Long-running stability and memory behavior (simulated)
//! - API monitoring and data flow validation
//! - Multi-cycle polling
//!
//! We use `blackhole` and `console` sinks for these tests as they are lightweight
//! and don't introduce complex side effects, allowing us to focus on the source's behavior.

#![cfg(feature = "http-client")]

mod common;

use common::{default_test_timeout, pipeline_yaml, run_engine, wait_for_requests};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

/// Scenario: Multiple Sources Converging
///
/// Verifies that multiple HTTP sources can verify correctly and flow into a single sink.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_multiple_sources_converge() {
    if common::skip_if_no_network() {
        return;
    }

    let mock_server_a = MockServer::start().await;
    let mock_server_b = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path("/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"source": "A"})))
        .expect(1..)
        .mount(&mock_server_a)
        .await;

    Mock::given(method("GET"))
        .and(path("/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"source": "B"})))
        .expect(1..)
        .mount(&mock_server_b)
        .await;

    let sources = format!(
        r#"- id: source_a
  type: http_client
  config:
    urls:
      - name: "source_a"
        url: "{}"
    interval: "100ms"
- id: source_b
  type: http_client
  config:
    urls:
      - name: "source_b"
        url: "{}"
    interval: "100ms""#,
        mock_server_a.uri(),
        mock_server_b.uri()
    );
    let transforms = r#"- id: pass_through
  inputs: [source_a, source_b]
  outputs: [discard_all]"#;
    let sinks = r#"- id: discard_all
  type: blackhole"#;
    let yaml = pipeline_yaml(&sources, transforms, sinks);

    let (shutdown_tx, engine_handle) = run_engine(&yaml).await;

    // Wait enough for both sources to make requests
    wait_for_requests(&mock_server_a, 1, default_test_timeout()).await;
    wait_for_requests(&mock_server_b, 1, default_test_timeout()).await;

    let _ = shutdown_tx.send(());
    let result = engine_handle.await.expect("Engine task panicked");

    assert!(
        result.is_ok(),
        "Multi-source pipeline should run without error"
    );
}

/// Scenario: Continuous Load Stability
///
/// Verifies that the source and pipeline remain stable over extended operation.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_continuous_load_stability() {
    if common::skip_if_no_network() {
        return;
    }

    let mock_server = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path("/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "timestamp": "2026-01-07T12:00:00Z",
            "value": 42
        })))
        .expect(10..) // Must handle at least 10 requests
        .mount(&mock_server)
        .await;

    let sources = format!(
        r#"- id: continuous_source
  type: http_client
  config:
    urls:
      - name: "continuous_source"
        url: "{}"
    interval: "50ms""#,
        mock_server.uri()
    );
    let transforms = r#"- id: pass_through
  inputs: [continuous_source]
  outputs: [blackhole]"#;
    let sinks = r#"- id: blackhole
  type: blackhole"#;
    let yaml = pipeline_yaml(&sources, transforms, sinks);

    let (shutdown_tx, engine_handle) = run_engine(&yaml).await;

    // Run until we have 10 requests
    wait_for_requests(&mock_server, 10, default_test_timeout()).await;

    let _ = shutdown_tx.send(());
    let result = engine_handle.await.expect("Engine task panicked");

    assert!(
        result.is_ok(),
        "Pipeline should remain stable under continuous load"
    );
}

/// Scenario: API Monitoring Data Flow
///
/// Simulates fetching complex JSON data from an API.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_api_monitoring_data_flow() {
    if common::skip_if_no_network() {
        return;
    }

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

    let sources = format!(
        r#"- id: health_monitor
  type: http_client
  config:
    urls:
      - name: "health_monitor"
        url: "{}/api/health"
    interval: "100ms""#,
        mock_server.uri()
    );
    let transforms = r#"- id: pass_through
  inputs: [health_monitor]
  outputs: [console_out]"#;
    let sinks = r#"- id: console_out
  type: console"#;
    let yaml = pipeline_yaml(&sources, transforms, sinks);

    let (shutdown_tx, engine_handle) = run_engine(&yaml).await;

    // Wait for at least one poll cycle
    wait_for_requests(&mock_server, 1, default_test_timeout()).await;

    // Shutdown gracefully
    let _ = shutdown_tx.send(());
    let result = engine_handle.await.expect("Engine task panicked");

    assert!(result.is_ok(), "Engine should shutdown gracefully");
}

/// Scenario: Multi-Cycle Polling
///
/// Verifies that the source correctly schedules multiple requests.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_multi_cycle_polling() {
    if common::skip_if_no_network() {
        return;
    }

    let mock_server = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path("/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"poll": "ok"})))
        .expect(3..) // Must receive at least 3 requests
        .mount(&mock_server)
        .await;

    let sources = format!(
        r#"- id: poller
  type: http_client
  config:
    urls:
      - name: "poller"
        url: "{}"
    interval: "100ms""#,
        mock_server.uri()
    );
    let transforms = r#"- id: pass_through
  inputs: [poller]
  outputs: [console_out]"#;
    let sinks = r#"- id: console_out
  type: console"#;
    let yaml = pipeline_yaml(&sources, transforms, sinks);

    let (shutdown_tx, engine_handle) = run_engine(&yaml).await;

    // Wait for at least 3 poll cycles
    wait_for_requests(&mock_server, 3, default_test_timeout()).await;

    let _ = shutdown_tx.send(());
    let result = engine_handle.await.expect("Engine task panicked");

    assert!(
        result.is_ok(),
        "Engine should remain stable over multiple cycles"
    );
}

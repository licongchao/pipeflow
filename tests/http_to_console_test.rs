//! Integration test for HTTP Client to Console pipeline
//!
//! Tests the data flow from HTTP source through to console sink, verifying:
//! - Configuration parsing from YAML
//! - Engine construction with HTTP client source
//! - Console sink message processing

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use pipeflow::config::Config;
use pipeflow::engine::Engine;
use pipeflow::message::Message;
use pipeflow::sink::Sink;
use pipeflow::source::Source;
use pipeflow::source::http_client::{HttpClientConfig, HttpClientSource};
use tokio::sync::{broadcast, mpsc};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

mod common;
use common::CaptureSink;

/// Test: HTTP client source can be constructed from config
#[test]
fn test_http_client_source_construction() {
    let mut config = HashMap::new();
    config.insert(
        "url".to_string(),
        serde_yaml::Value::String("https://example.com/api".to_string()),
    );
    config.insert("interval".to_string(), serde_yaml::Value::Number(5.into()));
    config.insert(
        "method".to_string(),
        serde_yaml::Value::String("GET".to_string()),
    );

    let source = HttpClientSource::from_config("test_source", &config).unwrap();
    assert_eq!(source.id(), "test_source");
}

/// Test: Engine can be built from http_to_console configuration
#[test]
fn test_engine_build_from_config() {
    let yaml = r#"
    pipeline:
      sources:
        - id: api_poller
          type: http_client
          config:
            url: "https://httpbin.org/json"
            interval: 10

      sinks:
        - id: console_out
          type: console
          inputs: [api_poller]
          config:
            format: pretty
    "#;

    let config: Config = serde_yaml::from_str(yaml).unwrap();
    let mut engine = Engine::from_config(config).unwrap();
    let result = engine.build();
    assert!(result.is_ok(), "Engine should build successfully");
}

/// Test: Engine can load http_to_console.yaml example file
#[test]
fn test_engine_from_example_file() {
    let example_path = concat!(env!("CARGO_MANIFEST_DIR"), "/examples/http_to_console.yaml");
    let config = Config::from_file(example_path).unwrap();
    let mut engine = Engine::from_config(config).unwrap();
    let result = engine.build();
    assert!(result.is_ok(), "Engine should build from example file");
}

/// Test: HTTP client fetches data and sends to channel using wiremock
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_http_client_source_fetch() {
    eprintln!("[DEBUG] Starting test_http_client_source_fetch");

    // Start mock server
    let mock_server = MockServer::start().await;
    eprintln!("[DEBUG] Mock server started at: {}", mock_server.uri());

    let response_body = serde_json::json!({
        "status": "ok",
        "data": {
            "message": "Hello from mock server",
            "value": 42
        }
    });

    Mock::given(method("GET"))
        .and(path("/api/data"))
        .respond_with(ResponseTemplate::new(200).set_body_json(&response_body))
        .mount(&mock_server)
        .await;
    eprintln!("[DEBUG] Mock mounted");

    // Give mock server time to fully initialize
    tokio::time::sleep(Duration::from_millis(100)).await;

    let url = format!("{}/api/data", mock_server.uri());
    eprintln!("[DEBUG] URL: {}", url);

    // Create HTTP client source with short interval
    let config = HttpClientConfig {
        url: url.clone(),
        interval_secs: 1,
        method: "GET".to_string(),
        headers: HashMap::new(),
    };

    // First, directly test that we can fetch from the mock server
    let client = reqwest::Client::new();
    match client.get(&url).send().await {
        Ok(resp) => eprintln!("[DEBUG] Direct request succeeded: status={}", resp.status()),
        Err(e) => eprintln!("[DEBUG] Direct request FAILED: {}", e),
    }

    let source = HttpClientSource::new("test_poller", config).unwrap();
    let (tx, mut rx) = mpsc::channel::<Message>(16);
    let (shutdown_tx, shutdown_rx) = broadcast::channel::<()>(1);

    eprintln!("[DEBUG] Starting source in background");
    // Run source in background
    let source_handle = tokio::spawn(async move {
        eprintln!("[DEBUG] Source task started");
        let result = source.run(tx, shutdown_rx).await;
        eprintln!("[DEBUG] Source task ended with result: {:?}", result);
        result
    });

    eprintln!("[DEBUG] Waiting for message with 15s timeout");
    // Wait for first message with generous timeout
    let msg = tokio::time::timeout(Duration::from_secs(15), rx.recv())
        .await
        .expect("Should receive message within timeout")
        .expect("Channel should not be closed");

    eprintln!("[DEBUG] Message received: {:?}", msg.payload);

    // Verify message content
    assert_eq!(msg.meta.source_node, "test_poller");
    assert_eq!(msg.payload["status"], "ok");
    assert_eq!(msg.payload["data"]["message"], "Hello from mock server");
    assert_eq!(msg.payload["data"]["value"], 42);

    // Cleanup
    let _ = shutdown_tx.send(());
    let _ = source_handle.await;
}

/// Test: Console sink processes messages without error
#[tokio::test]
async fn test_console_sink_processes_message() {
    use pipeflow::sink::console::{ConsoleSink, ConsoleSinkConfig, OutputFormat};

    let sink = ConsoleSink::new(
        "test_console",
        ConsoleSinkConfig {
            format: OutputFormat::Json,
        },
    );

    let msg = Message::new(
        "http_source",
        serde_json::json!({
            "status": "ok",
            "data": {"key": "value"}
        }),
    );

    let result = sink.process(msg).await;
    assert!(result.is_ok(), "Console sink should process message");
}

/// Test: End-to-end HTTP source to capture sink data flow using Engine
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_http_to_sink_data_flow() {
    // Start mock server
    let mock_server = MockServer::start().await;
    let response_body = serde_json::json!({
        "status": "ok",
        "data": {"key": "value"}
    });

    Mock::given(method("GET"))
        .and(path("/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(&response_body))
        .mount(&mock_server)
        .await;

    // YAML configuration using mock server URL
    let yaml = format!(
        r#"
    pipeline:
      sources:
        - id: http_source
          type: http_client
          config:
            url: "{}"
            interval: 1
      sinks:
        - id: output
          type: console
          inputs: [http_source]
    "#,
        mock_server.uri()
    );

    // Build engine
    let config = Config::from_yaml(&yaml).expect("Failed to parse YAML");
    let mut engine = Engine::from_config(config).expect("Failed to create Engine");
    engine.build().expect("Failed to build Engine");

    // Replace console sink with capture sink for verification
    let capture_sink = Arc::new(CaptureSink::new("output"));
    engine.replace_sink("output", capture_sink.clone());

    // Use oneshot channel for shutdown signal
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();

    // Run engine in background
    let engine_handle = tokio::spawn(async move {
        // Run until shutdown signal received
        engine
            .run_with_signal(async {
                let _ = shutdown_rx.await;
            })
            .await
    });

    // Wait for data to flow
    let start = std::time::Instant::now();
    let mut found = false;
    while start.elapsed() < Duration::from_secs(5) {
        if !capture_sink.messages().is_empty() {
            found = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    assert!(found, "Should have captured at least one message");

    let captured = capture_sink.messages();
    let first_msg = &captured[0];
    assert_eq!(first_msg.meta.source_node, "http_source");
    assert_eq!(first_msg.payload["status"], "ok");

    // Shutdown
    let _ = shutdown_tx.send(());
    let res = engine_handle.await;
    assert!(res.is_ok(), "Engine task should finish successfully");
    assert!(res.unwrap().is_ok(), "Engine run should return Ok");
}

/// Test: HTTP client handles custom headers
#[test]
fn test_http_client_with_headers() {
    let yaml = r#"
    pipeline:
      sources:
        - id: api_with_auth
          type: http_client
          config:
            url: "https://api.example.com/data"
            interval: 30
            method: POST
            headers:
              Authorization: "Bearer token123"
              Content-Type: "application/json"

      sinks:
        - id: output
          type: console
          inputs: [api_with_auth]
    "#;

    let config: Config = serde_yaml::from_str(yaml).unwrap();
    let mut engine = Engine::from_config(config).unwrap();
    let result = engine.build();
    assert!(result.is_ok(), "Engine should build with headers config");
}

/// Test: Multiple polling cycles work correctly in Engine
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_multiple_poll_cycles() {
    let mock_server = MockServer::start().await;
    let response_body = serde_json::json!({"status": "ok"});

    Mock::given(method("GET"))
        .and(path("/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(&response_body))
        .expect(2..)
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
            interval: 1
      sinks:
        - id: output
          type: console
          inputs: [poller]
    "#,
        mock_server.uri()
    );

    let config = Config::from_yaml(&yaml).unwrap();
    let mut engine = Engine::from_config(config).unwrap();
    engine.build().unwrap();

    let capture_sink = Arc::new(CaptureSink::new("output"));
    engine.replace_sink("output", capture_sink.clone());

    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let engine_handle = tokio::spawn(async move {
        engine
            .run_with_signal(async {
                let _ = shutdown_rx.await;
            })
            .await
    });

    // Wait for 2 messages
    let start = std::time::Instant::now();
    let mut captured_count = 0;
    while start.elapsed() < Duration::from_secs(10) {
        captured_count = capture_sink.messages().len();
        if captured_count >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    assert!(
        captured_count >= 2,
        "Should receive at least 2 messages, got {}",
        captured_count
    );

    // Shutdown
    let _ = shutdown_tx.send(());
    let _ = engine_handle.await;
}

/// Test: HTTP POST method works correctly via Engine
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_http_client_post_method() {
    let mock_server = MockServer::start().await;
    let response_body = serde_json::json!({"created": true});

    Mock::given(method("POST"))
        .and(path("/api/create"))
        .respond_with(ResponseTemplate::new(201).set_body_json(&response_body))
        .mount(&mock_server)
        .await;

    let yaml = format!(
        r#"
    pipeline:
      sources:
        - id: post_source
          type: http_client
          config:
            url: "{}/api/create"
            interval: 1
            method: POST
      sinks:
        - id: output
          type: console
          inputs: [post_source]
    "#,
        mock_server.uri()
    );

    let config = Config::from_yaml(&yaml).unwrap();
    let mut engine = Engine::from_config(config).unwrap();
    engine.build().unwrap();

    let capture_sink = Arc::new(CaptureSink::new("output"));
    engine.replace_sink("output", capture_sink.clone());

    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let engine_handle = tokio::spawn(async move {
        engine
            .run_with_signal(async {
                let _ = shutdown_rx.await;
            })
            .await
    });

    // Wait for message
    let start = std::time::Instant::now();
    let mut found = false;
    while start.elapsed() < Duration::from_secs(5) {
        if !capture_sink.messages().is_empty() {
            found = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    assert!(found, "Should have captured POST response");
    assert_eq!(capture_sink.messages()[0].payload["created"], true);

    let _ = shutdown_tx.send(());
    let _ = engine_handle.await;
}

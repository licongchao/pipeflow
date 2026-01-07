//! Integration test for HTTP Client to Blackhole pipeline
//!
//! Tests the data flow from HTTP source to blackhole sink, verifying:
//! - Configuration parsing from YAML
//! - Engine construction with HTTP client source and blackhole sink
//! - Blackhole sink discards messages correctly

use std::collections::HashMap;

use pipeflow::config::Config;
use pipeflow::engine::Engine;
use pipeflow::message::Message;
use pipeflow::sink::Sink;
use pipeflow::sink::blackhole::BlackholeSink;
use pipeflow::source::Source;
use pipeflow::source::http_client::HttpClientSource;
use std::time::Duration;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

/// Test: Engine can be built with http_client source and blackhole sink
#[test]
fn test_engine_build_http_to_blackhole() {
    let yaml = r#"
    pipeline:
      sources:
        - id: api_poller
          type: http_client
          config:
            url: "https://httpbin.org/json"
            interval: 10

      sinks:
        - id: discard
          type: blackhole
          inputs: [api_poller]
    "#;

    let config: Config = serde_yaml::from_str(yaml).unwrap();
    let mut engine = Engine::from_config(config).unwrap();
    let result = engine.build();
    assert!(
        result.is_ok(),
        "Engine should build successfully with http_client to blackhole pipeline"
    );
}

/// Test: Blackhole sink can be constructed
#[test]
fn test_blackhole_sink_construction() {
    let sink = BlackholeSink::new("test_blackhole");
    assert_eq!(sink.id(), "test_blackhole");
}

/// Test: Blackhole sink processes (discards) messages without error
#[tokio::test]
async fn test_blackhole_sink_discards_messages() {
    let sink = BlackholeSink::new("blackhole");

    let msg = Message::new(
        "http_source",
        serde_json::json!({
            "status": "ok",
            "data": {"key": "value"}
        }),
    );

    let result = sink.process(msg).await;
    assert!(
        result.is_ok(),
        "Blackhole sink should process message without error"
    );
}

/// Test: Blackhole sink handles multiple messages
#[tokio::test]
async fn test_blackhole_sink_handles_multiple_messages() {
    let sink = BlackholeSink::new("blackhole");

    for i in 0..100 {
        let msg = Message::new("source", serde_json::json!({"count": i}));
        let result = sink.process(msg).await;
        assert!(
            result.is_ok(),
            "Blackhole sink should process message {} without error",
            i
        );
    }
}

/// Test: Configuration with multiple http_client sources to single blackhole sink
#[test]
fn test_multiple_http_sources_to_blackhole() {
    let yaml = r#"
    pipeline:
      sources:
        - id: source_a
          type: http_client
          config:
            url: "https://api.example.com/a"
            interval: 10
        - id: source_b
          type: http_client
          config:
            url: "https://api.example.com/b"
            interval: 15

      sinks:
        - id: discard_all
          type: blackhole
          inputs: [source_a, source_b]
    "#;

    let config: Config = serde_yaml::from_str(yaml).unwrap();
    let mut engine = Engine::from_config(config).unwrap();
    let result = engine.build();
    assert!(
        result.is_ok(),
        "Engine should build with multiple sources to blackhole"
    );
}

/// Test: Blackhole sink with complex payload
#[tokio::test]
async fn test_blackhole_handles_complex_payload() {
    let sink = BlackholeSink::new("blackhole");

    let complex_payload = serde_json::json!({
        "level1": {
            "level2": {
                "level3": {
                    "array": [1, 2, 3, 4, 5],
                    "nested_object": {
                        "key": "value",
                        "number": 42.5
                    }
                }
            }
        },
        "large_array": (0..100).collect::<Vec<i32>>(),
        "unicode": "你好世界 🌍 مرحبا",
        "null_value": null,
        "boolean": true
    });

    let msg = Message::new("complex_source", complex_payload);
    let result = sink.process(msg).await;
    assert!(
        result.is_ok(),
        "Blackhole sink should handle complex payload"
    );
}

/// Test: HTTP client source construction with blackhole-compatible config
#[test]
fn test_http_client_source_for_blackhole_pipeline() {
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

    let source = HttpClientSource::from_config("blackhole_source", &config).unwrap();
    assert_eq!(source.id(), "blackhole_source");
}

/// Test: Engine builds http_client to blackhole with custom headers config
#[test]
fn test_http_client_with_headers_to_blackhole() {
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
        - id: discard
          type: blackhole
          inputs: [api_with_auth]
    "#;

    let config: Config = serde_yaml::from_str(yaml).unwrap();
    let mut engine = Engine::from_config(config).unwrap();
    let result = engine.build();
    assert!(
        result.is_ok(),
        "Engine should build with headers config to blackhole"
    );
}

/// Test: Blackhole sink processes messages with HTTP-like metadata
#[tokio::test]
async fn test_blackhole_with_http_response_format() {
    let sink = BlackholeSink::new("blackhole");

    // Simulate typical HTTP API response format
    let http_response = serde_json::json!({
        "headers": {
            "content-type": "application/json",
            "x-request-id": "abc123"
        },
        "status": 200,
        "body": {
            "users": [
                {"id": 1, "name": "Alice"},
                {"id": 2, "name": "Bob"}
            ],
            "pagination": {
                "page": 1,
                "total": 100
            }
        }
    });

    let msg = Message::new("http_api", http_response);
    let result = sink.process(msg).await;
    assert!(
        result.is_ok(),
        "Blackhole should handle HTTP response format"
    );
}

/// Test: Engine configuration with http_client to blackhole using all options
#[test]
fn test_http_to_blackhole_full_config() {
    let yaml = r#"
    pipeline:
      sources:
        - id: full_config_source
          type: http_client
          config:
            url: "https://api.example.com/v1/events"
            interval: 60
            method: GET
            headers:
              Accept: "application/json"
              X-API-Key: "secret-key"

      sinks:
        - id: event_discard
          type: blackhole
          inputs: [full_config_source]
    "#;

    let config: Config = serde_yaml::from_str(yaml).unwrap();
    let mut engine = Engine::from_config(config).unwrap();
    let result = engine.build();
    assert!(
        result.is_ok(),
        "Engine should build with full http_client config to blackhole"
    );
}

/// Test: End-to-end HTTP source to blackhole sink using Engine
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_e2e_http_to_blackhole() {
    let mock_server = MockServer::start().await;
    let response_body = serde_json::json!({"status": "ok"});

    // Verify that the blackhole pipeline actually triggers requests
    Mock::given(method("GET"))
        .and(path("/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(&response_body))
        .expect(1..) // Must receive at least 1 request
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
        - id: blackhole
          type: blackhole
          inputs: [poller]
    "#,
        mock_server.uri()
    );

    let config = Config::from_yaml(&yaml).unwrap();
    let mut engine = Engine::from_config(config).unwrap();
    engine.build().unwrap();

    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let engine_handle = tokio::spawn(async move {
        engine
            .run_with_signal(async {
                let _ = shutdown_rx.await;
            })
            .await
    });

    // Wait for at least one poll cycle
    tokio::time::sleep(Duration::from_secs(3)).await;

    // Shutdown
    let _ = shutdown_tx.send(());
    let res = engine_handle.await;

    // Engine result verification
    assert!(res.is_ok());
    assert!(res.unwrap().is_ok());

    // Mock server verification happens automatically on drop, but explicit is better if we could
    // but wiremock asserts on drop.
}

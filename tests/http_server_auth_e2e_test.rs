#![cfg(feature = "http-server")]

mod common;

use common::{TestHarness, default_test_timeout, wait_for_file_content};
use serde_json::json;
use std::net::TcpListener;
use tokio::time::{Duration, sleep};

fn allocate_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .expect("Failed to bind to random port")
        .local_addr()
        .expect("Failed to read local addr")
        .port()
}

async fn post_with_retry(
    url: &str,
    payload: &serde_json::Value,
    bearer: Option<&str>,
) -> reqwest::Response {
    let client = reqwest::Client::new();
    let mut last_err = None;
    for _ in 0..20 {
        let mut request = client.post(url).json(payload);
        if let Some(token) = bearer {
            request = request.bearer_auth(token);
        }
        match request.send().await {
            Ok(response) => return response,
            Err(err) => {
                last_err = Some(err);
                sleep(Duration::from_millis(50)).await;
            }
        }
    }
    panic!("Failed to POST after retries: {:?}", last_err);
}

#[tokio::test]
async fn test_http_server_source_auth() {
    let harness = TestHarness::new().await;
    let output_path = harness.output_path("http_server_auth.jsonl");
    let port = allocate_port();
    let bind = format!("127.0.0.1:{}", port);
    let url = format!("http://{}/secure", bind);

    let config = format!(
        r#"
pipeline:
  sources:
    - id: webhook
      type: http_server
      config:
        bind: "{bind}"
        path: "/secure"
        auth:
          type: bearer
          token: "secret-token"
  transforms:
    - id: pass_through
      inputs: [webhook]
      outputs: [out]
  sinks:
    - id: out
      type: file
      config:
        path: "{output_path}"
"#,
        bind = bind,
        output_path = output_path.display()
    );

    let (shutdown_tx, handle) = harness.run_pipeline(&config).await;

    let payload = json!({"hello": "secure"});
    let response = post_with_retry(&url, &payload, None).await;
    assert_eq!(response.status(), reqwest::StatusCode::UNAUTHORIZED);

    let response = post_with_retry(&url, &payload, Some("secret-token")).await;
    assert!(response.status().is_success());

    let content = wait_for_file_content(&output_path, default_test_timeout()).await;
    let line = content.lines().next().expect("Expected a line in output");
    let message: pipeflow::Message = serde_json::from_str(line).expect("Invalid JSON output");

    assert_eq!(message.meta.source_node, "webhook");
    assert_eq!(message.payload, payload);

    let _ = shutdown_tx.send(());
    let _ = tokio::time::timeout(default_test_timeout(), handle).await;
}

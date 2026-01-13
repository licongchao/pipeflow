//! End-to-end tests for notify sink providers (Telegram, Webhook, Email).

#![cfg(feature = "notify")]

mod common;

use common::{SystemSourceHarness, default_test_timeout, wait_for_requests};
use pipeflow::source::system::{Notify, NotifySeverity};
use serde_json::Value;
use wiremock::matchers::{method, path};
use wiremock::{Mock, ResponseTemplate};

/// Test Telegram notify provider sends correctly formatted messages.
#[tokio::test]
async fn notify_telegram_e2e() {
    if common::skip_if_no_network() {
        return;
    }

    let server = wiremock::MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/botTEST_TOKEN/sendMessage"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server)
        .await;

    let yaml = format!(
        r#"
pipeline:
  transforms:
    - id: notify_passthrough
      inputs: [source::system::notify]
      outputs: [notify_telegram]
      steps: []

  sinks:
    - id: notify_telegram
      type: notify
      config:
        provider: telegram
        bot_token: "TEST_TOKEN"
        chat_id: "12345"
        api_base_url: "{}"
        parse_mode: "HTML"
        disable_web_page_preview: true
        message: "Alert: {{{{ $.message }}}}"
"#,
        server.uri()
    );

    let harness = SystemSourceHarness::new(&yaml).await;
    let notify = Notify::new("service_down", NotifySeverity::Critical, "db unreachable");
    let _ = harness.channels.notify.send(notify).await;

    wait_for_requests(&server, 1, default_test_timeout()).await;
    let requests = server
        .received_requests()
        .await
        .expect("Failed to read requests");
    assert!(
        !requests.is_empty(),
        "Expected at least one telegram request"
    );

    let body: Value =
        serde_json::from_slice(&requests[0].body).expect("Telegram body should be JSON");
    assert_eq!(body["chat_id"], "12345");
    assert_eq!(body["text"], "Alert: db unreachable");
    assert_eq!(body["parse_mode"], "HTML");
    assert_eq!(body["disable_web_page_preview"], true);

    harness.shutdown(default_test_timeout()).await;
}

/// Test Webhook notify provider sends correctly formatted messages.
#[tokio::test]
async fn notify_webhook_e2e() {
    if common::skip_if_no_network() {
        return;
    }

    let server = wiremock::MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/notify"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server)
        .await;

    let yaml = format!(
        r#"
pipeline:
  transforms:
    - id: notify_passthrough
      inputs: [source::system::notify]
      outputs: [notify_webhook]
      steps: []

  sinks:
    - id: notify_webhook
      type: notify
      config:
        provider: webhook
        url: "{}/notify"
        body: full
        message: "Alert: {{{{ $.message }}}}"
"#,
        server.uri()
    );

    let harness = SystemSourceHarness::new(&yaml).await;
    let notify = Notify::new("disk_full", NotifySeverity::Error, "disk at 95%");
    let _ = harness.channels.notify.send(notify).await;

    wait_for_requests(&server, 1, default_test_timeout()).await;
    let requests = server
        .received_requests()
        .await
        .expect("Failed to read requests");
    assert!(
        !requests.is_empty(),
        "Expected at least one webhook request"
    );

    let body: Value =
        serde_json::from_slice(&requests[0].body).expect("Webhook body should be JSON");
    assert_eq!(body["payload"]["message"], "disk at 95%");
    assert_eq!(body["text"], "Alert: disk at 95%");

    harness.shutdown(default_test_timeout()).await;
}

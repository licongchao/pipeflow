//! End-to-end tests for notify sink providers (Telegram, Webhook, Email).

#![cfg(feature = "notify")]

mod common;

use common::{SystemSourceHarness, default_test_timeout, wait_for_requests};
use pipeflow::source::system::{Notify, NotifySeverity};
use serde_json::Value;
use std::time::Duration;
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

/// Test Redis-backed silence suppresses duplicate notifications within the window.
#[cfg(feature = "redis")]
#[tokio::test]
async fn notify_silence_redis_e2e() {
    if common::skip_if_no_network() {
        return;
    }

    let redis_url = match std::env::var("REDIS_URL") {
        Ok(url) => url,
        Err(_) => {
            eprintln!("REDIS_URL not set; skipping redis notify silence test");
            return;
        }
    };

    let server = wiremock::MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/notify"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server)
        .await;

    let key_prefix = format!("pipeflow:test:silence:{}:", uuid::Uuid::now_v7());
    let yaml = format!(
        r#"
system:
  notify:
    silence:
      window: 1s
      backend: redis
      key: "{{{{ $.name }}}}"
      redis:
        url: "{redis_url}"
        key_prefix: "{key_prefix}"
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
"#,
        server.uri()
    );

    let harness = SystemSourceHarness::new(&yaml).await;
    let notify = Notify::new("price_alert", NotifySeverity::Warning, "price high");

    let _ = harness.channels.notify.send(notify.clone()).await;
    wait_for_requests(&server, 1, default_test_timeout()).await;

    let _ = harness.channels.notify.send(notify.clone()).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let received = server
        .received_requests()
        .await
        .expect("Failed to read requests")
        .len();
    assert_eq!(received, 1, "expected silence to suppress duplicate");

    tokio::time::sleep(Duration::from_secs(2)).await;
    let _ = harness.channels.notify.send(notify).await;
    wait_for_requests(&server, 2, default_test_timeout()).await;

    harness.shutdown(default_test_timeout()).await;
}

/// Test active_window bypass_severity allows high-severity alerts through immediately.
#[tokio::test]
async fn notify_active_window_bypass_severity_e2e() {
    if common::skip_if_no_network() {
        return;
    }

    let server = wiremock::MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/notify"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server)
        .await;

    // Configure active_window with a window that is never active (00:00-00:01)
    // but bypass_severity=warning so Warning+ alerts go through immediately
    let yaml = format!(
        r#"
system:
  notify:
    active_window:
      start: "00:00"
      end: "00:01"
      bypass_severity: warning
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
"#,
        server.uri()
    );

    let harness = SystemSourceHarness::new(&yaml).await;

    // Send a Warning-level alert (should bypass the window)
    let notify = Notify::new("test_alert", NotifySeverity::Warning, "bypass test");
    let _ = harness.channels.notify.send(notify).await;

    wait_for_requests(&server, 1, default_test_timeout()).await;
    let requests = server
        .received_requests()
        .await
        .expect("Failed to read requests");
    assert_eq!(
        requests.len(),
        1,
        "Warning alert should bypass the active window"
    );

    harness.shutdown(default_test_timeout()).await;
}

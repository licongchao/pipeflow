//! End-to-end test for notify webhook sink.

mod common;

use common::{SystemSourceHarness, default_test_timeout, wait_for_requests};
use pipeflow::source::system::{Notify, NotifySeverity};
use serde_json::Value;
use wiremock::matchers::{method, path};
use wiremock::{Mock, ResponseTemplate};

#[tokio::test]
async fn notify_webhook_e2e() {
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

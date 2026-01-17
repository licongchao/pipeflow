#![cfg(all(feature = "file", feature = "http-client"))]

//! E2E tests for HTTP Client to File pipeline
//!
//! These tests verify file sink behavior:
//! - Messages are written in JSONL format
//! - TSV and CSV output formats work correctly
//! - Append mode works correctly
//! - Multiple poll cycles accumulate in file
//!
//! Each test uses a temp file that is verified after pipeline shutdown.

mod common;

use wiremock::matchers::{method, path};
use wiremock::{Mock, ResponseTemplate};

/// Scenario: Basic File Writing
///
/// Verifies that messages are written to the file in JSONL format.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_basic_file_writing() {
    if common::skip_if_no_network() {
        return;
    }

    let harness = common::TestHarness::new().await;
    let output_path = harness.output_path("output.jsonl");

    Mock::given(method("GET"))
        .and(path("/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "message": "hello",
            "count": 42
        })))
        .expect(1..)
        .mount(&harness.mock_server)
        .await;

    let yaml = format!(
        r#"
pipeline:
  sources:
    - id: source
      type: http_client
      config:
        urls:
          - name: "default"
            url: "{}"
        interval: "100ms"
  transforms:
    - id: pass_through
      inputs: [source]
      outputs: [file_sink]
  sinks:
    - id: file_sink
      type: file
      config:
        path: "{}"
        append: true
"#,
        harness.mock_server.uri(),
        output_path.display()
    );

    let (shutdown_tx, engine_handle) = harness.run_pipeline(&yaml).await;

    // Wait for content to appear instead of sleeping blindly
    let content = common::wait_for_file_content(&output_path, common::default_test_timeout()).await;

    // Shutdown gracefully
    let _ = shutdown_tx.send(());
    let result = engine_handle.await.expect("Engine task panicked");
    assert!(result.is_ok(), "Engine should shutdown gracefully");

    let lines: Vec<&str> = content.lines().collect();

    assert!(!lines.is_empty(), "File should contain at least one line");

    // Parse first line as JSON
    let parsed: serde_json::Value =
        serde_json::from_str(lines[0]).expect("Line should be valid JSON");
    assert!(
        parsed.get("payload").is_some(),
        "Message should have payload"
    );
    assert_eq!(parsed["payload"]["message"], "hello");
    assert_eq!(parsed["payload"]["count"], 42);
}

/// Scenario: Multiple Messages Accumulate
///
/// Verifies that multiple poll cycles result in multiple lines in the file.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_multiple_messages_accumulate() {
    if common::skip_if_no_network() {
        return;
    }

    let harness = common::TestHarness::new().await;
    let output_path = harness.output_path("output.jsonl");

    Mock::given(method("GET"))
        .and(path("/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "status": "ok"
        })))
        .expect(3..) // Expect at least 3 requests
        .mount(&harness.mock_server)
        .await;

    let yaml = format!(
        r#"
pipeline:
  sources:
    - id: poller
      type: http_client
      config:
        urls:
          - name: "default"
            url: "{}"
        interval: "100ms"
  transforms:
    - id: pass_through
      inputs: [poller]
      outputs: [file_out]
  sinks:
    - id: file_out
      type: file
      config:
        path: "{}"
"#,
        harness.mock_server.uri(),
        output_path.display()
    );

    let (shutdown_tx, engine_handle) = harness.run_pipeline(&yaml).await;

    // Wait for at least 3 lines
    let lines = common::wait_for_lines(&output_path, 3, common::default_test_timeout()).await;

    let _ = shutdown_tx.send(());
    let result = engine_handle.await.expect("Engine task panicked");
    assert!(result.is_ok(), "Engine should run without error");

    assert!(
        lines.len() >= 3,
        "File should contain at least 3 lines, got {}",
        lines.len()
    );

    // Verify each line is valid JSON
    for line in &lines {
        let parsed: serde_json::Value = serde_json::from_str(line)
            .unwrap_or_else(|_| panic!("Line should be valid JSON: {}", line));
        assert_eq!(parsed["payload"]["status"], "ok");
    }
}

/// Scenario: Overwrite Mode
///
/// Verifies that append=false overwrites the file on startup.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_overwrite_mode() {
    if common::skip_if_no_network() {
        return;
    }

    let harness = common::TestHarness::new().await;
    let output_path = harness.output_path("output.jsonl");

    // Pre-populate the file with existing content
    std::fs::write(&output_path, "existing content\n").unwrap();

    Mock::given(method("GET"))
        .and(path("/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "new": true
        })))
        .expect(1..)
        .mount(&harness.mock_server)
        .await;

    let yaml = format!(
        r#"
pipeline:
  sources:
    - id: source
      type: http_client
      config:
        urls:
          - name: "default"
            url: "{}"
        interval: "100ms"
  transforms:
    - id: pass_through
      inputs: [source]
      outputs: [file_out]
  sinks:
    - id: file_out
      type: file
      config:
        path: "{}"
        append: false
"#,
        harness.mock_server.uri(),
        output_path.display()
    );

    let (shutdown_tx, engine_handle) = harness.run_pipeline(&yaml).await;

    // Wait for file content to NOT act like append (check for new content)
    // Here we can just wait for *any* content that matches our expectation,
    // assuming it overwrites quickly. But since overwrite is open-mode, it happens
    // on sink init.

    // We'll loop until we see "new": true
    let content =
        common::wait_for_file_condition(&output_path, common::default_test_timeout(), |content| {
            content.contains(r#""new":true"#) && !content.contains("existing content")
        })
        .await;
    assert!(
        content.contains(r#""new":true"#) && !content.contains("existing content"),
        "File should contain new content and NO old content"
    );

    let _ = shutdown_tx.send(());
    let result = engine_handle.await.expect("Engine task panicked");
    assert!(result.is_ok());
}

/// Scenario: TSV Format Output
///
/// Verifies that messages are written in tab-separated values format.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_file_sink_tsv_format() {
    if common::skip_if_no_network() {
        return;
    }

    let harness = common::TestHarness::new().await;
    let output_path = harness.output_path("output.tsv");

    Mock::given(method("GET"))
        .and(path("/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "name": "Alice",
            "score": 95
        })))
        .expect(1..)
        .mount(&harness.mock_server)
        .await;

    let yaml = format!(
        r#"
pipeline:
  sources:
    - id: source
      type: http_client
      config:
        urls:
          - name: "default"
            url: "{}"
        interval: "100ms"
  transforms:
    - id: pass_through
      inputs: [source]
      outputs: [file_sink]
  sinks:
    - id: file_sink
      type: file
      config:
        path: "{}"
        format: tsv
"#,
        harness.mock_server.uri(),
        output_path.display()
    );

    let (shutdown_tx, engine_handle) = harness.run_pipeline(&yaml).await;

    // Wait for content to appear
    let content = common::wait_for_file_content(&output_path, common::default_test_timeout()).await;

    // Shutdown gracefully
    let _ = shutdown_tx.send(());
    let result = engine_handle.await.expect("Engine task panicked");
    assert!(result.is_ok(), "Engine should shutdown gracefully");

    let lines: Vec<&str> = content.lines().collect();
    assert!(!lines.is_empty(), "File should contain at least one line");

    // TSV format should contain tab-separated values
    let first_line = lines[0];
    assert!(
        first_line.contains('\t'),
        "TSV output should contain tab separators, got: {}",
        first_line
    );
}

/// Scenario: CSV Format Output
///
/// Verifies that messages are written in comma-separated values format.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_file_sink_csv_format() {
    if common::skip_if_no_network() {
        return;
    }

    let harness = common::TestHarness::new().await;
    let output_path = harness.output_path("output.csv");

    Mock::given(method("GET"))
        .and(path("/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "city": "New York",
            "temperature": 72
        })))
        .expect(1..)
        .mount(&harness.mock_server)
        .await;

    let yaml = format!(
        r#"
pipeline:
  sources:
    - id: source
      type: http_client
      config:
        urls:
          - name: "default"
            url: "{}"
        interval: "100ms"
  transforms:
    - id: pass_through
      inputs: [source]
      outputs: [file_sink]
  sinks:
    - id: file_sink
      type: file
      config:
        path: "{}"
        format: csv
"#,
        harness.mock_server.uri(),
        output_path.display()
    );

    let (shutdown_tx, engine_handle) = harness.run_pipeline(&yaml).await;

    // Wait for content to appear
    let content = common::wait_for_file_content(&output_path, common::default_test_timeout()).await;

    // Shutdown gracefully
    let _ = shutdown_tx.send(());
    let result = engine_handle.await.expect("Engine task panicked");
    assert!(result.is_ok(), "Engine should shutdown gracefully");

    let lines: Vec<&str> = content.lines().collect();
    assert!(!lines.is_empty(), "File should contain at least one line");

    // CSV format should contain comma-separated values
    let first_line = lines[0];
    assert!(
        first_line.contains(','),
        "CSV output should contain comma separators, got: {}",
        first_line
    );
}

/// Scenario: CSV Format with Header Row
///
/// Verifies that include_header: true writes column names as the first line.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_file_sink_csv_with_header() {
    if common::skip_if_no_network() {
        return;
    }

    let harness = common::TestHarness::new().await;
    let output_path = harness.output_path("output_with_header.csv");

    Mock::given(method("GET"))
        .and(path("/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "name": "Bob",
            "age": 30
        })))
        .expect(1..)
        .mount(&harness.mock_server)
        .await;

    let yaml = format!(
        r#"
pipeline:
  sources:
    - id: source
      type: http_client
      config:
        urls:
          - name: "default"
            url: "{}"
        interval: "100ms"
  transforms:
    - id: pass_through
      inputs: [source]
      outputs: [file_sink]
  sinks:
    - id: file_sink
      type: file
      config:
        path: "{}"
        format: csv
        include_header: true
        append: false
"#,
        harness.mock_server.uri(),
        output_path.display()
    );

    let (shutdown_tx, engine_handle) = harness.run_pipeline(&yaml).await;

    // Wait for at least 2 lines (header + 1 data row)
    let lines = common::wait_for_lines(&output_path, 2, common::default_test_timeout()).await;

    // Shutdown gracefully
    let _ = shutdown_tx.send(());
    let result = engine_handle.await.expect("Engine task panicked");
    assert!(result.is_ok(), "Engine should shutdown gracefully");

    assert!(
        lines.len() >= 2,
        "File should contain at least 2 lines (header + data), got {}",
        lines.len()
    );

    // First line should be header with column names
    let header = &lines[0];
    assert!(
        header.contains("name") && header.contains("age"),
        "Header should contain column names 'name' and 'age', got: {}",
        header
    );

    // Second line should be data
    let data = &lines[1];
    assert!(
        data.contains("Bob") && data.contains("30"),
        "Data row should contain 'Bob' and '30', got: {}",
        data
    );
}

/// Scenario: TSV Format with Header Row
///
/// Verifies that include_header: true writes column names as the first line for TSV.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_file_sink_tsv_with_header() {
    if common::skip_if_no_network() {
        return;
    }

    let harness = common::TestHarness::new().await;
    let output_path = harness.output_path("output_with_header.tsv");

    Mock::given(method("GET"))
        .and(path("/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "product": "Widget",
            "price": 99
        })))
        .expect(1..)
        .mount(&harness.mock_server)
        .await;

    let yaml = format!(
        r#"
pipeline:
  sources:
    - id: source
      type: http_client
      config:
        urls:
          - name: "default"
            url: "{}"
        interval: "100ms"
  transforms:
    - id: pass_through
      inputs: [source]
      outputs: [file_sink]
  sinks:
    - id: file_sink
      type: file
      config:
        path: "{}"
        format: tsv
        include_header: true
        append: false
"#,
        harness.mock_server.uri(),
        output_path.display()
    );

    let (shutdown_tx, engine_handle) = harness.run_pipeline(&yaml).await;

    // Wait for at least 2 lines (header + 1 data row)
    let lines = common::wait_for_lines(&output_path, 2, common::default_test_timeout()).await;

    // Shutdown gracefully
    let _ = shutdown_tx.send(());
    let result = engine_handle.await.expect("Engine task panicked");
    assert!(result.is_ok(), "Engine should shutdown gracefully");

    assert!(
        lines.len() >= 2,
        "File should contain at least 2 lines (header + data), got {}",
        lines.len()
    );

    // First line should be header with column names and tab separators
    let header = &lines[0];
    assert!(
        header.contains("product") && header.contains("price"),
        "Header should contain column names 'product' and 'price', got: {}",
        header
    );
    assert!(
        header.contains('\t'),
        "Header should use tab separators, got: {}",
        header
    );

    // Second line should be data
    let data = &lines[1];
    assert!(
        data.contains("Widget") && data.contains("99"),
        "Data row should contain 'Widget' and '99', got: {}",
        data
    );
}

/// Scenario: File Rotation by Size
///
/// Verifies that the file is rotated when it exceeds the configured max size.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_file_sink_rotation_size() {
    if common::skip_if_no_network() {
        return;
    }

    let harness = common::TestHarness::new().await;
    let output_path = harness.output_path("output.jsonl");

    // We'll send messages that are definitely larger than the limit.
    // And use a slow interval to ensure unique timestamps for rotation.
    let payload_str = "x".repeat(100);

    let counter = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let payload_str_clone = payload_str.clone();

    Mock::given(method("GET"))
        .respond_with(move |_: &wiremock::Request| {
            let c = counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if c < 3 {
                ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "data": payload_str_clone,
                    "seq": c + 1
                }))
            } else {
                ResponseTemplate::new(404)
            }
        })
        .expect(3..)
        .mount(&harness.mock_server)
        .await;

    let yaml = format!(
        r#"
pipeline:
  sources:
    - id: source
      type: http_client
      config:
        urls:
          - name: "default"
            url: "{}"
        interval: "1500ms"
  transforms:
    - id: pass
      inputs: [source]
      outputs: [file_sink]
      steps: []
  sinks:
    - id: file_sink
      type: file
      config:
        path: "{}"
        append: true
        rotation:
          max_size_bytes: 100
"#,
        harness.mock_server.uri(),
        output_path.display()
    );

    let (shutdown_tx, engine_handle) = harness.run_pipeline(&yaml).await;

    // Wait until we see seq:3 in the active file.
    // Logic:
    // Limit 100. Msg ~300.
    // 1. Msg 1 (300) > 100. No rotate (first write). Write Msg 1.
    //    Wait 1.5s.
    // 2. Msg 2 (300). Current 300 > 100. Rotate -> out.ts1.
    //    Write Msg 2 to new out.
    //    Wait 1.5s.
    // 3. Msg 3 (300). Current 300 > 100. Rotate -> out.ts2.
    //    Write Msg 3 to new out.

    // So Active should have Msg 3.
    // Rotated files should have Msg 1 and Msg 2.

    common::wait_for_file_condition(&output_path, common::default_test_timeout(), |c| {
        c.contains("\"seq\":3")
    })
    .await;

    // Stop engine
    let _ = shutdown_tx.send(());
    let _ = tokio::time::timeout(common::default_test_timeout(), engine_handle).await;

    // Verify Output
    // 1. Check active file content
    let main_content = std::fs::read_to_string(&output_path).expect("Read main file");
    assert!(
        main_content.contains("\"seq\":3"),
        "Active file should contain msg 3"
    );
    assert!(
        !main_content.contains("\"seq\":1"),
        "Active file should NOT contain msg 1"
    );
    assert!(
        !main_content.contains("\"seq\":2"),
        "Active file should NOT contain msg 2"
    );

    // 2. Check rotated files
    let dir = output_path.parent().unwrap();
    let entries = std::fs::read_dir(dir).unwrap();
    let rotated_files: Vec<_> = entries
        .filter_map(|entry| {
            let path = entry.ok()?.path();
            let name = path.file_name()?.to_string_lossy().to_string();
            if name.starts_with("output.jsonl.") && name != "output.jsonl" {
                Some(std::fs::read_to_string(path).unwrap_or_default())
            } else {
                None
            }
        })
        .collect();

    assert_eq!(rotated_files.len(), 2, "Should have 2 rotated files");

    // One should have seq:1, one should have seq:2
    let has_seq1 = rotated_files.iter().any(|c| c.contains("\"seq\":1"));
    let has_seq2 = rotated_files.iter().any(|c| c.contains("\"seq\":2"));

    assert!(has_seq1, "One rotated file should contain msg 1");
    assert!(has_seq2, "One rotated file should contain msg 2");
}

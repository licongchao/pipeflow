#[path = "./common.rs"]
mod common;

use common::TestHarness;
use serde_json::Value;
use std::time::Duration;

#[tokio::test]
async fn test_split_defaults() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .try_init();

    let harness = TestHarness::new().await;
    println!("Temp dir: {:?}", harness.temp_dir.path());

    // 1. Prepare input file
    // The example config uses "tests/data/split_defaults_input.json".
    // We can use that existing file since we created it, or create a temp one.
    // For specific test isolation, let's create a temp input file and update valid config.
    let input_filename = "split_defaults_input.json";
    let input_path = harness.output_path(input_filename);

    let input_payload = serde_json::json!({
        "timestamp": 1234567890,
        "metrics": {
            "a": 100,
            "b": 99.9
        }
    });
    std::fs::write(&input_path, serde_json::to_string(&input_payload).unwrap())
        .expect("Failed to write input file");

    // 2. Prepare output file path
    let output_filename = "split_defaults_output.json";
    let output_path = harness.output_path(output_filename);

    // 3. Load and modify config
    // We read the original example but modify source and sink paths to point to temp files
    let config_content = std::fs::read_to_string("configs/examples/feature_split_defaults.yaml")
        .expect("Failed to read config file");

    // Simple string replacement to verify logic without parsing/dumping yaml which might lose comments
    // Replacing source path
    let config_content = config_content.replace(
        "path: \"tests/data/split_defaults_input.json\"",
        &format!("path: \"{}\"\n        mode: oneshot", input_path.display()),
    );

    // Replacing sink with file sink for verification
    // valid config has:
    //   sinks:
    //     - id: console_sink
    //       type: console
    // We replace it with a file sink.
    let config_content = config_content.replace(
        "type: console",
        &format!(
            "type: file\n      config:\n        path: \"{}\"",
            output_path.display()
        ),
    );
    println!("Config content:\n{}", config_content);

    let (shutdown_tx, handle) = harness.run_pipeline(&config_content).await;

    // 4. Wait for output
    // The pipeline outputs line-delimited JSONs (usually default for file sink unless configured otherwise)
    // We expect 2 lines corresponding to the 2 metrics.
    let lines = common::wait_for_lines(&output_path, 2, Duration::from_secs(5)).await;

    // 5. Verify contents
    let mut metrics = Vec::new();
    for line in lines {
        if let Ok(val) = serde_json::from_str::<Value>(&line) {
            metrics.push(val);
        }
    }
    assert_eq!(metrics.len(), 2, "Should have 2 output metrics");

    // Helper to find metric by name
    let find_metric = |name: &str| {
        metrics
            .iter()
            .find(|v| v["payload"]["name"] == name)
            .cloned()
    };

    let m_a = find_metric("metric_a").expect("metric_a not found");
    assert_eq!(m_a["payload"]["value"], 100);
    assert_eq!(m_a["payload"]["unit"], "count"); // inherited default
    assert_eq!(m_a["payload"]["source"], "test_data"); // inherited default
    assert_eq!(m_a["payload"]["timestamp"], 1234567890); // inherited default

    let m_b = find_metric("metric_b").expect("metric_b not found");
    assert_eq!(m_b["payload"]["value"], 99.9);
    assert_eq!(m_b["payload"]["unit"], "percent"); // overridden
    assert_eq!(m_b["payload"]["source"], "test_data"); // inherited default
    assert_eq!(m_b["payload"]["timestamp"], 1234567890); // inherited default

    // Cleanup
    let _ = shutdown_tx.send(());
    let _ = handle.await;
}
